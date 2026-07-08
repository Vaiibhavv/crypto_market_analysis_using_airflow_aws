from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.sql.types import *
import os
import shutil
import boto3
from dotenv import load_dotenv
from botocore.exceptions import ClientError

load_dotenv()

## create the spark session
spark = SparkSession.builder \
    .appName("KafkaCryptoConsumer2") \
    .config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0") \
    .config("spark.hadoop.io.native.lib.available", "false") \
    .getOrCreate()

spark.sparkContext.setLogLevel("ERROR")

BUCKET_NAME = os.environ.get("S3_BUCKET_NAME", "")
LOCAL_STAGING_DIR = os.environ.get("LOCAL_STAGING_DIR","")
LOCAL_STAGING_DIR = LOCAL_STAGING_DIR.replace("file:///", "").replace("file://", "")
S3_PREFIX = os.environ.get("S3_PREFIX", "market-flow/parquet")
s3_client = boto3.client('s3',
                             region_name=os.environ.get('AWS_REGION', 'us-east-1'),
                             aws_access_key_id=os.environ.get('AWS_ACCESS_KEY_ID', ''),
                             aws_secret_access_key=os.environ.get('AWS_SECRET_ACCESS_KEY', '')
)

## define the schema
coin_schema = StructType([
    StructField("id", StringType(), True),
    StructField("symbol", StringType(), True),
    StructField("current_price", DoubleType(), True),
    StructField("market_cap", LongType(), True),
    StructField("total_volume", DoubleType(), True),
    StructField("high_24h", DoubleType(), True),
    StructField("low_24h", DoubleType(), True),
    StructField("last_updated", StringType(), True),
])

schema = StructType([
    StructField("timestamp", StringType(), True),
    StructField("data", ArrayType(coin_schema), True)
])

KAFKA_BOOTSTRAP_SERVERS = os.environ.get("KAFKA_BROKER", "localhost:9092")

## read the data from kafka
raw_df = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS) \
    .option("subscribe", os.environ.get("KAFKA_TOPIC", "")) \
    .option("startingOffsets", "latest") \
    .option("failOnDataLoss", "false") \
    .load()

json_df = raw_df.selectExpr("CAST(VALUE AS STRING) as json")

parsed_df = json_df.select(from_json("json", schema=schema).alias("parsed_coin"))

flattened_df = parsed_df.select(
    col("parsed_coin.timestamp").alias("timestamp"),
    explode(col("parsed_coin.data")).alias("coin")
).select(
    "timestamp",
    col("coin.id").alias("id"),
    col("coin.symbol").alias("symbol"),
    col("coin.current_price").alias("price"),
    col("coin.market_cap"),
    col("coin.total_volume"),
    col("coin.high_24h"),
    col("coin.low_24h"),
    col("coin.last_updated")
)


def upload_batch_to_s3(batch_df, batch_id):
    """
    Writes a micro-batch to local disk, uploads the resulting parquet
    files to S3, then cleans up the local staging folder.

    Idempotency: uses batch_id in both the local folder name and the S3
    key. If Spark retries this batch_id (e.g. after a driver restart before
    the checkpoint offset was committed), the same S3 keys get overwritten
    rather than duplicated — safe as long as batch_id -> data content is
    consistent, which Structured Streaming guarantees for the same offsets.
    """
    if batch_df.isEmpty():
        print(f"Batch {batch_id}: empty, skipping.")
        return

    local_batch_path = os.path.join(LOCAL_STAGING_DIR, f"batch_{batch_id}")

    try:
        batch_df.write.mode("overwrite").parquet(local_batch_path)

            # 2. Upload every parquet file to S3 under a batch-specific prefix
            #    (batch-specific prefix = idempotent overwrite on retry, not duplication)
        uploaded_files = []
        for root, _, files in os.walk(local_batch_path):
            for file in files:
                if file.endswith(".parquet"):
                    local_file = os.path.join(root, file)
                    s3_key = f"{S3_PREFIX}/batch_id={batch_id}/{file}"
                    s3_client.upload_file(local_file, BUCKET_NAME, s3_key)
                    uploaded_files.append(s3_key)

        print(f"Batch {batch_id}: uploaded {len(uploaded_files)} file(s) to s3://{BUCKET_NAME}/{S3_PREFIX}/batch_id={batch_id}/")
        print(f"Batch {batch_id}: isEmpty={batch_df.isEmpty()}, count={batch_df.count()}")
    except ClientError as e:
        print(f"Batch {batch_id}: S3 upload failed - {e}")
        raise  # re-raise so Spark knows the batch failed and will retry it


    finally:
        if os.path.exists(local_batch_path):
            shutil.rmtree(local_batch_path, ignore_errors=True)


checkpoint_path = os.environ.get("CHECKPOINT_PATH", "")

query = flattened_df.writeStream \
    .foreachBatch(upload_batch_to_s3) \
    .trigger(processingTime="30 seconds") \
    .option("checkpointLocation", checkpoint_path) \
    .start()

query.awaitTermination()