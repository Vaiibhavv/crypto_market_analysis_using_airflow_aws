# crypto_market_analysis_spark_structured_streaming
Analysis of crypto market, calculate the SMA, EMA and volatility of bitcoin.

### Flowchart

![alt text](image.png)

## Run the pipeline

From the project root:

```
cd d:\Codebase\bitcoin_market_analysis_aws\crypto_market_analysis_spark_structured_streaming

# Build images and start all services (recommended)
docker compose up --build

# Or start core services first, then the app components:
docker compose up -d zookeeper kafka postgres
docker compose up -d airflow-webserver airflow-scheduler
docker compose up -d producer spark-consumer

# View logs for a service (follow):
docker compose logs -f airflow-webserver

# Stop and remove containers, networks and volumes (data loss):
docker compose down -v
```

Expected service start order (Airflow DAG depends on these):

1. zookeeper
2. kafka
3. postgres
4. airflow-webserver
5. airflow-scheduler
6. producer (streams CoinGecko -> Kafka)
7. spark-consumer (reads Kafka -> writes Parquet)

Airflow UI: http://localhost:8080 (default admin/admin if created by compose)

# Create Users on airflow if user is not find
- docker compose exec airflow-webserver airflow users create --username admin --firstname Admin --lastname User --role Admin --email admin@example.com --password admin

- docker compose exec airflow-webserver airflow users list  

# Set the default pool for schedular if not added in dockerfile
- docker compose exec airflow-webserver airflow pools set default_pool 128 "Default pool" 

# To test the airflow schedular output
-docker compose exec airflow-webserver airflow tasks test crypto_analysis_pipeline run_crypto_analytics 2026-07-08
