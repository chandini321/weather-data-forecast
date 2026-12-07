# Weather Data Forecast

An automated weather data pipeline that fetches OpenWeather forecasts for four Indian cities, stores the raw CSV in Google Cloud Storage, processes it with PySpark on Dataproc Serverless, and merges the results into BigQuery.

See [PROJECT_RUNBOOK.md](docs/PROJECT_RUNBOOK.md) for the end-to-end setup, deployment, operations, troubleshooting, and planned dbt/dashboard work.

## Current pipeline

- Extract DAG: `openweather_api_to_gcs`, scheduled daily at 9:00 AM Asia/Kolkata.
- Transform DAG: `transformed_weather_data_to_bq`, triggered by the extract DAG.
- BigQuery target: `pioneering-flow-436606-t9.weather_analytics.forecast`.
- Failure alerts: Airflow email notifications through Gmail SMTP configured in Cloud Composer.

The `weather_airflow_dags/email_delivery_test.py` DAG is a manual-only email test. Remove it after email delivery has been verified if it is no longer needed.
