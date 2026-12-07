from datetime import datetime, timedelta
from airflow import DAG
from airflow.providers.google.cloud.operators.dataproc import DataprocCreateBatchOperator
from airflow.providers.google.cloud.operators.bigquery import (
    BigQueryDeleteTableOperator,
    BigQueryInsertJobOperator,
)

# DAG default arguments
default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
    'start_date': datetime(2026, 12, 5),
    'email': ["chandinijami321@gmail.com"],
    'email_on_failure': True,
    'email_on_retry': False,
}

# Define the DAG
with DAG(
    dag_id="transformed_weather_data_to_bq",
    default_args=default_args,
    schedule_interval=None,
    catchup=False,
) as dag:

    project_id = "pioneering-flow-436606-t9"
    dataset_id = "weather_analytics"
    table_id = "forecast"
    staging_table_id = "forecast_staging_{{ ts_nodash | lower }}"
    batch_id = "weather-data-batch-{{ ts_nodash | lower }}-{{ ti.try_number }}"

    # Submit PySpark job to Dataproc Serverless
    batch_details = {
        "pyspark_batch": {
            "main_python_file_uri": f"gs://weather-data-project/script/weather_data_processing.py",
            "python_file_uris": [],
            "jar_file_uris": [],
            "args": [
                "{{ dag_run.conf.get('source_ds', ds) }}",
                "{{ ts_nodash | lower }}",
            ]
        },
        "runtime_config": {
            "version": "2.2",
        },
        "environment_config": {
            "execution_config": {
                 "service_account": (
                     "119944662614-compute@developer.gserviceaccount.com"
                 ),
                 "network_uri": (
                     "projects/pioneering-flow-436606-t9/global/networks/default"
                 ),
                 "subnetwork_uri": (
                     "projects/pioneering-flow-436606-t9/regions/asia-south1/subnetworks/default"
                 ),
            }
        },
    }

    pyspark_task = DataprocCreateBatchOperator(
        task_id="spark_job_on_dataproc_serverless",
        batch=batch_details,
        batch_id=batch_id,
        project_id=project_id,
        region="asia-south1",
        gcp_conn_id="google_cloud_default",
    )

    merge_sql = f"""
    ALTER TABLE `{project_id}.{dataset_id}.{table_id}`
      ADD COLUMN IF NOT EXISTS city STRING;
    ALTER TABLE `{project_id}.{dataset_id}.{table_id}`
      ADD COLUMN IF NOT EXISTS country STRING;

    MERGE `{project_id}.{dataset_id}.{table_id}` AS T
    USING `{project_id}.{dataset_id}.{staging_table_id}` AS S
      ON T.city = S.city AND T.dt = S.dt
    WHEN MATCHED THEN UPDATE SET
      country = S.country,
      forecast_time = S.forecast_time,
      weather = S.weather,
      visibility = S.visibility,
      pop = S.pop,
      temp = S.temp,
      feels_like = S.feels_like,
      min_temp = S.min_temp,
      max_temp = S.max_temp,
      pressure = S.pressure,
      sea_level = S.sea_level,
      ground_level = S.ground_level,
      humidity = S.humidity,
      temp_kf = S.temp_kf,
      clouds_all = S.clouds_all,
      wind_speed = S.wind_speed,
      wind_deg = S.wind_deg,
      wind_gust = S.wind_gust,
      sys_pod = S.sys_pod,
      rain_3h = S.rain_3h
    WHEN NOT MATCHED THEN INSERT (
      dt, forecast_time, weather, visibility, pop, temp, feels_like,
      min_temp, max_temp, pressure, sea_level, ground_level, humidity,
      temp_kf, clouds_all, wind_speed, wind_deg, wind_gust, sys_pod,
      rain_3h, city, country
    ) VALUES (
      S.dt, S.forecast_time, S.weather, S.visibility, S.pop, S.temp,
      S.feels_like, S.min_temp, S.max_temp, S.pressure, S.sea_level,
      S.ground_level, S.humidity, S.temp_kf, S.clouds_all, S.wind_speed,
      S.wind_deg, S.wind_gust, S.sys_pod, S.rain_3h, S.city, S.country
    );
    """

    merge_to_bigquery = BigQueryInsertJobOperator(
        task_id="merge_weather_forecast_to_bigquery",
        configuration={
            "query": {
                "query": merge_sql,
                "useLegacySql": False,
            }
        },
        project_id=project_id,
        location="asia-south1",
        gcp_conn_id="google_cloud_default",
    )

    delete_staging_table = BigQueryDeleteTableOperator(
        task_id="delete_staging_table",
        deletion_dataset_table=(
            f"{project_id}.{dataset_id}.{staging_table_id}"
        ),
        ignore_if_missing=True,
        gcp_conn_id="google_cloud_default",
    )

    pyspark_task >> merge_to_bigquery >> delete_staging_table
    
