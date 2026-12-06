import pendulum
from airflow import DAG
from airflow.utils.dates import days_ago
from airflow.operators.trigger_dagrun import TriggerDagRunOperator
from airflow.operators.python import PythonVirtualenvOperator
from airflow.operators.python import PythonOperator
from airflow.providers.google.cloud.hooks.gcs import GCSHook
from airflow.models import Variable
from datetime import timedelta

default_args = {
    "owner": "airflow",
    "depends_on_past": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
    "email": ["chandinijami321@gmail.com"],
    "email_on_failure": True,
    "email_on_retry": False,
}


with DAG(
    dag_id="openweather_api_to_gcs",
    default_args=default_args,
    description="Fetch 5-day weather forecasts for multiple Indian cities and upload to GCS",
    start_date=pendulum.datetime(2026, 12, 6, tz="Asia/Kolkata"),
    schedule="0 9 * * *",
    catchup=False,
    tags=["weather", "gcs"],
) as dag:

    # --------------------------------------------------
    # Task 1: Extract weather data using Python Virtualenv
    # --------------------------------------------------

    def _extract_openweather(api_key: str) -> str:

        import requests
        import pandas as pd

        endpoint = "https://api.openweathermap.org/data/2.5/forecast"

        cities = [
            "Hyderabad,IN",
            "Bangalore,IN",
            "Chennai,IN",
            "Mumbai,IN"
        ]

        all_data = []

        for city in cities:

            params = {
                "q": city,
                "appid": api_key,
                "units": "metric"
            }

            response = requests.get(
                endpoint,
                params=params,
                timeout=30
            )

            response.raise_for_status()

            weather_data = response.json()

            df = pd.json_normalize(weather_data["list"])

            df["city"] = weather_data["city"]["name"]
            df["country"] = weather_data["city"]["country"]

            all_data.append(df)

        final_df = pd.concat(
            all_data,
            ignore_index=True
        )

        return final_df.to_csv(index=False)


    extract_weather = PythonVirtualenvOperator(
        task_id="extract_weather_data",
        python_callable=_extract_openweather,
        requirements=[
            "pandas==2.2.3",
            "requests==2.31.0",
        ],
        system_site_packages=True,
        op_kwargs={
            "api_key": Variable.get("openweather_api_key")
        },
    )


    # --------------------------------------------------
    # Task 2: Upload CSV data to Google Cloud Storage
    # --------------------------------------------------

    def _upload_to_gcs(ds: str, **kwargs):

        ti = kwargs["ti"]

        csv_data = ti.xcom_pull(
            task_ids="extract_weather_data"
        )

        hook = GCSHook()

        hook.upload(
            bucket_name="weather-data-project",
            object_name=f"weather/{ds}/forecast.csv",
            data=csv_data,
            mime_type="text/csv",
        )


    upload_to_gcs = PythonOperator(
        task_id="upload_to_gcs",
        python_callable=_upload_to_gcs,
        op_kwargs={
            "ds": "{{ ds }}"
        },
    )


    # --------------------------------------------------
    # Task 3: Trigger downstream DAG
    # --------------------------------------------------

    trigger_transform = TriggerDagRunOperator(
        task_id="trigger_data_transform_dag",
        trigger_dag_id="transformed_weather_data_to_bq",
        conf={"source_ds": "{{ ds }}"},
        wait_for_completion=False,
    )


    # --------------------------------------------------
    # DAG dependencies
    # --------------------------------------------------

    extract_weather >> upload_to_gcs >> trigger_transform
