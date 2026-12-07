from datetime import datetime

from airflow import DAG
from airflow.operators.email import EmailOperator


with DAG(
    dag_id="email_delivery_test",
    start_date=datetime(2026, 12, 7),
    schedule=None,
    catchup=False,
    tags=["email", "test"],
) as dag:
    send_test_email = EmailOperator(
        task_id="send_test_email",
        to="chandinijami321@gmail.com",
        subject="Composer email delivery test",
        html_content="If you received this message, Composer email delivery works.",
    )
