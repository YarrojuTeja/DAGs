from datetime import datetime, timedelta

from airflow import DAG
from airflow.providers.standard.operators.bash import BashOperator
from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.providers.standard.operators.python import PythonOperator
from google.cloud import bigquery

OWNER = "TEJA"
SOURCE_URI = "gs://teja-bucket-b56/ecommerce_sales_analytics_5000.csv"
BUCKET = "gs://ecommerce_dag_b56"
TARGET_URI = f"{BUCKET}/ecommerce_sales_analytics_5000.csv"

default_args = {
    "owner": OWNER,
    "depends_on_past": False,
    "retries": 3,
    "retry_delay": timedelta(minutes=1),
}


# ---------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------
def _create_dataset(name):
    client = bigquery.Client()
    dataset = bigquery.Dataset(f"{client.project}.{name}")
    client.create_dataset(dataset, exists_ok=True, timeout=30)  # idempotent


def _create_table(dataset, table, schema):
    client = bigquery.Client()
    table_id = f"{client.project}.{dataset}.{table}"
    client.create_table(bigquery.Table(table_id, schema=schema), exists_ok=True)


AUDIT_SCHEMA = [
    bigquery.SchemaField("dataset_name", "STRING", mode="REQUIRED"),
    bigquery.SchemaField("table_name", "STRING", mode="REQUIRED"),
    bigquery.SchemaField("no_of_rows", "INTEGER", mode="REQUIRED"),
    bigquery.SchemaField("load_dt", "DATETIME", mode="REQUIRED"),
    bigquery.SchemaField("created_by", "STRING", mode="REQUIRED"),
]


# ---------------------------------------------------------------
# Dataset creation
# ---------------------------------------------------------------
def create_stage_dataset_func():
    _create_dataset("STAGE_DATASET")


def create_hist_dataset_func():
    _create_dataset("HIST_DATASET")


def create_audit_dataset_func():
    _create_dataset("AUDIT_DATASET")


# ---------------------------------------------------------------
# Table creation
# ---------------------------------------------------------------
def create_stage_table_func():
    # Stage = raw strings; NULLABLE so blank CSV cells don't fail the load
    cols = [
        "order_id", "order_date", "customer_id", "product_category", "region",
        "quantity", "unit_price", "discount", "payment_method",
        "delivery_days", "customer_rating", "revenue",
    ]
    schema = [bigquery.SchemaField(c, "STRING", mode="NULLABLE") for c in cols]
    _create_table("STAGE_DATASET", "ecommerce_stage_table", schema)


def create_hist_table_func():
    schema = [
        bigquery.SchemaField("order_id", "INTEGER", mode="REQUIRED"),
        bigquery.SchemaField("order_date", "DATE", mode="REQUIRED"),
        bigquery.SchemaField("customer_id", "INTEGER", mode="REQUIRED"),
        bigquery.SchemaField("product_category", "STRING", mode="REQUIRED"),
        bigquery.SchemaField("region", "STRING", mode="REQUIRED"),
        bigquery.SchemaField("quantity", "INTEGER", mode="REQUIRED"),
        bigquery.SchemaField("unit_price", "FLOAT", mode="REQUIRED"),
        bigquery.SchemaField("discount", "FLOAT", mode="REQUIRED"),
        bigquery.SchemaField("payment_method", "STRING", mode="REQUIRED"),
        bigquery.SchemaField("delivery_days", "INTEGER", mode="REQUIRED"),
        bigquery.SchemaField("customer_rating", "FLOAT", mode="REQUIRED"),
        bigquery.SchemaField("revenue", "FLOAT", mode="REQUIRED"),
    ]
    _create_table("HIST_DATASET", "ecommerce_hist_table", schema)


def create_stg_audit_table_func():
    _create_table("AUDIT_DATASET", "audit_stage_table", AUDIT_SCHEMA)


def create_his_audit_table_func():
    _create_table("AUDIT_DATASET", "audit_his_table", AUDIT_SCHEMA)


# ---------------------------------------------------------------
# Data loading
# ---------------------------------------------------------------
def load_gcs_to_stage_func():
    client = bigquery.Client()
    table_id = f"{client.project}.STAGE_DATASET.ecommerce_stage_table"
    job_config = bigquery.LoadJobConfig(
        source_format=bigquery.SourceFormat.CSV,
        skip_leading_rows=1,
        # Replace on every run so daily runs don't duplicate rows
        write_disposition=bigquery.WriteDisposition.WRITE_TRUNCATE,
        schema=client.get_table(table_id).schema,
    )
    client.load_table_from_uri(TARGET_URI, table_id, job_config=job_config).result()


def load_stage_to_hist_func():
    client = bigquery.Client()
    p = client.project
    # Full refresh so reruns don't duplicate rows
    client.query(f"TRUNCATE TABLE `{p}.HIST_DATASET.ecommerce_hist_table`").result()
    client.query(f"""
        INSERT INTO `{p}.HIST_DATASET.ecommerce_hist_table`
            (order_id, order_date, customer_id, product_category, region,
             quantity, unit_price, discount, payment_method,
             delivery_days, customer_rating, revenue)
        SELECT
            SAFE_CAST(order_id AS INT64),
            SAFE.PARSE_DATE('%m/%d/%Y', order_date),
            SAFE_CAST(customer_id AS INT64),
            INITCAP(TRIM(product_category)),
            INITCAP(TRIM(region)),
            SAFE_CAST(quantity AS INT64),
            SAFE_CAST(unit_price AS FLOAT64),
            SAFE_CAST(discount AS FLOAT64),
            TRIM(payment_method),
            SAFE_CAST(delivery_days AS INT64),
            SAFE_CAST(customer_rating AS FLOAT64),
            SAFE_CAST(revenue AS FLOAT64)
        FROM `{p}.STAGE_DATASET.ecommerce_stage_table`
    """).result()


# ---------------------------------------------------------------
# Audit
# ---------------------------------------------------------------
def _audit(audit_table, dataset, table):
    client = bigquery.Client()
    p = client.project
    client.query(f"""
        INSERT INTO `{p}.AUDIT_DATASET.{audit_table}`
        SELECT '{dataset}', '{table}', COUNT(*), CURRENT_DATETIME(), '{OWNER}'
        FROM `{p}.{dataset}.{table}`
    """).result()


def stage_audit_func():
    _audit("audit_stage_table", "STAGE_DATASET", "ecommerce_stage_table")


def hist_audit_func():
    _audit("audit_his_table", "HIST_DATASET", "ecommerce_hist_table")


# ---------------------------------------------------------------
# DAG
# ---------------------------------------------------------------
with DAG(
    "LOADING_FILE_GCS_TO_BIGQUERY",
    default_args=default_args,
    start_date=datetime(2024, 1, 1),
    schedule="@daily",
    catchup=False,
    tags=["GCP", "BigQuery", "ETL"],
) as dag:

    empty_start = EmptyOperator(task_id="start")

    # Create the bucket only if it doesn't exist (gsutil mb fails on reruns)
    create_bucket = BashOperator(
        task_id="create_bucket",
        bash_command=f"gsutil ls -b {BUCKET} || gsutil mb {BUCKET}",
    )

    copyfile = BashOperator(
        task_id="copydata",
        bash_command=f"gsutil cp {SOURCE_URI} {BUCKET}/",
    )

    create_stage_dataset = PythonOperator(
        task_id="create_stage_dataset", python_callable=create_stage_dataset_func)
    create_hist_dataset = PythonOperator(
        task_id="create_hist_dataset", python_callable=create_hist_dataset_func)
    create_audit_dataset = PythonOperator(
        task_id="create_audit_dataset", python_callable=create_audit_dataset_func)

    create_stage_table = PythonOperator(
        task_id="create_stage_table", python_callable=create_stage_table_func)
    create_hist_table = PythonOperator(
        task_id="create_hist_table", python_callable=create_hist_table_func)
    create_stage_audit_table = PythonOperator(
        task_id="create_stage_audit_table", python_callable=create_stg_audit_table_func)
    create_his_audit_table = PythonOperator(
        task_id="create_his_audit_table", python_callable=create_his_audit_table_func)

    loading_gcs_to_bq = PythonOperator(
        task_id="loading_data_gcs_to_bq", python_callable=load_gcs_to_stage_func)
    loading_stage_to_hist = PythonOperator(
        task_id="loading_stage_to_hist", python_callable=load_stage_to_hist_func)

    stage_audit_load = PythonOperator(
        task_id="stage_audit_load", python_callable=stage_audit_func)
    hist_audit_load = PythonOperator(
        task_id="hist_audit_load", python_callable=hist_audit_func)

    empty_stop = EmptyOperator(task_id="stop")

    # TASK Dependencies
    empty_start >> create_bucket >> copyfile
    copyfile >> [create_stage_dataset, create_hist_dataset, create_audit_dataset]

    create_stage_dataset >> create_stage_table
    create_hist_dataset >> create_hist_table
    create_audit_dataset >> [create_stage_audit_table, create_his_audit_table]

    [copyfile, create_stage_table] >> loading_gcs_to_bq
    [loading_gcs_to_bq, create_stage_audit_table] >> stage_audit_load
    [loading_gcs_to_bq, create_hist_table] >> loading_stage_to_hist
    [loading_stage_to_hist, create_his_audit_table] >> hist_audit_load