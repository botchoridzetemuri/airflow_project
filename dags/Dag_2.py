from __future__ import annotations

from datetime import datetime
import pandas as pd
from pymongo import MongoClient

from airflow.sdk import DAG, Asset, task

FILE_IN = "/opt/airflow/data/processed/final_processed.csv"
FINAL_ASSET = Asset("file:///opt/airflow/data/processed/final_processed.csv")

with DAG(
    dag_id="load_processed_to_mongo",
    start_date=datetime(2025, 1, 1),
    schedule=[FINAL_ASSET],
    catchup=False,
) as dag:

    @task(inlets=[FINAL_ASSET])
    def load_csv_to_mongo():
        df = pd.read_csv(FILE_IN)

        client = MongoClient("mongodb://mongo:27017")
        db = client["airflow_data"]
        coll = db["reviews"]

        records = df.to_dict(orient="records")

        if records:
            coll.insert_many(records)

        print(f"Inserted {len(records)} documents into MongoDB")

    load_csv_to_mongo()

