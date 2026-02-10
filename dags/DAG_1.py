from __future__ import annotations

import os
from datetime import datetime

import pandas as pd
from airflow import DAG
from airflow.sdk import task, TaskGroup, Asset
from airflow.providers.standard.sensors.filesystem import FileSensor
from airflow.providers.standard.operators.bash import BashOperator

FILE_PATH = "/opt/airflow/data/incoming/tiktok_google_play_reviews.csv"
PROCESSED_DIR = "/opt/airflow/data/processed"
STEP1_OUT = "/opt/airflow/data/processed/step1_no_nulls.csv"
STEP2_OUT = "/opt/airflow/data/processed/step2_sorted.csv"
FINAL_OUT = "/opt/airflow/data/processed/final_processed.csv"

FINAL_ASSET = Asset("file:///opt/airflow/data/processed/final_processed.csv")

with DAG(
    dag_id="data_pipeline",
    start_date=datetime(2025, 1, 1),
    schedule=None,
    catchup=False,
) as dag:

    wait_for_file = FileSensor(
        task_id="wait_for_file",
        filepath=FILE_PATH,
        poke_interval=2,
        timeout=30,
        mode="poke",
    )

    @task.branch(task_id="check_if_file_empty")
    def check_if_file_empty():
        return "log_empty_file" if os.path.getsize(FILE_PATH) == 0 else "transformations.start"

    log_empty_file = BashOperator(
        task_id="log_empty_file",
        bash_command="bash -c '/opt/airflow/scripts/log_empty.sh'",
    )

    with TaskGroup(group_id="transformations") as transformations:

        @task(task_id="start")
        def start():
            print("Starting transformations")


        @task(task_id="ensure_processed_dir")
        def ensure_processed_dir():
            os.makedirs(PROCESSED_DIR, exist_ok=True)

        @task(task_id="replace_nulls")
        def replace_nulls() -> str:
            df = pd.read_csv(FILE_PATH)
            df = df.fillna("-")
            df = df.replace(to_replace=r"(?i)^null$", value="-", regex=True)
            df.to_csv(STEP1_OUT, index=False)
            return STEP1_OUT

        @task(task_id="sort_by_at")
        def sort_by_at(input_path: str) -> str:
            df = pd.read_csv(input_path)
            df["at"] = pd.to_datetime(df["at"], errors="coerce", utc=True)
            df = df.sort_values(by="at")
            df.to_csv(STEP2_OUT, index=False)
            return STEP2_OUT

        @task(task_id="clean_content", outlets=[FINAL_ASSET])
        def clean_content(input_path: str) -> str:
            df = pd.read_csv(input_path)
            df["content"] = (
                df["content"]
                .astype(str)
                .str.replace(r"[^\w\s\.\,\!\?\:\;\-\'\"\(\)]", "", regex=True)
                .str.replace(r"\s+", " ", regex=True)
                .str.strip()
            )
            df.to_csv(FINAL_OUT, index=False)
            return FINAL_OUT

        start_task = start()
        mkdir_task = ensure_processed_dir()
        step1 = replace_nulls()
        step2 = sort_by_at(step1)
        step3 = clean_content(step2)

        start_task >> mkdir_task >> step1 >> step2 >> step3

    wait_for_file >> check_if_file_empty() >> [log_empty_file, start_task]
