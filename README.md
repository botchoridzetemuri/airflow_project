# Airflow → MongoDB Data Pipeline

## Description
This project uses Apache Airflow to process data and store the results in MongoDB.
After processing, several MongoDB aggregation queries were executed.

## Completed Tasks
- Top 5 frequently occurring comments
- Entries where the `content` field is less than 5 characters
- Average rating per day (returned as timestamp)

## Airflow DAG
Below are screenshots of DAGs:

![first Dag](images/Dag_1.png)

![Second DAG](images/Dag_2.png)

![DAGs](images/Dags.png)
