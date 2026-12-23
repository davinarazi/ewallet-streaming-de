FROM apache/airflow:3.4.1

RUN pip install --no-cache-dir google-cloud-bigquery pandas pyarrow clickhouse-connect db-dtypes

COPY wheels/ /tmp/wheels/
RUN python -m venv /home/airflow/dbt_venv && \
    /home/airflow/dbt_venv/bin/pip install --no-cache-dir /tmp/wheels/*.whl "dbt-core<1.13" "dbt-bigquery==1.12.5"