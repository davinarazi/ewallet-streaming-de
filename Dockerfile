FROM apache/airflow:3.4.1
RUN pip install --no-cache-dir google-cloud-bigquery

FROM apache/airflow:3.4.1
RUN pip install --no-cache-dir google-cloud-bigquery pandas pyarrow

RUN python -m venv /home/airflow/dbt_venv && \
    /home/airflow/dbt_venv/bin/pip install --no-cache-dir dbt-bigquery