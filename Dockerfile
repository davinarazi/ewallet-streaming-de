FROM apache/airflow:3.4.1
RUN pip install --no-cache-dir google-cloud-bigquery

FROM apache/airflow:3.4.1
RUN pip install --no-cache-dir google-cloud-bigquery pandas pyarrow