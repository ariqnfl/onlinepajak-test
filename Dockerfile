FROM apache/airflow:2.9.3-python3.11

USER root

# Install git (required by dbt)
RUN apt-get update && apt-get install -y git && apt-get clean

USER airflow

# Copy and install all Python dependencies
COPY requirements.txt /requirements.txt
RUN pip install --no-cache-dir -r /requirements.txt
