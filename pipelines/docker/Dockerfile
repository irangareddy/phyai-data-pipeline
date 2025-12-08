FROM apache/airflow:2.8.1

USER root
# Install netcat-openbsd for the wait-for-postgres command
RUN apt-get update && apt-get install -y netcat-openbsd && rm -rf /var/lib/apt/lists/*
# Use the default entrypoint from the base image

# Install python packages
COPY ../../config/requirements.txt /requirements.txt
RUN pip install --no-cache-dir -r /requirements.txt

USER airflow