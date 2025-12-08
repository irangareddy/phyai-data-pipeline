# Cloud Data Pipeline Plan for ISA Demo

This document outlines the plan to build a cloud-based data pipeline for the ISA demo. The proposed architecture will use Google Cloud Platform (GCP).

---

### 1. Cloud Architecture

The pipeline will consist of the following components:

*   **Data Ingestion:**
    *   **Source:** The local data files (`data`, `experimental`, `fictiousScenarios`, `postProcess` directories).
    *   **Storage:** Google Cloud Storage (GCS) will be used as the data lake to store the raw data.
*   **Data Transformation:**
    *   **Service:** A serverless function, either a Google Cloud Function or a containerized script on Google Cloud Run.
    *   **Trigger:** The function will be triggered whenever a new file is uploaded to the GCS bucket.
    *   **Logic:** The transformation logic will be based on the Python code in `eda.py`. It will parse the raw text and CSV files, clean the data, and format it for loading into the data warehouse.
*   **Data Warehouse:**
    *   **Service:** Google BigQuery will be used as the data warehouse.
    *   **Schema:** We will create tables in BigQuery with well-defined schemas to store the different types of data (sensor readings, layout information, and probe data).
*   **Orchestration and Monitoring:**
    *   **Service:** Google Cloud Composer (a managed Apache Airflow service) will be used to orchestrate and monitor the entire pipeline.
    *   **DAGs:** We will create Airflow Directed Acyclic Graphs (DAGs) to define the workflow, dependencies, and scheduling of the pipeline tasks.
    *   **Monitoring:** The Airflow UI will provide a visual representation of the pipeline, allowing for monitoring of task status, logs, and retries.

---

### 2. Implementation Steps

Here is a step-by-step plan for implementing the pipeline:

1.  **Setup GCP Project:**
    *   Create a new GCP project.
    *   Enable the necessary APIs: Cloud Storage, Cloud Functions, BigQuery, and Cloud Composer.

2.  **Data Ingestion:**
    *   Create a GCS bucket to act as our data lake.
    *   Upload the raw data files and directories to the GCS bucket, maintaining the original directory structure.

3.  **Data Warehouse (BigQuery):**
    *   Create a new BigQuery dataset.
    *   Define the schemas and create the following tables:
        *   `sensor_data_previous`
        *   `sensor_data_retrofitted`
        *   `layout_experimental_previous`
        *   `layout_experimental_retrofitted`
        *   `layout_fictious_previous`
        *   `layout_fictious_retrofitted`
        *   `probes_temperature`

4.  **Data Transformation (Cloud Function/Run):**
    *   Develop a Python script (based on `eda.py`) that:
        *   Is triggered by a GCS event (e.g., file upload).
        *   Reads the raw data from GCS.
        *   Parses and transforms the data into a structured format (e.g., pandas DataFrame).
        *   Loads the transformed data into the appropriate BigQuery table.
    *   Deploy this script as a Cloud Function or a Cloud Run service.

5.  **Orchestration (Cloud Composer):**
    *   Set up a Cloud Composer environment.
    *   Create a DAG that orchestrates the following tasks:
        *   A sensor to detect new files in the GCS bucket.
        *   A task to trigger the transformation (Cloud Function/Run).
        *   A task to verify that the data has been loaded correctly into BigQuery.
    *   Configure the DAG to run on a schedule or be triggered manually for the demo.

6.  **Monitoring:**
    *   Use the Airflow UI in Cloud Composer to monitor the pipeline's execution, view logs, and manage retries in case of failures.

---

### Demo Plan

For the live demo with ISA, we will:

1.  **Show the GCS bucket** with the raw data.
2.  **Manually trigger the Airflow DAG** in the Cloud Composer UI.
3.  **Walk through the execution of the DAG**, showing the logs for each task (ingestion, transformation, loading).
4.  **Show the transformed data** in the BigQuery tables.
5.  **Present the model evaluation results** of at least one LLM (as required, though this is a separate task from the pipeline itself and would likely involve using the data from BigQuery to fine-tune or evaluate a model).
