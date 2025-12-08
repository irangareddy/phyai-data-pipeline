# Airflow Pipeline Instructions

This document provides instructions on how to run the Airflow data pipeline using Docker Compose.

---

### 1. Start the Airflow Environment

To start the Airflow environment, run the following command in your terminal from the root of the project directory:

```bash
docker-compose up -d
```

**Explanation:**
*   `docker-compose up -d`: This command will start all the services defined in the `docker-compose.yml` file in detached mode. This includes the Airflow webserver, scheduler, and the PostgreSQL database.

It might take a few minutes for the environment to be fully ready.

---

### 2. Access the Airflow UI

Once the services are running, you can access the Airflow UI in your web browser at the following address:

[http://localhost:8080](http://localhost:8080)

**Login Credentials:**
*   **Username:** `admin`
*   **Password:** `admin`

---

### 3. Trigger the DAG

1.  In the Airflow UI, you should see the `phyai_pipeline` DAG in the list of DAGs.
2.  To trigger the DAG manually, click the "Play" button on the right side of the DAG's name.

---

### 4. Monitor the Pipeline

You can monitor the progress of the pipeline in the Airflow UI:

*   **DAGs View:** The main view shows the status of the DAG runs (running, success, failed).
*   **Graph View:** This view shows the tasks in the DAG and their dependencies. You can click on each task to see its status and logs.
*   **Logs:** You can view the detailed logs for each task by clicking on the task in the Graph View and then clicking on the "Log" button.

---

### 5. Verify the Data in PostgreSQL

After the pipeline has finished successfully, you can verify the data in the PostgreSQL database. You can connect to the database using any SQL client.

**Connection Details:**
*   **Host:** `localhost`
*   **Port:** `5432`
*   **Database:** `airflow`
*   **Username:** `airflow`
*   **Password:** `airflow`

You can then run SQL queries to inspect the tables that were created by the pipeline, for example:

```sql
SELECT * FROM sensor_data_previous LIMIT 10;
SELECT * FROM layout_experimental_previous LIMIT 10;
SELECT * FROM probes_temperature LIMIT 10;
```

---

### Next Steps

Once you have successfully run the pipeline and verified the data, we can move on to the next steps, which could include:

*   **Feature engineering:** Preparing the data for model training.
*   **Model training:** Training a PIML model on the data in the data warehouse.
*   **Moving the pipeline to the cloud.**
