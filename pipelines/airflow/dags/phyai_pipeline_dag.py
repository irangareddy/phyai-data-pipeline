
from __future__ import annotations

import pendulum

from airflow.models.dag import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.postgres.operators.postgres import PostgresOperator
import pandas as pd
import ast
import logging

# Configure logging
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')


def parse_inrow_cooler_data(file_path: str) -> pd.DataFrame:
    """Parses the in-row cooler sensor data from a text file."""
    data = []
    try:
        with open(file_path, 'r') as f:
            next(f)  # skip header
            for line in f:
                try:
                    d = ast.literal_eval(line)
                    for timestamp, values in d.items():
                        row = {'timestamp': timestamp}
                        for item in values:
                            for key, val in item.items():
                                row[key] = val
                        data.append(row)
                except (ValueError, SyntaxError):
                    logging.warning(f"Skipping invalid line in {file_path}: {line.strip()}")
                    pass
    except FileNotFoundError:
        logging.error(f"File not found: {file_path}")
    return pd.DataFrame(data)


def parse_netbotz_data(file_path: str) -> pd.DataFrame:
    """Parses the Netbotz sensor data from a text file."""
    data = []
    try:
        with open(file_path, 'r') as f:
            next(f)  # skip header
            for line in f:
                try:
                    d = ast.literal_eval(line)
                    for timestamp, values in d.items():
                        row = {'timestamp': timestamp}
                        for item in values:
                            for key, val in item.items():
                                if key != 'Temperature (1)':
                                    row[key] = val
                        data.append(row)
                except (ValueError, SyntaxError):
                    logging.warning(f"Skipping invalid line in {file_path}: {line.strip()}")
                    pass
    except FileNotFoundError:
        logging.error(f"File not found: {file_path}")
    return pd.DataFrame(data)


def ingest_and_transform_data_task(**kwargs):
    """Airflow task to ingest and transform data."""
    logging.info("Starting data ingestion and transformation task...")
    
    # Sensor data
    df_inrow_opened = parse_inrow_cooler_data('/opt/airflow/data/previousDesign/inrow_cooler_sensor_door_opened.txt')
    df_netbotz_opened = parse_netbotz_data('/opt/airflow/data/previousDesign/netbotz_sensor_values_door_opened_temperature.txt')
    df_opened = pd.merge(df_inrow_opened, df_netbotz_opened, on='timestamp')

    df_inrow_closed = parse_inrow_cooler_data('/opt/airflow/data/retrofittedDesign/inrow_cooler_sensor_door_closed.txt')
    df_netbotz_closed = parse_netbotz_data('/opt/airflow/data/retrofittedDesign/netbotz_sensor_values_door_closed_temperature.txt')
    df_closed = pd.merge(df_inrow_closed, df_netbotz_closed, on='timestamp')

    # Layout data
    df_layout_previous = pd.read_csv('/opt/airflow/experimental/previousDesign/layout.csv')
    df_layout_retrofitted = pd.read_csv('/opt/airflow/experimental/retrofittedDesign/layout.csv')
    df_layout_fictious_previous = pd.read_csv('/opt/airflow/fictiousScenarios/previousDesign/layout.csv')
    df_layout_fictious_retrofitted = pd.read_csv('/opt/airflow/fictiousScenarios/retrofittedDesign/layout.csv')

    # Probes data
    df_probes_T = pd.read_csv('/opt/airflow/postProcess/postProcessing/probes/0/T.csv', header=None)
    num_probes = len(df_probes_T.columns) - 1
    df_probes_T.columns = ['Time'] + [f'Probe_{i+1}' for i in range(num_probes)]

    # Push to XCom
    kwargs['ti'].xcom_push(key='df_opened', value=df_opened.to_json())
    kwargs['ti'].xcom_push(key='df_closed', value=df_closed.to_json())
    kwargs['ti'].xcom_push(key='df_layout_previous', value=df_layout_previous.to_json())
    kwargs['ti'].xcom_push(key='df_layout_retrofitted', value=df_layout_retrofitted.to_json())
    kwargs['ti'].xcom_push(key='df_layout_fictious_previous', value=df_layout_fictious_previous.to_json())
    kwargs['ti'].xcom_push(key='df_layout_fictious_retrofitted', value=df_layout_fictious_retrofitted.to_json())
    kwargs['ti'].xcom_push(key='df_probes_T', value=df_probes_T.to_json())

    logging.info("Data ingestion and transformation task completed.")


def load_to_warehouse_task(**kwargs):
    """Airflow task to load data into the data warehouse."""
    from sqlalchemy import create_engine

    logging.info("Starting data loading task...")
    ti = kwargs['ti']
    
    # Pull from XCom
    df_opened = pd.read_json(ti.xcom_pull(key='df_opened', task_ids='ingest_and_transform_data_task'))
    df_closed = pd.read_json(ti.xcom_pull(key='df_closed', task_ids='ingest_and_transform_data_task'))
    df_layout_previous = pd.read_json(ti.xcom_pull(key='df_layout_previous', task_ids='ingest_and_transform_data_task'))
    df_layout_retrofitted = pd.read_json(ti.xcom_pull(key='df_layout_retrofitted', task_ids='ingest_and_transform_data_task'))
    df_layout_fictious_previous = pd.read_json(ti.xcom_pull(key='df_layout_fictious_previous', task_ids='ingest_and_transform_data_task'))
    df_layout_fictious_retrofitted = pd.read_json(ti.xcom_pull(key='df_layout_fictious_retrofitted', task_ids='ingest_and_transform_data_task'))
    df_probes_T = pd.read_json(ti.xcom_pull(key='df_probes_T', task_ids='ingest_and_transform_data_task'))

    engine = create_engine('postgresql://airflow:airflow@postgres:5432/airflow')

    df_opened.to_sql('sensor_data_previous', engine, if_exists='replace', index=False)
    df_closed.to_sql('sensor_data_retrofitted', engine, if_exists='replace', index=False)
    df_layout_previous.to_sql('layout_experimental_previous', engine, if_exists='replace', index=False)
    df_layout_retrofitted.to_sql('layout_experimental_retrofitted', engine, if_exists='replace', index=False)
    df_layout_fictious_previous.to_sql('layout_fictious_previous', engine, if_exists='replace', index=False)
    df_layout_fictious_retrofitted.to_sql('layout_fictious_retrofitted', engine, if_exists='replace', index=False)
    df_probes_T.to_sql('probes_temperature', engine, if_exists='replace', index=False)

    logging.info("Data loading task completed.")


def verify_data_task():
    """Airflow task to verify data in the data warehouse."""
    from sqlalchemy import create_engine
    logging.info("Starting data verification task...")
    engine = create_engine('postgresql://airflow:airflow@postgres:5432/airflow')

    tables_to_verify = [
        "sensor_data_previous",
        "layout_experimental_previous",
        "probes_temperature"
    ]

    for table_name in tables_to_verify:
        logging.info(f"--- Verification for table: {table_name} ---")
        df = pd.read_sql(f'SELECT * FROM {table_name} LIMIT 3', engine)
        logging.info(df.to_string())

with DAG(
    dag_id="phyai_pipeline",
    start_date=pendulum.datetime(2023, 1, 1, tz="UTC"),
    catchup=False,
    schedule=None,
    tags=["phyai"],
) as dag:
    create_tables = PostgresOperator(
        task_id="create_tables",
        postgres_conn_id="postgres_default",
        sql="""
            CREATE TABLE IF NOT EXISTS sensor_data_previous (
                timestamp TEXT, "Supply Air Temperature" REAL, "Return Air Temperature" REAL,
                "Chilled Water Flow Rate" REAL, "Chilled Water Valve" REAL, "Fan Speed" REAL,
                "Temperature (Cabin 3 - Back - 34U)" REAL, "Temperature (Cabin 3 - Back - 32U)" REAL,
                "Temperature (Cabin 3 - Back - 30U)" REAL, "Temperature (Cabin 3 - Back - 28U)" REAL,
                "Temperature (Cabin 3 - Back - 26U)" REAL, "Temperature (Cabin 3 - Back - 24U)" REAL,
                "Temperature (Cabin 3 - Back - 22U)" REAL, "Temperature (Cabin 3 - Back - 20U)" REAL,
                "Temperature (Cabin 3 - Front - 1U)" REAL, "Temperature (Cabin 3 - Back - 18U)" REAL,
                "Temperature (Cabin 3 - Back - 36U)" REAL
            );
            CREATE TABLE IF NOT EXISTS sensor_data_retrofitted (
                timestamp TEXT, "Supply Air Temperature" REAL, "Return Air Temperature" REAL,
                "Chilled Water Flow Rate" REAL, "Chilled Water Valve" REAL, "Fan Speed" REAL,
                "Temperature (Cabin 3 - Back - 34U)" REAL, "Temperature (Cabin 3 - Back - 32U)" REAL,
                "Temperature (Cabin 3 - Back - 30U)" REAL, "Temperature (Cabin 3 - Back - 28U)" REAL,
                "Temperature (Cabin 3 - Back - 26U)" REAL, "Temperature (Cabin 3 - Back - 24U)" REAL,
                "Temperature (Cabin 3 - Back - 22U)" REAL, "Temperature (Cabin 3 - Back - 20U)" REAL,
                "Temperature (Cabin 3 - Front - 1U)" REAL, "Temperature (Cabin 3 - Back - 18U)" REAL,
                "Temperature (Cabin 3 - Back - 36U)" REAL
            );
            CREATE TABLE IF NOT EXISTS layout_experimental_previous (
                Rack INTEGER, "First Row" INTEGER, Height INTEGER, Type TEXT, Model TEXT,
                pwrConsumption INTEGER, Q REAL, rpm INTEGER, condition TEXT
            );
            CREATE TABLE IF NOT EXISTS layout_experimental_retrofitted (
                Rack INTEGER, "First Row" INTEGER, Height INTEGER, Type TEXT, Model TEXT,
                pwrConsumption INTEGER, Q REAL, rpm INTEGER, condition TEXT
            );
            CREATE TABLE IF NOT EXISTS layout_fictious_previous (
                Rack INTEGER, "First Row" INTEGER, Height INTEGER, Type TEXT,
                pwrConsumption INTEGER, Q REAL
            );
            CREATE TABLE IF NOT EXISTS layout_fictious_retrofitted (
                Rack INTEGER, "First Row" INTEGER, Height INTEGER, Type TEXT,
                pwrConsumption INTEGER, Q REAL
            );
            CREATE TABLE IF NOT EXISTS probes_temperature (
                Time REAL, Probe_1 REAL, Probe_2 REAL, Probe_3 REAL, Probe_4 REAL, Probe_5 REAL,
                Probe_6 REAL, Probe_7 REAL, Probe_8 REAL, Probe_9 REAL, Probe_10 REAL,
                Probe_11 REAL, Probe_12 REAL, Probe_13 REAL, Probe_14 REAL, Probe_15 REAL,
                Probe_16 REAL
            );
        """,
    )

    ingest_and_transform = PythonOperator(
        task_id="ingest_and_transform_data_task",
        python_callable=ingest_and_transform_data_task,
    )

    load_to_warehouse = PythonOperator(
        task_id="load_to_warehouse_task",
        python_callable=load_to_warehouse_task,
    )

    verify_data = PythonOperator(
        task_id="verify_data_task",
        python_callable=verify_data_task,
    )

    create_tables >> ingest_and_transform >> load_to_warehouse >> verify_data
