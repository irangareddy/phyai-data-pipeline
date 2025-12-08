"""
PhyAI Cloud Data Pipeline with Snowflake Integration
====================================================

This DAG implements a cloud-native ETL pipeline for the PhyAI thermal analysis project.
It processes data center thermal sensor data, layout configurations, and CFD simulation results
and loads them into Snowflake for analytics and ML model training.

Pipeline Flow:
1. Data Ingestion: Extract data from local/cloud storage
2. Data Transformation: Clean and transform sensor data, layouts, and probe data
3. Data Warehouse: Load processed data into Snowflake
4. Data Quality: Verify data integrity and completeness
5. Monitoring: Track pipeline health and performance

Author: PhyAI Team
Date: 2025-12-08
"""

from __future__ import annotations

import pendulum
import pandas as pd
import ast
import logging
import os
from typing import Dict, Any

from airflow.models.dag import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.bash import BashOperator
from airflow.providers.snowflake.operators.snowflake import SnowflakeOperator
from airflow.providers.snowflake.hooks.snowflake import SnowflakeHook
from airflow.models import Variable

# Configure logging
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')

# Configuration
SNOWFLAKE_CONN_ID = "snowflake_default"
SNOWFLAKE_DATABASE = Variable.get("SNOWFLAKE_DATABASE", "PHYAI_DWH")
SNOWFLAKE_SCHEMA = Variable.get("SNOWFLAKE_SCHEMA", "RAW_DATA")
SNOWFLAKE_WAREHOUSE = Variable.get("SNOWFLAKE_WAREHOUSE", "COMPUTE_WH")

def parse_inrow_cooler_data(file_path: str) -> pd.DataFrame:
    """
    Parses the in-row cooler sensor data from a text file.

    Args:
        file_path (str): Path to the in-row cooler sensor data file

    Returns:
        pd.DataFrame: Parsed sensor data with timestamp and metrics
    """
    data = []
    try:
        with open(file_path, 'r') as f:
            next(f)  # skip header
            for line_num, line in enumerate(f, 1):
                try:
                    d = ast.literal_eval(line.strip())
                    for timestamp, values in d.items():
                        row = {'timestamp': timestamp}
                        for item in values:
                            for key, val in item.items():
                                row[key] = val
                        data.append(row)
                except (ValueError, SyntaxError) as e:
                    logging.warning(f"Skipping invalid line {line_num} in {file_path}: {str(e)}")
                    continue
    except FileNotFoundError:
        logging.error(f"File not found: {file_path}")
        raise
    except Exception as e:
        logging.error(f"Error parsing inrow cooler data from {file_path}: {str(e)}")
        raise

    df = pd.DataFrame(data)
    logging.info(f"Parsed {len(df)} records from {file_path}")
    return df


def parse_netbotz_data(file_path: str) -> pd.DataFrame:
    """
    Parses the Netbotz sensor data from a text file.

    Args:
        file_path (str): Path to the Netbotz sensor data file

    Returns:
        pd.DataFrame: Parsed Netbotz sensor data
    """
    data = []
    try:
        with open(file_path, 'r') as f:
            next(f)  # skip header
            for line_num, line in enumerate(f, 1):
                try:
                    d = ast.literal_eval(line.strip())
                    for timestamp, values in d.items():
                        row = {'timestamp': timestamp}
                        for item in values:
                            for key, val in item.items():
                                if key != 'Temperature (1)':  # Filter out duplicate temperature reading
                                    row[key] = val
                        data.append(row)
                except (ValueError, SyntaxError) as e:
                    logging.warning(f"Skipping invalid line {line_num} in {file_path}: {str(e)}")
                    continue
    except FileNotFoundError:
        logging.error(f"File not found: {file_path}")
        raise
    except Exception as e:
        logging.error(f"Error parsing Netbotz data from {file_path}: {str(e)}")
        raise

    df = pd.DataFrame(data)
    logging.info(f"Parsed {len(df)} records from {file_path}")
    return df


def data_quality_checks(df: pd.DataFrame, table_name: str) -> Dict[str, Any]:
    """
    Performs data quality checks on a DataFrame.

    Args:
        df (pd.DataFrame): DataFrame to check
        table_name (str): Name of the table for logging

    Returns:
        Dict[str, Any]: Data quality metrics
    """
    metrics = {
        'table_name': table_name,
        'row_count': len(df),
        'column_count': len(df.columns),
        'null_counts': df.isnull().sum().to_dict(),
        'duplicate_count': df.duplicated().sum(),
        'memory_usage_mb': df.memory_usage(deep=True).sum() / (1024 * 1024)
    }

    logging.info(f"Data Quality Report for {table_name}:")
    logging.info(f"  - Rows: {metrics['row_count']}")
    logging.info(f"  - Columns: {metrics['column_count']}")
    logging.info(f"  - Duplicates: {metrics['duplicate_count']}")
    logging.info(f"  - Memory Usage: {metrics['memory_usage_mb']:.2f} MB")

    return metrics


def ingest_and_transform_data_task(**kwargs) -> Dict[str, str]:
    """
    Airflow task to ingest and transform all data sources.

    Returns:
        Dict[str, str]: Paths to processed data files
    """
    logging.info("Starting data ingestion and transformation task...")

    # Define data paths
    data_paths = {
        'inrow_previous': '/opt/airflow/data/previousDesign/inrow_cooler_sensor_door_opened.txt',
        'netbotz_previous': '/opt/airflow/data/previousDesign/netbotz_sensor_values_door_opened_temperature.txt',
        'inrow_retrofitted': '/opt/airflow/data/retrofittedDesign/inrow_cooler_sensor_door_closed.txt',
        'netbotz_retrofitted': '/opt/airflow/data/retrofittedDesign/netbotz_sensor_values_door_closed_temperature.txt',
        'layout_exp_previous': '/opt/airflow/experimental/previousDesign/layout.csv',
        'layout_exp_retrofitted': '/opt/airflow/experimental/retrofittedDesign/layout.csv',
        'layout_fict_previous': '/opt/airflow/fictiousScenarios/previousDesign/layout.csv',
        'layout_fict_retrofitted': '/opt/airflow/fictiousScenarios/retrofittedDesign/layout.csv',
        'probes_temperature': '/opt/airflow/postProcess/postProcessing/probes/0/T.csv'
    }

    processed_data = {}

    try:
        # Process sensor data for previous design
        logging.info("Processing previous design sensor data...")
        df_inrow_previous = parse_inrow_cooler_data(data_paths['inrow_previous'])
        df_netbotz_previous = parse_netbotz_data(data_paths['netbotz_previous'])
        df_sensor_previous = pd.merge(df_inrow_previous, df_netbotz_previous, on='timestamp', how='outer')

        # Data quality checks
        data_quality_checks(df_sensor_previous, 'sensor_data_previous')

        # Process sensor data for retrofitted design
        logging.info("Processing retrofitted design sensor data...")
        df_inrow_retrofitted = parse_inrow_cooler_data(data_paths['inrow_retrofitted'])
        df_netbotz_retrofitted = parse_netbotz_data(data_paths['netbotz_retrofitted'])
        df_sensor_retrofitted = pd.merge(df_inrow_retrofitted, df_netbotz_retrofitted, on='timestamp', how='outer')

        # Data quality checks
        data_quality_checks(df_sensor_retrofitted, 'sensor_data_retrofitted')

        # Process layout data
        logging.info("Processing layout configurations...")
        df_layout_exp_previous = pd.read_csv(data_paths['layout_exp_previous'])
        df_layout_exp_retrofitted = pd.read_csv(data_paths['layout_exp_retrofitted'])
        df_layout_fict_previous = pd.read_csv(data_paths['layout_fict_previous'])
        df_layout_fict_retrofitted = pd.read_csv(data_paths['layout_fict_retrofitted'])

        # Process probe temperature data
        logging.info("Processing CFD probe temperature data...")
        df_probes_T = pd.read_csv(data_paths['probes_temperature'], header=None)
        num_probes = len(df_probes_T.columns) - 1
        df_probes_T.columns = ['Time'] + [f'Probe_{i+1}' for i in range(num_probes)]

        # Data quality checks for layout and probe data
        for df_name, df in [
            ('layout_experimental_previous', df_layout_exp_previous),
            ('layout_experimental_retrofitted', df_layout_exp_retrofitted),
            ('layout_fictious_previous', df_layout_fict_previous),
            ('layout_fictious_retrofitted', df_layout_fict_retrofitted),
            ('probes_temperature', df_probes_T)
        ]:
            data_quality_checks(df, df_name)

        # Store data in XCom for next task
        ti = kwargs['ti']
        ti.xcom_push(key='df_sensor_previous', value=df_sensor_previous.to_json(orient='records'))
        ti.xcom_push(key='df_sensor_retrofitted', value=df_sensor_retrofitted.to_json(orient='records'))
        ti.xcom_push(key='df_layout_exp_previous', value=df_layout_exp_previous.to_json(orient='records'))
        ti.xcom_push(key='df_layout_exp_retrofitted', value=df_layout_exp_retrofitted.to_json(orient='records'))
        ti.xcom_push(key='df_layout_fict_previous', value=df_layout_fict_previous.to_json(orient='records'))
        ti.xcom_push(key='df_layout_fict_retrofitted', value=df_layout_fict_retrofitted.to_json(orient='records'))
        ti.xcom_push(key='df_probes_T', value=df_probes_T.to_json(orient='records'))

        logging.info("Data ingestion and transformation completed successfully.")
        return {"status": "success", "message": "All data processed successfully"}

    except Exception as e:
        logging.error(f"Error in data ingestion and transformation: {str(e)}")
        raise


def load_to_snowflake_task(**kwargs):
    """
    Airflow task to load transformed data into Snowflake.
    """
    logging.info("Starting Snowflake data loading task...")

    try:
        # Get Snowflake hook
        snowflake_hook = SnowflakeHook(snowflake_conn_id=SNOWFLAKE_CONN_ID)

        # Retrieve data from XCom
        ti = kwargs['ti']

        # Define table mappings
        table_mappings = {
            'SENSOR_DATA_PREVIOUS': 'df_sensor_previous',
            'SENSOR_DATA_RETROFITTED': 'df_sensor_retrofitted',
            'LAYOUT_EXPERIMENTAL_PREVIOUS': 'df_layout_exp_previous',
            'LAYOUT_EXPERIMENTAL_RETROFITTED': 'df_layout_exp_retrofitted',
            'LAYOUT_FICTIOUS_PREVIOUS': 'df_layout_fict_previous',
            'LAYOUT_FICTIOUS_RETROFITTED': 'df_layout_fict_retrofitted',
            'PROBES_TEMPERATURE': 'df_probes_T'
        }

        for table_name, xcom_key in table_mappings.items():
            logging.info(f"Loading data into {table_name}...")

            # Get data from XCom
            json_data = ti.xcom_pull(key=xcom_key, task_ids='ingest_and_transform_data_task')
            df = pd.read_json(json_data, orient='records')

            # Load data to Snowflake using the hook
            full_table_name = f"{SNOWFLAKE_DATABASE}.{SNOWFLAKE_SCHEMA}.{table_name}"

            # Convert DataFrame to records for Snowflake insertion
            records = df.to_dict('records')

            if records:
                # Use Snowflake hook to insert data
                snowflake_hook.insert_rows(
                    table=full_table_name,
                    rows=records,
                    target_fields=list(df.columns)
                )
                logging.info(f"Successfully loaded {len(records)} records into {table_name}")
            else:
                logging.warning(f"No data to load for {table_name}")

        logging.info("Snowflake data loading completed successfully.")

    except Exception as e:
        logging.error(f"Error in Snowflake data loading: {str(e)}")
        raise


def verify_snowflake_data_task(**kwargs):
    """
    Airflow task to verify data quality in Snowflake.
    """
    logging.info("Starting Snowflake data verification task...")

    try:
        snowflake_hook = SnowflakeHook(snowflake_conn_id=SNOWFLAKE_CONN_ID)

        # Tables to verify
        tables_to_verify = [
            "SENSOR_DATA_PREVIOUS",
            "LAYOUT_EXPERIMENTAL_PREVIOUS",
            "PROBES_TEMPERATURE"
        ]

        verification_results = {}

        for table_name in tables_to_verify:
            logging.info(f"--- Verification for table: {table_name} ---")

            # Get row count
            count_sql = f"SELECT COUNT(*) as row_count FROM {SNOWFLAKE_DATABASE}.{SNOWFLAKE_SCHEMA}.{table_name}"
            count_result = snowflake_hook.get_first(count_sql)
            row_count = count_result[0] if count_result else 0

            # Get sample data
            sample_sql = f"SELECT * FROM {SNOWFLAKE_DATABASE}.{SNOWFLAKE_SCHEMA}.{table_name} LIMIT 3"
            sample_data = snowflake_hook.get_records(sample_sql)

            verification_results[table_name] = {
                'row_count': row_count,
                'sample_rows': len(sample_data)
            }

            logging.info(f"  - Row count: {row_count}")
            logging.info(f"  - Sample data retrieved: {len(sample_data)} rows")

            # Log column info
            desc_sql = f"DESCRIBE TABLE {SNOWFLAKE_DATABASE}.{SNOWFLAKE_SCHEMA}.{table_name}"
            columns_info = snowflake_hook.get_records(desc_sql)
            logging.info(f"  - Columns: {len(columns_info)}")

        # Store verification results in XCom for monitoring
        ti = kwargs['ti']
        ti.xcom_push(key='verification_results', value=verification_results)

        logging.info("Data verification completed successfully.")
        return verification_results

    except Exception as e:
        logging.error(f"Error in data verification: {str(e)}")
        raise


def generate_pipeline_report_task(**kwargs):
    """
    Generate a comprehensive pipeline execution report.
    """
    logging.info("Generating pipeline execution report...")

    try:
        ti = kwargs['ti']
        verification_results = ti.xcom_pull(key='verification_results', task_ids='verify_snowflake_data_task')

        report = {
            'pipeline_execution_time': pendulum.now('UTC').isoformat(),
            'status': 'SUCCESS',
            'tables_processed': list(verification_results.keys()) if verification_results else [],
            'total_records_loaded': sum([r['row_count'] for r in verification_results.values()]) if verification_results else 0,
            'verification_summary': verification_results
        }

        logging.info("=== PIPELINE EXECUTION REPORT ===")
        logging.info(f"Execution Time: {report['pipeline_execution_time']}")
        logging.info(f"Status: {report['status']}")
        logging.info(f"Tables Processed: {len(report['tables_processed'])}")
        logging.info(f"Total Records: {report['total_records_loaded']}")
        logging.info("=" * 50)

        return report

    except Exception as e:
        logging.error(f"Error generating pipeline report: {str(e)}")
        raise


# DAG Definition
with DAG(
    dag_id="phyai_snowflake_pipeline",
    description="PhyAI Cloud Data Pipeline with Snowflake Integration",
    start_date=pendulum.datetime(2023, 1, 1, tz="UTC"),
    catchup=False,
    schedule_interval=None,  # Manual trigger
    max_active_runs=1,
    tags=["phyai", "snowflake", "cloud", "etl", "thermal-analysis"],
    doc_md=__doc__,
) as dag:

    # Task 1: Create Snowflake database and schema
    create_snowflake_objects = SnowflakeOperator(
        task_id="create_snowflake_objects",
        snowflake_conn_id=SNOWFLAKE_CONN_ID,
        sql=f"""
        -- Create database if not exists
        CREATE DATABASE IF NOT EXISTS {SNOWFLAKE_DATABASE};

        -- Create schema if not exists
        CREATE SCHEMA IF NOT EXISTS {SNOWFLAKE_DATABASE}.{SNOWFLAKE_SCHEMA};

        -- Use the warehouse
        USE WAREHOUSE {SNOWFLAKE_WAREHOUSE};
        USE DATABASE {SNOWFLAKE_DATABASE};
        USE SCHEMA {SNOWFLAKE_SCHEMA};
        """,
        autocommit=True,
    )

    # Task 2: Create Snowflake tables
    create_snowflake_tables = SnowflakeOperator(
        task_id="create_snowflake_tables",
        snowflake_conn_id=SNOWFLAKE_CONN_ID,
        sql=f"""
        USE WAREHOUSE {SNOWFLAKE_WAREHOUSE};
        USE DATABASE {SNOWFLAKE_DATABASE};
        USE SCHEMA {SNOWFLAKE_SCHEMA};

        -- Sensor data tables
        CREATE TABLE IF NOT EXISTS SENSOR_DATA_PREVIOUS (
            timestamp STRING,
            "Supply Air Temperature" FLOAT,
            "Return Air Temperature" FLOAT,
            "Chilled Water Flow Rate" FLOAT,
            "Chilled Water Valve" FLOAT,
            "Fan Speed" FLOAT,
            "Temperature (Cabin 3 - Back - 34U)" FLOAT,
            "Temperature (Cabin 3 - Back - 32U)" FLOAT,
            "Temperature (Cabin 3 - Back - 30U)" FLOAT,
            "Temperature (Cabin 3 - Back - 28U)" FLOAT,
            "Temperature (Cabin 3 - Back - 26U)" FLOAT,
            "Temperature (Cabin 3 - Back - 24U)" FLOAT,
            "Temperature (Cabin 3 - Back - 22U)" FLOAT,
            "Temperature (Cabin 3 - Back - 20U)" FLOAT,
            "Temperature (Cabin 3 - Front - 1U)" FLOAT,
            "Temperature (Cabin 3 - Back - 18U)" FLOAT,
            "Temperature (Cabin 3 - Back - 36U)" FLOAT,
            load_timestamp TIMESTAMP DEFAULT CURRENT_TIMESTAMP()
        );

        CREATE TABLE IF NOT EXISTS SENSOR_DATA_RETROFITTED (
            timestamp STRING,
            "Supply Air Temperature" FLOAT,
            "Return Air Temperature" FLOAT,
            "Chilled Water Flow Rate" FLOAT,
            "Chilled Water Valve" FLOAT,
            "Fan Speed" FLOAT,
            "Temperature (Cabin 3 - Back - 34U)" FLOAT,
            "Temperature (Cabin 3 - Back - 32U)" FLOAT,
            "Temperature (Cabin 3 - Back - 30U)" FLOAT,
            "Temperature (Cabin 3 - Back - 28U)" FLOAT,
            "Temperature (Cabin 3 - Back - 26U)" FLOAT,
            "Temperature (Cabin 3 - Back - 24U)" FLOAT,
            "Temperature (Cabin 3 - Back - 22U)" FLOAT,
            "Temperature (Cabin 3 - Back - 20U)" FLOAT,
            "Temperature (Cabin 3 - Front - 1U)" FLOAT,
            "Temperature (Cabin 3 - Back - 18U)" FLOAT,
            "Temperature (Cabin 3 - Back - 36U)" FLOAT,
            load_timestamp TIMESTAMP DEFAULT CURRENT_TIMESTAMP()
        );

        -- Layout tables
        CREATE TABLE IF NOT EXISTS LAYOUT_EXPERIMENTAL_PREVIOUS (
            Rack INTEGER,
            "First Row" INTEGER,
            Height INTEGER,
            Type STRING,
            Model STRING,
            pwrConsumption INTEGER,
            Q FLOAT,
            rpm INTEGER,
            condition STRING,
            load_timestamp TIMESTAMP DEFAULT CURRENT_TIMESTAMP()
        );

        CREATE TABLE IF NOT EXISTS LAYOUT_EXPERIMENTAL_RETROFITTED (
            Rack INTEGER,
            "First Row" INTEGER,
            Height INTEGER,
            Type STRING,
            Model STRING,
            pwrConsumption INTEGER,
            Q FLOAT,
            rpm INTEGER,
            condition STRING,
            load_timestamp TIMESTAMP DEFAULT CURRENT_TIMESTAMP()
        );

        CREATE TABLE IF NOT EXISTS LAYOUT_FICTIOUS_PREVIOUS (
            Rack INTEGER,
            "First Row" INTEGER,
            Height INTEGER,
            Type STRING,
            pwrConsumption INTEGER,
            Q FLOAT,
            load_timestamp TIMESTAMP DEFAULT CURRENT_TIMESTAMP()
        );

        CREATE TABLE IF NOT EXISTS LAYOUT_FICTIOUS_RETROFITTED (
            Rack INTEGER,
            "First Row" INTEGER,
            Height INTEGER,
            Type STRING,
            pwrConsumption INTEGER,
            Q FLOAT,
            load_timestamp TIMESTAMP DEFAULT CURRENT_TIMESTAMP()
        );

        -- Probe temperature table
        CREATE TABLE IF NOT EXISTS PROBES_TEMPERATURE (
            Time FLOAT,
            Probe_1 FLOAT, Probe_2 FLOAT, Probe_3 FLOAT, Probe_4 FLOAT,
            Probe_5 FLOAT, Probe_6 FLOAT, Probe_7 FLOAT, Probe_8 FLOAT,
            Probe_9 FLOAT, Probe_10 FLOAT, Probe_11 FLOAT, Probe_12 FLOAT,
            Probe_13 FLOAT, Probe_14 FLOAT, Probe_15 FLOAT, Probe_16 FLOAT,
            load_timestamp TIMESTAMP DEFAULT CURRENT_TIMESTAMP()
        );
        """,
        autocommit=True,
    )

    # Task 3: Data ingestion and transformation
    ingest_and_transform = PythonOperator(
        task_id="ingest_and_transform_data_task",
        python_callable=ingest_and_transform_data_task,
    )

    # Task 4: Load data to Snowflake
    load_to_snowflake = PythonOperator(
        task_id="load_to_snowflake_task",
        python_callable=load_to_snowflake_task,
    )

    # Task 5: Verify data in Snowflake
    verify_snowflake_data = PythonOperator(
        task_id="verify_snowflake_data_task",
        python_callable=verify_snowflake_data_task,
    )

    # Task 6: Generate pipeline report
    generate_report = PythonOperator(
        task_id="generate_pipeline_report_task",
        python_callable=generate_pipeline_report_task,
    )

    # Task dependencies
    (
        create_snowflake_objects
        >> create_snowflake_tables
        >> ingest_and_transform
        >> load_to_snowflake
        >> verify_snowflake_data
        >> generate_report
    )