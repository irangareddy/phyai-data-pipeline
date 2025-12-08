
import sqlite3
import pandas as pd
import ast
import logging
from typing import Dict, List, Tuple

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

def create_database_and_tables(db_name: str):
    """Creates a SQLite database and the necessary tables."""
    conn = None
    try:
        conn = sqlite3.connect(db_name)
        c = conn.cursor()

        table_creation_queries = {
            "sensor_data_previous": '''
                CREATE TABLE IF NOT EXISTS sensor_data_previous (
                    timestamp TEXT PRIMARY KEY, "Supply Air Temperature" REAL, "Return Air Temperature" REAL,
                    "Chilled Water Flow Rate" REAL, "Chilled Water Valve" REAL, "Fan Speed" REAL,
                    "Temperature (Cabin 3 - Back - 34U)" REAL, "Temperature (Cabin 3 - Back - 32U)" REAL,
                    "Temperature (Cabin 3 - Back - 30U)" REAL, "Temperature (Cabin 3 - Back - 28U)" REAL,
                    "Temperature (Cabin 3 - Back - 26U)" REAL, "Temperature (Cabin 3 - Back - 24U)" REAL,
                    "Temperature (Cabin 3 - Back - 22U)" REAL, "Temperature (Cabin 3 - Back - 20U)" REAL,
                    "Temperature (Cabin 3 - Front - 1U)" REAL, "Temperature (Cabin 3 - Back - 18U)" REAL,
                    "Temperature (Cabin 3 - Back - 36U)" REAL
                )
            ''',
            "sensor_data_retrofitted": '''
                CREATE TABLE IF NOT EXISTS sensor_data_retrofitted (
                    timestamp TEXT PRIMARY KEY, "Supply Air Temperature" REAL, "Return Air Temperature" REAL,
                    "Chilled Water Flow Rate" REAL, "Chilled Water Valve" REAL, "Fan Speed" REAL,
                    "Temperature (Cabin 3 - Back - 34U)" REAL, "Temperature (Cabin 3 - Back - 32U)" REAL,
                    "Temperature (Cabin 3 - Back - 30U)" REAL, "Temperature (Cabin 3 - Back - 28U)" REAL,
                    "Temperature (Cabin 3 - Back - 26U)" REAL, "Temperature (Cabin 3 - Back - 24U)" REAL,
                    "Temperature (Cabin 3 - Back - 22U)" REAL, "Temperature (Cabin 3 - Back - 20U)" REAL,
                    "Temperature (Cabin 3 - Front - 1U)" REAL, "Temperature (Cabin 3 - Back - 18U)" REAL,
                    "Temperature (Cabin 3 - Back - 36U)" REAL
                )
            ''',
            "layout_experimental_previous": '''
                CREATE TABLE IF NOT EXISTS layout_experimental_previous (
                    Rack INTEGER, "First Row" INTEGER, Height INTEGER, Type TEXT, Model TEXT,
                    pwrConsumption INTEGER, Q REAL, rpm INTEGER, condition TEXT
                )
            ''',
            "layout_experimental_retrofitted": '''
                CREATE TABLE IF NOT EXISTS layout_experimental_retrofitted (
                    Rack INTEGER, "First Row" INTEGER, Height INTEGER, Type TEXT, Model TEXT,
                    pwrConsumption INTEGER, Q REAL, rpm INTEGER, condition TEXT
                )
            ''',
            "layout_fictious_previous": '''
                CREATE TABLE IF NOT EXISTS layout_fictious_previous (
                    Rack INTEGER, "First Row" INTEGER, Height INTEGER, Type TEXT,
                    pwrConsumption INTEGER, Q REAL
                )
            ''',
            "layout_fictious_retrofitted": '''
                CREATE TABLE IF NOT EXISTS layout_fictious_retrofitted (
                    Rack INTEGER, "First Row" INTEGER, Height INTEGER, Type TEXT,
                    pwrConsumption INTEGER, Q REAL
                )
            ''',
            "probes_temperature": '''
                CREATE TABLE IF NOT EXISTS probes_temperature (
                    Time REAL, Probe_1 REAL, Probe_2 REAL, Probe_3 REAL, Probe_4 REAL, Probe_5 REAL,
                    Probe_6 REAL, Probe_7 REAL, Probe_8 REAL, Probe_9 REAL, Probe_10 REAL,
                    Probe_11 REAL, Probe_12 REAL, Probe_13 REAL, Probe_14 REAL, Probe_15 REAL,
                    Probe_16 REAL
                )
            '''
        }

        for table_name, query in table_creation_queries.items():
            c.execute(query)

        conn.commit()
        logging.info(f"Database '{db_name}' and tables created successfully.")
    except sqlite3.Error as e:
        logging.error(f"Database error: {e}")
    finally:
        if conn:
            conn.close()

def ingest_and_transform_data() -> Dict[str, pd.DataFrame]:
    """Ingests and transforms data from local files into pandas DataFrames."""
    logging.info("Starting data ingestion and transformation...")
    dataframes = {}

    try:
        # Sensor data
        df_inrow_opened = parse_inrow_cooler_data('data/previousDesign/inrow_cooler_sensor_door_opened.txt')
        df_netbotz_opened = parse_netbotz_data('data/previousDesign/netbotz_sensor_values_door_opened_temperature.txt')
        dataframes['sensor_data_previous'] = pd.merge(df_inrow_opened, df_netbotz_opened, on='timestamp')

        df_inrow_closed = parse_inrow_cooler_data('data/retrofittedDesign/inrow_cooler_sensor_door_closed.txt')
        df_netbotz_closed = parse_netbotz_data('data/retrofittedDesign/netbotz_sensor_values_door_closed_temperature.txt')
        dataframes['sensor_data_retrofitted'] = pd.merge(df_inrow_closed, df_netbotz_closed, on='timestamp')

        # Layout data
        dataframes['layout_experimental_previous'] = pd.read_csv('experimental/previousDesign/layout.csv')
        dataframes['layout_experimental_retrofitted'] = pd.read_csv('experimental/retrofittedDesign/layout.csv')
        dataframes['layout_fictious_previous'] = pd.read_csv('fictiousScenarios/previousDesign/layout.csv')
        dataframes['layout_fictious_retrofitted'] = pd.read_csv('fictiousScenarios/retrofittedDesign/layout.csv')

        # Probes data
        df_probes_T = pd.read_csv('postProcess/postProcessing/probes/0/T.csv', header=None)
        num_probes = len(df_probes_T.columns) - 1
        df_probes_T.columns = ['Time'] + [f'Probe_{i+1}' for i in range(num_probes)]
        dataframes['probes_temperature'] = df_probes_T

        logging.info("Data ingestion and transformation completed successfully.")
    except Exception as e:
        logging.error(f"An error occurred during data ingestion/transformation: {e}")

    return dataframes

def load_data_to_warehouse(dataframes: Dict[str, pd.DataFrame], db_name: str):
    """Loads transformed data into the SQLite data warehouse."""
    logging.info("Loading data into the data warehouse...")
    conn = None
    try:
        conn = sqlite3.connect(db_name)
        for table_name, df in dataframes.items():
            df.to_sql(table_name, conn, if_exists='replace', index=False)
            logging.info(f"Loaded data into '{table_name}' table.")
    except sqlite3.Error as e:
        logging.error(f"Database error during loading: {e}")
    finally:
        if conn:
            conn.close()

def verify_data(db_name: str):
    """Verifies that the data has been loaded correctly into the warehouse."""
    logging.info("Verifying data in the warehouse...")
    conn = None
    try:
        conn = sqlite3.connect(db_name)
        c = conn.cursor()

        tables_to_verify = [
            "sensor_data_previous",
            "layout_experimental_previous",
            "probes_temperature"
        ]

        for table_name in tables_to_verify:
            print(f"\n--- Verification for table: {table_name} ---")
            for row in c.execute(f'SELECT * FROM {table_name} LIMIT 3'):
                print(row)

    except sqlite3.Error as e:
        logging.error(f"Database error during verification: {e}")
    finally:
        if conn:
            conn.close()

def main():
    """Main function to run the local data pipeline."""
    db_name = 'data_warehouse.db'

    # Step 1: Create database and tables
    create_database_and_tables(db_name)

    # Step 2: Ingest and transform data
    dataframes = ingest_and_transform_data()

    # Step 3: Load data to warehouse
    if dataframes:
        load_data_to_warehouse(dataframes, db_name)

        # Step 4: Verify data
        verify_data(db_name)
    else:
        logging.error("No dataframes to load. Halting pipeline.")

if __name__ == '__main__':
    main()
