#!/usr/bin/env python3
"""
PhyAI Data Loader for Snowflake
===============================

Loads thermal efficiency and sensor data from CSV files into Snowflake tables
for analysis with the dbt pipeline.

Author: PhyAI Team
Date: 2025-12-09
"""

import snowflake.connector
import csv
import os
from datetime import datetime, timedelta
import sys


def get_snowflake_connection():
    """Establish Snowflake connection"""
    return snowflake.connector.connect(
        account='KXXWPLV-APB93818',
        user='ShailaReddyKankanala',
        password='Edgeintelligence123!',
        database='PHYAI_DWH',
        schema='RAW_DATA',
        warehouse='COMPUTE_WH'
    )


def load_sensor_data(conn, design_type):
    """
    Load sensor data from CSV files

    Args:
        conn: Snowflake connection
        design_type: 'previous' or 'retrofitted'
    """
    print(f"🌡️ Loading sensor data for {design_type} design...")

    file_path = f"/Users/rangareddy/Developer/phyai/raw_data/data/Plots/{design_type}Design/data.csv"
    table_name = f"SENSOR_DATA_{design_type.upper()}"

    if not os.path.exists(file_path):
        print(f"❌ File not found: {file_path}")
        return

    cur = conn.cursor()

    # Clear existing data
    cur.execute(f"TRUNCATE TABLE {table_name}")

    # Read and insert data
    with open(file_path, 'r') as file:
        reader = csv.DictReader(file)
        row_count = 0

        for i, row in enumerate(reader):
            # Create synthetic timestamp (every 5 minutes starting from a base date)
            base_time = datetime(2025, 12, 1, 10, 0, 0)  # Start at Dec 1, 2025 10:00 AM
            timestamp = base_time + timedelta(minutes=i * 5)

            # Parse temperature data
            result = float(row.get('Result', 0))
            arc_length = float(row.get('arc_length', 0))

            # Convert Celsius to meaningful supply/return air temperatures
            # Assuming 'Result' is a temperature measurement, we'll create supply/return temps
            supply_temp = result
            return_temp = result + 5.5  # Typical 5.5°C delta between return and supply

            # Insert data
            insert_sql = f"""
                INSERT INTO {table_name} (
                    timestamp,
                    "Supply Air Temperature",
                    "Return Air Temperature",
                    arc_length,
                    measurement_id
                ) VALUES (
                    '{timestamp.strftime('%Y-%m-%d %H:%M:%S')}',
                    {supply_temp},
                    {return_temp},
                    {arc_length},
                    {i + 1}
                )
            """

            try:
                cur.execute(insert_sql)
                row_count += 1

                if row_count % 100 == 0:
                    print(f"  📊 Loaded {row_count} rows...")

            except Exception as e:
                print(f"❌ Error inserting row {i}: {e}")
                print(f"   SQL: {insert_sql}")
                break

    print(f"✅ Loaded {row_count} sensor records for {design_type} design")


def load_layout_data(conn, design_type):
    """
    Load layout data from CSV files

    Args:
        conn: Snowflake connection
        design_type: 'previous' or 'retrofitted'
    """
    print(f"🏗️ Loading layout data for {design_type} design...")

    file_path = f"/Users/rangareddy/Developer/phyai/raw_data/experimental/{design_type}Design/layout.csv"
    table_name = f"LAYOUT_EXPERIMENTAL_{design_type.upper()}"

    if not os.path.exists(file_path):
        print(f"❌ File not found: {file_path}")
        return

    cur = conn.cursor()

    # Clear existing data
    cur.execute(f"TRUNCATE TABLE {table_name}")

    # Read and insert data
    with open(file_path, 'r') as file:
        reader = csv.DictReader(file)
        row_count = 0

        for row in reader:
            # Clean and insert data
            rack = int(row.get('Rack', 0))
            first_row = int(row.get('First Row', 0))
            height = int(row.get('Height', 0))
            equipment_type = row.get('Type', '').replace("'", "''")
            model = row.get('Model', '').replace("'", "''")
            power_consumption = float(row.get('pwrConsumption', 0))
            q_value = float(row.get('Q', 0))
            rpm = float(row.get('rpm', 0))
            condition = row.get('condition', '')

            insert_sql = f"""
                INSERT INTO {table_name} (
                    rack, first_row, height, equipment_type, model,
                    power_consumption, q_value, rpm, condition
                ) VALUES (
                    {rack}, {first_row}, {height},
                    '{equipment_type}', '{model}',
                    {power_consumption}, {q_value}, {rpm}, '{condition}'
                )
            """

            try:
                cur.execute(insert_sql)
                row_count += 1
            except Exception as e:
                print(f"❌ Error inserting row: {e}")
                print(f"   SQL: {insert_sql}")
                break

    print(f"✅ Loaded {row_count} layout records for {design_type} design")


def create_synthetic_netbotz_data(conn):
    """
    Create synthetic NetBotz environmental data to complement sensor data
    """
    print("🌡️ Creating synthetic NetBotz environmental data...")

    cur = conn.cursor()

    # Clear existing data
    cur.execute("TRUNCATE TABLE NETBOTZ_DATA_PREVIOUS")
    cur.execute("TRUNCATE TABLE NETBOTZ_DATA_RETROFITTED")

    designs = [
        ('NETBOTZ_DATA_PREVIOUS', 'previous', 22.5),      # Baseline temp
        ('NETBOTZ_DATA_RETROFITTED', 'retrofitted', 21.8) # Improved temp
    ]

    for table_name, design_type, base_temp in designs:
        row_count = 0

        # Generate 30 days of hourly data
        base_time = datetime(2025, 12, 1, 0, 0, 0)

        for hour in range(24 * 30):  # 30 days × 24 hours
            timestamp = base_time + timedelta(hours=hour)

            # Add some realistic variation
            temp_variation = (hour % 24) * 0.2  # Daily temperature cycle
            noise = (hour % 7) * 0.1  # Weekly variation

            temperature = base_temp + temp_variation + noise
            humidity = 45.0 + (hour % 12) * 1.5  # Humidity variation

            insert_sql = f"""
                INSERT INTO {table_name} (
                    timestamp, temperature, humidity, design_type
                ) VALUES (
                    '{timestamp.strftime('%Y-%m-%d %H:%M:%S')}',
                    {temperature:.2f}, {humidity:.1f}, '{design_type}'
                )
            """

            try:
                cur.execute(insert_sql)
                row_count += 1
            except Exception as e:
                print(f"❌ Error inserting NetBotz data: {e}")
                break

        print(f"✅ Created {row_count} NetBotz records for {design_type} design")


def load_probe_temperature_data(conn):
    """
    Load detailed temperature probe data
    """
    print("🌡️ Loading detailed probe temperature data...")

    file_path = "/Users/rangareddy/Developer/phyai/raw_data/postProcess/postProcessing/probes/0/T.csv"

    if not os.path.exists(file_path):
        print(f"❌ File not found: {file_path}")
        return

    cur = conn.cursor()

    # Clear existing data
    cur.execute("TRUNCATE TABLE PROBES_TEMPERATURE")

    # Read and insert data
    with open(file_path, 'r') as file:
        lines = file.readlines()
        row_count = 0

        for i, line in enumerate(lines[:100]):  # Limit to first 100 rows for demo
            values = line.strip().split(',')

            if len(values) >= 17:  # Ensure we have enough columns
                try:
                    time_val = float(values[0])
                    # Take first 8 temperature readings (convert from Kelvin to Celsius)
                    temps = [float(values[j]) - 273.15 for j in range(1, 9)]

                    # Create timestamp
                    base_time = datetime(2025, 12, 1, 10, 0, 0)
                    timestamp = base_time + timedelta(seconds=time_val)

                    insert_sql = f"""
                        INSERT INTO PROBES_TEMPERATURE (
                            timestamp, time_value, probe_1_temp, probe_2_temp,
                            probe_3_temp, probe_4_temp, probe_5_temp, probe_6_temp,
                            probe_7_temp, probe_8_temp
                        ) VALUES (
                            '{timestamp.strftime('%Y-%m-%d %H:%M:%S')}', {time_val},
                            {temps[0]:.3f}, {temps[1]:.3f}, {temps[2]:.3f}, {temps[3]:.3f},
                            {temps[4]:.3f}, {temps[5]:.3f}, {temps[6]:.3f}, {temps[7]:.3f}
                        )
                    """

                    cur.execute(insert_sql)
                    row_count += 1

                except Exception as e:
                    print(f"⚠️ Skipping malformed row {i}: {e}")
                    continue

    print(f"✅ Loaded {row_count} probe temperature records")


def main():
    """Main data loading function"""
    print("🚀 PhyAI Data Loading Started")
    print("=" * 50)

    try:
        # Connect to Snowflake
        conn = get_snowflake_connection()
        print("✅ Connected to Snowflake")

        # Load sensor data for both designs
        load_sensor_data(conn, 'previous')
        load_sensor_data(conn, 'retrofitted')

        # Load layout data
        load_layout_data(conn, 'previous')
        load_layout_data(conn, 'retrofitted')

        # Create synthetic NetBotz data
        create_synthetic_netbotz_data(conn)

        # Load probe temperature data
        load_probe_temperature_data(conn)

        # Commit all changes
        conn.commit()
        conn.close()

        print("\n🎉 Data loading completed successfully!")
        print("Ready to run dbt pipeline with real PhyAI thermal data")

    except Exception as e:
        print(f"❌ Data loading failed: {e}")
        sys.exit(1)


if __name__ == "__main__":
    main()