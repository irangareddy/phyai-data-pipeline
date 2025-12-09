#!/usr/bin/env python3
"""
Enhanced PhyAI Zenodo Data Loader
================================

Loads comprehensive thermal efficiency and experimental data from the Zenodo research
dataset into Snowflake tables for enhanced analysis with the dbt pipeline.

Based on: Kuzay et al. (2022) - Numerical and experimental dataset for an air-cooled data center
Dataset: https://zenodo.org/records/7035829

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


def create_enhanced_tables(conn):
    """
    Create enhanced table schemas for comprehensive Zenodo dataset
    """
    print("🏗️ Creating enhanced table schemas for Zenodo data...")

    cur = conn.cursor()

    # Enhanced exhaust temperature data table
    cur.execute("""
        CREATE OR REPLACE TABLE EXHAUST_TEMPERATURE_DATA (
            design_type VARCHAR(20),
            temp_probe_1 FLOAT,
            temp_probe_2 FLOAT,
            temp_probe_3 FLOAT,
            temp_probe_4 FLOAT,
            temp_probe_5 FLOAT,
            arc_length FLOAT,
            measurement_sequence INTEGER,
            data_source VARCHAR(50),
            load_timestamp TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
        )
    """)

    # Experimental exhaust measurements by height
    cur.execute("""
        CREATE OR REPLACE TABLE EXPERIMENTAL_EXHAUST_MEASUREMENTS (
            height_u INTEGER,
            z_position_m FLOAT,
            may_31_avg_temp FLOAT,
            june_02_avg_temp FLOAT,
            june_03_avg_temp FLOAT,
            z_adjusted FLOAT,
            design_type VARCHAR(20),
            measurement_date DATE,
            load_timestamp TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
        )
    """)

    # Equipment layout with power consumption
    cur.execute("""
        CREATE OR REPLACE TABLE EQUIPMENT_LAYOUT_DETAILED (
            rack_number INTEGER,
            first_row INTEGER,
            height_u INTEGER,
            equipment_type VARCHAR(50),
            model VARCHAR(100),
            power_consumption_w FLOAT,
            q_value FLOAT,
            rpm FLOAT,
            condition_status VARCHAR(20),
            design_type VARCHAR(20),
            load_timestamp TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
        )
    """)

    # Thermal analysis results
    cur.execute("""
        CREATE OR REPLACE TABLE THERMAL_ANALYSIS_RESULTS (
            design_type VARCHAR(20),
            result_value FLOAT,
            arc_length FLOAT,
            measurement_sequence INTEGER,
            analysis_type VARCHAR(50),
            measurement_date DATE,
            load_timestamp TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
        )
    """)

    print("✅ Enhanced table schemas created successfully")


def load_exhaust_temperature_data(conn):
    """
    Load detailed exhaust temperature measurements
    """
    print("🌡️ Loading exhaust temperature data...")

    cur = conn.cursor()
    cur.execute("TRUNCATE TABLE EXHAUST_TEMPERATURE_DATA")

    # Load retrofitted design exhaust data
    exhaust_file = "/Users/rangareddy/Developer/phyai/raw_data/retrofittedDesign/Exhaust.csv"
    if os.path.exists(exhaust_file):
        with open(exhaust_file, 'r') as file:
            reader = csv.DictReader(file)
            count = 0

            for i, row in enumerate(reader):
                temp1 = float(row.get('Temp1', 0))
                temp2 = float(row.get('Temp2', 0))
                temp3 = float(row.get('Temp3', 0))
                temp4 = float(row.get('Temp4', 0))
                temp5 = float(row.get('Temp5', 0))
                arc_length = float(row.get('arc_length', 0))

                cur.execute("""
                    INSERT INTO EXHAUST_TEMPERATURE_DATA (
                        design_type, temp_probe_1, temp_probe_2, temp_probe_3,
                        temp_probe_4, temp_probe_5, arc_length, measurement_sequence,
                        data_source
                    ) VALUES (
                        'retrofitted', %s, %s, %s, %s, %s, %s, %s, 'zenodo_exhaust_csv'
                    )
                """, (temp1, temp2, temp3, temp4, temp5, arc_length, i+1))

                count += 1
                if count % 200 == 0:
                    print(f"  📊 Loaded {count} exhaust temperature records...")

            print(f"✅ Loaded {count} retrofitted exhaust temperature records")


def load_experimental_exhaust_data(conn):
    """
    Load experimental exhaust measurements by height
    """
    print("📏 Loading experimental exhaust measurements...")

    cur = conn.cursor()
    cur.execute("TRUNCATE TABLE EXPERIMENTAL_EXHAUST_MEASUREMENTS")

    exhaust_exp_file = "/Users/rangareddy/Developer/phyai/raw_data/experimental/retrofittedDesign/case/exhaust_temp.csv"
    if os.path.exists(exhaust_exp_file):
        with open(exhaust_exp_file, 'r') as file:
            reader = csv.DictReader(file)
            count = 0

            for row in reader:
                height_u = int(row.get('Height (U)', 0))
                z_pos = float(row.get('Z (m)', 0))
                may_31 = float(row.get('31 May Avg-Temp', 0))
                june_02 = float(row.get('02 June Avg-Temp', 0))
                june_03 = float(row.get('03 June Avg-Temp', 0))
                z_adj = float(row.get('Zz', 0))

                # Insert measurements for each day
                dates = [
                    ('2025-05-31', may_31),
                    ('2025-06-02', june_02),
                    ('2025-06-03', june_03)
                ]

                for date_str, temp_val in dates:
                    cur.execute("""
                        INSERT INTO EXPERIMENTAL_EXHAUST_MEASUREMENTS (
                            height_u, z_position_m, may_31_avg_temp, june_02_avg_temp,
                            june_03_avg_temp, z_adjusted, design_type, measurement_date
                        ) VALUES (
                            %s, %s, %s, %s, %s, %s, 'retrofitted', %s
                        )
                    """, (height_u, z_pos, may_31, june_02, june_03, z_adj, date_str))

                    count += 1

            print(f"✅ Loaded {count} experimental exhaust measurement records")


def load_equipment_layout_data(conn):
    """
    Load detailed equipment layout with power consumption
    """
    print("🏗️ Loading equipment layout data...")

    cur = conn.cursor()
    cur.execute("TRUNCATE TABLE EQUIPMENT_LAYOUT_DETAILED")

    layouts = [
        ('/Users/rangareddy/Developer/phyai/raw_data/experimental/previousDesign/layout.csv', 'previous'),
        ('/Users/rangareddy/Developer/phyai/raw_data/experimental/retrofittedDesign/layout.csv', 'retrofitted')
    ]

    total_count = 0

    for file_path, design_type in layouts:
        if os.path.exists(file_path):
            with open(file_path, 'r') as file:
                reader = csv.DictReader(file)
                count = 0

                for row in reader:
                    rack = int(row.get('Rack', 0))
                    first_row = int(row.get('First Row', 0))
                    height = int(row.get('Height', 0))
                    equip_type = row.get('Type', '').replace("'", "''")
                    model = row.get('Model', '').replace("'", "''")
                    power_consumption = float(row.get('pwrConsumption', 0))
                    q_value = float(row.get('Q', 0))
                    rpm = float(row.get('rpm', 0))
                    condition = row.get('condition', '')

                    cur.execute("""
                        INSERT INTO EQUIPMENT_LAYOUT_DETAILED (
                            rack_number, first_row, height_u, equipment_type, model,
                            power_consumption_w, q_value, rpm, condition_status, design_type
                        ) VALUES (
                            %s, %s, %s, %s, %s, %s, %s, %s, %s, %s
                        )
                    """, (rack, first_row, height, equip_type, model,
                         power_consumption, q_value, rpm, condition, design_type))

                    count += 1

                print(f"✅ Loaded {count} {design_type} equipment layout records")
                total_count += count

    print(f"📊 Total equipment layout records: {total_count}")


def load_thermal_analysis_data(conn):
    """
    Load thermal analysis results from data files
    """
    print("📊 Loading thermal analysis data...")

    cur = conn.cursor()
    cur.execute("TRUNCATE TABLE THERMAL_ANALYSIS_RESULTS")

    analysis_files = [
        ('/Users/rangareddy/Developer/phyai/raw_data/data/Plots/previousDesign/data.csv', 'previous', 'thermal_measurement'),
        ('/Users/rangareddy/Developer/phyai/raw_data/data/Plots/retrofittedDesign/data.csv', 'retrofitted', 'thermal_measurement'),
        ('/Users/rangareddy/Developer/phyai/raw_data/experimental/retrofittedDesign/case/data.csv', 'retrofitted', 'experimental_case')
    ]

    total_count = 0

    for file_path, design_type, analysis_type in analysis_files:
        if os.path.exists(file_path):
            with open(file_path, 'r') as file:
                reader = csv.DictReader(file)
                count = 0
                base_date = datetime(2025, 12, 1)

                for i, row in enumerate(reader):
                    result_value = float(row.get('Result', 0))
                    arc_length = float(row.get('arc_length', 0))
                    measurement_date = base_date + timedelta(days=i // 100)  # Group by day

                    cur.execute("""
                        INSERT INTO THERMAL_ANALYSIS_RESULTS (
                            design_type, result_value, arc_length, measurement_sequence,
                            analysis_type, measurement_date
                        ) VALUES (
                            %s, %s, %s, %s, %s, %s
                        )
                    """, (design_type, result_value, arc_length, i+1, analysis_type, measurement_date))

                    count += 1
                    if count % 200 == 0:
                        print(f"  📈 Loaded {count} {design_type} {analysis_type} records...")

                print(f"✅ Loaded {count} {design_type} {analysis_type} records")
                total_count += count

    print(f"📊 Total thermal analysis records: {total_count}")


def validate_enhanced_data(conn):
    """
    Validate the loaded enhanced dataset
    """
    print("\n🔍 Validating Enhanced Dataset...")
    print("=" * 50)

    cur = conn.cursor()

    tables = [
        'EXHAUST_TEMPERATURE_DATA',
        'EXPERIMENTAL_EXHAUST_MEASUREMENTS',
        'EQUIPMENT_LAYOUT_DETAILED',
        'THERMAL_ANALYSIS_RESULTS'
    ]

    for table in tables:
        cur.execute(f'SELECT COUNT(*) FROM {table}')
        count = cur.fetchone()[0]
        print(f"📊 {table}: {count:,} records")

    # Show thermal efficiency comparison
    print(f"\n🌡️ Enhanced Thermal Analysis Preview:")
    cur.execute("""
        SELECT
            design_type,
            AVG(result_value) as avg_temp,
            COUNT(*) as measurements,
            MIN(result_value) as min_temp,
            MAX(result_value) as max_temp
        FROM THERMAL_ANALYSIS_RESULTS
        WHERE analysis_type = 'thermal_measurement'
        GROUP BY design_type
        ORDER BY design_type
    """)

    results = cur.fetchall()
    for design, avg_temp, count, min_temp, max_temp in results:
        print(f"  🏗️ {design.title()}: Avg={avg_temp:.3f}°C, Range={min_temp:.3f}-{max_temp:.3f}°C ({count:,} points)")

    # Show equipment power analysis
    print(f"\n⚡ Equipment Power Analysis:")
    cur.execute("""
        SELECT
            design_type,
            equipment_type,
            AVG(power_consumption_w) as avg_power,
            COUNT(*) as equipment_count
        FROM EQUIPMENT_LAYOUT_DETAILED
        WHERE power_consumption_w > 0
        GROUP BY design_type, equipment_type
        ORDER BY design_type, avg_power DESC
        LIMIT 6
    """)

    power_results = cur.fetchall()
    for design, equip_type, avg_power, count in power_results:
        print(f"  🔌 {design.title()} - {equip_type}: {avg_power:.1f}W avg ({count} units)")


def main():
    """Main enhanced data loading function"""
    print("🚀 Enhanced PhyAI Zenodo Data Loading Started")
    print("=" * 55)
    print("📄 Dataset: Numerical and experimental dataset for an air-cooled data center")
    print("👥 Authors: Kuzay et al. (2022)")

    try:
        # Connect to Snowflake
        conn = get_snowflake_connection()
        print("✅ Connected to Snowflake")

        # Create enhanced table schemas
        create_enhanced_tables(conn)

        # Load all enhanced datasets
        load_exhaust_temperature_data(conn)
        load_experimental_exhaust_data(conn)
        load_equipment_layout_data(conn)
        load_thermal_analysis_data(conn)

        # Validate the loaded data
        validate_enhanced_data(conn)

        # Commit all changes
        conn.commit()
        conn.close()

        print("\n🎉 Enhanced Zenodo data loading completed successfully!")
        print("🔬 Ready for comprehensive thermal efficiency analysis with dbt!")
        print("📊 Dataset now includes: exhaust temperatures, experimental measurements,")
        print("   equipment layouts, and detailed thermal analysis results")

    except Exception as e:
        print(f"❌ Enhanced data loading failed: {e}")
        sys.exit(1)


if __name__ == "__main__":
    main()