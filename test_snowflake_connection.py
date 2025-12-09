#!/usr/bin/env python3
"""
Test script for Snowflake connection after lockout is resolved.
"""

import os
import snowflake.connector


def test_snowflake_connection():
    """Test Snowflake connection with environment variables."""

    print("=== Snowflake Connection Test ===")

    # Connection parameters
    params = {
        "account": "KXXWPLV-APB93818",
        "user": "ShailaReddyKankanala",
        "password": "Edgeintelligence123!",
        "warehouse": "COMPUTE_WH",
        "database": "PHYAI_DWH",
        "schema": "RAW_DATA",
        "role": "ACCOUNTADMIN"
    }

    try:
        print("Attempting connection...")
        conn = snowflake.connector.connect(**params)

        cursor = conn.cursor()
        cursor.execute("SELECT CURRENT_USER(), CURRENT_ACCOUNT(), CURRENT_VERSION()")
        result = cursor.fetchone()

        print("✅ CONNECTION SUCCESSFUL!")
        print(f"User: {result[0]}")
        print(f"Account: {result[1]}")
        print(f"Version: {result[2]}")

        # Test database operations
        print("\nTesting database operations...")
        cursor.execute("CREATE DATABASE IF NOT EXISTS PHYAI_DWH")
        cursor.execute("USE DATABASE PHYAI_DWH")
        cursor.execute("CREATE SCHEMA IF NOT EXISTS RAW_DATA")
        cursor.execute("USE SCHEMA RAW_DATA")

        # Create test table
        cursor.execute("""
            CREATE TABLE IF NOT EXISTS CONNECTION_TEST (
                id INTEGER AUTOINCREMENT,
                test_message VARCHAR(200),
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP()
            )
        """)

        cursor.execute("""
            INSERT INTO CONNECTION_TEST (test_message)
            VALUES ('Airflow Snowflake connection test successful!')
        """)

        cursor.execute("SELECT COUNT(*) FROM CONNECTION_TEST")
        count = cursor.fetchone()[0]
        print(f"✅ Test table operations successful - {count} records")

        cursor.close()
        conn.close()

        print("🎉 ALL TESTS PASSED!")
        return True

    except Exception as e:
        print(f"❌ Connection failed: {e}")

        if "locked" in str(e).lower():
            print("⏰ Account is locked. Wait 15-30 minutes and try again.")
        elif "incorrect username" in str(e).lower():
            print("🔐 Check credentials - username or password may be incorrect.")

        return False


if __name__ == "__main__":
    test_snowflake_connection()