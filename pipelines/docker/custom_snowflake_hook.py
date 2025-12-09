"""
Custom Snowflake Hook to fix the account parameter parsing issue.
"""

from airflow.providers.snowflake.hooks.snowflake import SnowflakeHook
import snowflake.connector
import os


class CustomSnowflakeHook(SnowflakeHook):
    """Custom Snowflake Hook that fixes the account parameter parsing."""

    def get_conn(self):
        """Override get_conn to fix account parameter issue."""

        # Get connection from Airflow
        conn = self.get_connection(self.snowflake_conn_id)
        extra_dict = conn.extra_dejson

        # Build connection parameters with proper fallbacks
        conn_config = {
            "user": conn.login,
            "password": conn.password,
            "account": extra_dict.get("account") or conn.host or os.getenv("SNOWFLAKE_ACCOUNT"),
            "warehouse": extra_dict.get("warehouse") or os.getenv("SNOWFLAKE_WAREHOUSE"),
            "database": extra_dict.get("database") or os.getenv("SNOWFLAKE_DATABASE"),
            "schema": extra_dict.get("schema") or conn.schema or os.getenv("SNOWFLAKE_SCHEMA"),
            "role": extra_dict.get("role") or "ACCOUNTADMIN",
            "authenticator": extra_dict.get("authenticator", "snowflake"),
            "application": "AIRFLOW_PHYAI",
        }

        # Remove empty values
        conn_config = {k: v for k, v in conn_config.items() if v}

        # Create connection
        return snowflake.connector.connect(**conn_config)