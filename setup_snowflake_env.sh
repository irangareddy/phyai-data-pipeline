#!/bin/bash

# PhyAI Snowflake Environment Configuration
# =========================================
#
# Instructions:
# 1. Replace the placeholder values below with your actual Snowflake credentials
# 2. Run: source setup_snowflake_env.sh
# 3. This will export all necessary environment variables for the pipeline

echo "Setting up PhyAI Snowflake Environment Variables..."

# Snowflake Account Information
# Replace these with your actual values
export SNOWFLAKE_ACCOUNT="your-account"           # e.g., "ab12345.us-west-2"
export SNOWFLAKE_USER="your-username"             # Your Snowflake username
export SNOWFLAKE_PASSWORD="your-password"         # Your Snowflake password
export SNOWFLAKE_REGION="your-region"             # e.g., "us-west-2"

# Database Configuration
export SNOWFLAKE_DATABASE="PHYAI_DWH"
export SNOWFLAKE_SCHEMA="RAW_DATA"
export SNOWFLAKE_WAREHOUSE="COMPUTE_WH"

# Airflow Connection String
export AIRFLOW_CONN_SNOWFLAKE_DEFAULT="snowflake://${SNOWFLAKE_USER}:${SNOWFLAKE_PASSWORD}@${SNOWFLAKE_ACCOUNT}/${SNOWFLAKE_DATABASE}/${SNOWFLAKE_SCHEMA}?warehouse=${SNOWFLAKE_WAREHOUSE}&role=ACCOUNTADMIN"

# Display current configuration
echo ""
echo "Environment Variables Set:"
echo "========================="
echo "SNOWFLAKE_ACCOUNT: $SNOWFLAKE_ACCOUNT"
echo "SNOWFLAKE_USER: $SNOWFLAKE_USER"
echo "SNOWFLAKE_PASSWORD: [HIDDEN]"
echo "SNOWFLAKE_REGION: $SNOWFLAKE_REGION"
echo "SNOWFLAKE_DATABASE: $SNOWFLAKE_DATABASE"
echo "SNOWFLAKE_SCHEMA: $SNOWFLAKE_SCHEMA"
echo "SNOWFLAKE_WAREHOUSE: $SNOWFLAKE_WAREHOUSE"
echo ""
echo "Connection string configured as AIRFLOW_CONN_SNOWFLAKE_DEFAULT"
echo ""
echo "Next Steps:"
echo "1. Update your Docker containers with new env vars: docker-compose down && docker-compose up -d"
echo "2. Or restart the pipeline manually in Airflow UI at http://localhost:8080"
echo ""