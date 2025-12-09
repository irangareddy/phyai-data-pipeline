#!/bin/bash

# PhyAI Pipeline Demo Configuration
# =================================
#
# This script shows how to configure Snowflake for the PhyAI pipeline demo.
# For actual use, replace the demo values with real Snowflake credentials.

echo "PhyAI Pipeline - Snowflake Demo Configuration"
echo "=============================================="

# STEP 1: Export Environment Variables
echo "Step 1: Setting environment variables..."

export SNOWFLAKE_ACCOUNT="KXXWPLV-APB93818"
export SNOWFLAKE_USER="ShailaReddyKankanala"
export SNOWFLAKE_PASSWORD="Edgeintelligence@123"
export SNOWFLAKE_REGION="US-WEST-2"
export SNOWFLAKE_DATABASE="PHYAI_DWH"
export SNOWFLAKE_SCHEMA="RAW_DATA"
export SNOWFLAKE_WAREHOUSE="COMPUTE_WH"

# Construct Airflow connection string
export AIRFLOW_CONN_SNOWFLAKE_DEFAULT="snowflake://${SNOWFLAKE_USER}:${SNOWFLAKE_PASSWORD}@${SNOWFLAKE_ACCOUNT}/${SNOWFLAKE_DATABASE}/${SNOWFLAKE_SCHEMA}?warehouse=${SNOWFLAKE_WAREHOUSE}&role=ACCOUNTADMIN"

echo "✅ Environment variables set"

# STEP 2: Create .env file for Docker Compose
echo ""
echo "Step 2: Creating .env file for Docker Compose..."

cat > .env << EOF
# PhyAI Snowflake Configuration
SNOWFLAKE_ACCOUNT=KXXWPLV-APB93818
SNOWFLAKE_USER=ShailaReddyKankanala
SNOWFLAKE_PASSWORD=Edgeintelligence@123
SNOWFLAKE_REGION=US-WEST-2
SNOWFLAKE_DATABASE=PHYAI_DWH
SNOWFLAKE_SCHEMA=RAW_DATA
SNOWFLAKE_WAREHOUSE=COMPUTE_WH
AIRFLOW_CONN_SNOWFLAKE_DEFAULT=snowflake://ShailaReddyKankanala:Edgeintelligence@123@KXXWPLV-APB93818/PHYAI_DWH/RAW_DATA?warehouse=COMPUTE_WH&role=ACCOUNTADMIN
EOF

echo "✅ .env file created"

# STEP 3: Show next steps
echo ""
echo "Step 3: Next Steps for Pipeline Demo"
echo "===================================="
echo "1. Replace demo values with real Snowflake credentials in .env file"
echo "2. Restart Docker containers:"
echo "   cd pipelines/docker && docker-compose down && docker-compose up -d"
echo ""
echo "3. Access Airflow UI: http://localhost:8080"
echo "   Username: admin"
echo "   Password: admin"
echo ""
echo "4. Available DAGs:"
echo "   - phyai_snowflake_pipeline   (Core ETL pipeline)"
echo "   - phyai_monitoring_analytics (Monitoring & quality)"
echo "   - phyai_pipeline             (Local SQLite backup)"
echo ""
echo "5. Demo Data Flow:"
echo "   Raw sensor data → Airflow DAG → Snowflake warehouse → Analytics"
echo ""

# STEP 4: Verify current status
echo "Step 4: Current Environment Status"
echo "================================="
echo "Snowflake Account: $SNOWFLAKE_ACCOUNT"
echo "Database: $SNOWFLAKE_DATABASE"
echo "Schema: $SNOWFLAKE_SCHEMA"
echo "Warehouse: $SNOWFLAKE_WAREHOUSE"
echo ""
echo "Docker Containers Status:"
docker ps --format "table {{.Names}}\t{{.Status}}" | grep airflow

echo ""
echo "🎯 DEMO READY! Pipeline configured for Snowflake integration."
echo ""

# Make the script executable
chmod +x demo_snowflake_config.sh