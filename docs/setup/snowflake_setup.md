# Snowflake Setup Guide for PhyAI Pipeline

## Prerequisites

1. **Snowflake Account**: You need a Snowflake account with appropriate permissions
2. **Database and Warehouse**: Create a database and warehouse for the PhyAI project
3. **User Credentials**: User with CREATE TABLE, INSERT, SELECT permissions

## Snowflake Configuration

### 1. Create Snowflake Resources

```sql
-- Connect to Snowflake and run these commands

-- Create a warehouse for computation
CREATE WAREHOUSE IF NOT EXISTS COMPUTE_WH
WITH WAREHOUSE_SIZE = 'XSMALL'
AUTO_SUSPEND = 60
AUTO_RESUME = TRUE;

-- Create database for PhyAI project
CREATE DATABASE IF NOT EXISTS PHYAI_DWH;

-- Create schema for raw data
CREATE SCHEMA IF NOT EXISTS PHYAI_DWH.RAW_DATA;

-- Grant permissions (replace 'your_username' with actual username)
GRANT USAGE ON WAREHOUSE COMPUTE_WH TO ROLE ACCOUNTADMIN;
GRANT ALL PRIVILEGES ON DATABASE PHYAI_DWH TO ROLE ACCOUNTADMIN;
GRANT ALL PRIVILEGES ON SCHEMA PHYAI_DWH.RAW_DATA TO ROLE ACCOUNTADMIN;
```

### 2. Airflow Connection Setup

You need to configure the Snowflake connection in Airflow. You can do this via:

#### Option A: Airflow Web UI
1. Go to http://localhost:8080
2. Navigate to Admin → Connections
3. Create a new connection with:
   - **Connection Id**: `snowflake_default`
   - **Connection Type**: `Snowflake`
   - **Host**: `<your-account>.snowflakecomputing.com`
   - **Schema**: `RAW_DATA`
   - **Login**: `<your-username>`
   - **Password**: `<your-password>`
   - **Extra**:
     ```json
     {
       "account": "<your-account>",
       "warehouse": "COMPUTE_WH",
       "database": "PHYAI_DWH",
       "region": "<your-region>"
     }
     ```

#### Option B: Environment Variables
Add these to your docker-compose.yml environment section:

```yaml
environment:
  - AIRFLOW_CONN_SNOWFLAKE_DEFAULT=snowflake://<username>:<password>@<account>/<database>/<schema>?warehouse=<warehouse>&role=<role>
```

### 3. Airflow Variables

Set these variables in Airflow (Admin → Variables):

- `SNOWFLAKE_DATABASE`: `PHYAI_DWH`
- `SNOWFLAKE_SCHEMA`: `RAW_DATA`
- `SNOWFLAKE_WAREHOUSE`: `COMPUTE_WH`

### 4. Test Connection

You can test the connection using this Python script:

```python
from airflow.providers.snowflake.hooks.snowflake import SnowflakeHook

# Test connection
hook = SnowflakeHook(snowflake_conn_id='snowflake_default')
result = hook.get_first("SELECT CURRENT_USER(), CURRENT_DATABASE(), CURRENT_SCHEMA()")
print(f"Connected as: {result}")
```

## Pipeline Tables

The pipeline will create these tables in Snowflake:

### Sensor Data Tables
- `SENSOR_DATA_PREVIOUS` - Previous design sensor readings
- `SENSOR_DATA_RETROFITTED` - Retrofitted design sensor readings

### Layout Configuration Tables
- `LAYOUT_EXPERIMENTAL_PREVIOUS` - Previous design experimental layout
- `LAYOUT_EXPERIMENTAL_RETROFITTED` - Retrofitted design experimental layout
- `LAYOUT_FICTIOUS_PREVIOUS` - Previous design test scenarios
- `LAYOUT_FICTIOUS_RETROFITTED` - Retrofitted design test scenarios

### Simulation Data Tables
- `PROBES_TEMPERATURE` - CFD simulation probe temperature data

## Data Flow

```
Local Files → Airflow DAG → Data Transformation → Snowflake Tables → Analytics
```

1. **Ingestion**: Read sensor data, layouts, and CFD results from local files
2. **Transformation**: Parse, clean, and validate data
3. **Loading**: Insert data into Snowflake tables
4. **Verification**: Check data quality and completeness
5. **Monitoring**: Generate pipeline execution reports

## Security Notes

- Store sensitive credentials in Airflow Connections, not in code
- Use appropriate Snowflake roles with minimal required permissions
- Consider using Snowflake key-pair authentication for production
- Enable network policies in Snowflake to restrict access

## Troubleshooting

### Common Issues

1. **Connection Timeout**: Check network connectivity to Snowflake
2. **Authentication Failed**: Verify username/password in connection
3. **Permission Denied**: Ensure user has necessary privileges
4. **Table Creation Failed**: Check database and schema permissions

### Debugging Steps

1. Test Snowflake connection in Airflow UI
2. Check Airflow task logs for detailed error messages
3. Verify Snowflake account and region settings
4. Test SQL queries directly in Snowflake web interface

### Useful Queries

```sql
-- Check if tables exist
SHOW TABLES IN PHYAI_DWH.RAW_DATA;

-- Check table row counts
SELECT
  'SENSOR_DATA_PREVIOUS' as table_name,
  COUNT(*) as row_count
FROM PHYAI_DWH.RAW_DATA.SENSOR_DATA_PREVIOUS
UNION ALL
SELECT
  'PROBES_TEMPERATURE' as table_name,
  COUNT(*) as row_count
FROM PHYAI_DWH.RAW_DATA.PROBES_TEMPERATURE;

-- Sample data check
SELECT * FROM PHYAI_DWH.RAW_DATA.SENSOR_DATA_PREVIOUS LIMIT 5;
```