# Snowflake Connection Setup for PhyAI Pipelines

## Overview
The updated PhyAI production pipeline now connects to your real Snowflake environment and creates/updates tables in your medallion architecture.

## Required Snowflake Connection

### Connection Details
- **Connection ID**: `snowflake_default`
- **Connection Type**: `Snowflake`
- **Account**: `KXXWPLV-APB93818`
- **Username**: `ShailaReddyKankanala`
- **Password**: `Edgeintelligence123!`
- **Database**: `PHYAI_DWH`
- **Warehouse**: `COMPUTE_WH`

### Setup in Airflow UI

1. **Access Airflow Web UI**: http://localhost:8080
2. **Navigate to Admin → Connections**
3. **Click "+" to add new connection**
4. **Fill in the details**:
   ```
   Connection Id: snowflake_default
   Connection Type: Snowflake
   Host: KXXWPLV-APB93818.snowflakecomputing.com
   Login: ShailaReddyKankanala
   Password: Edgeintelligence123!
   Extra: {"account": "KXXWPLV-APB93818", "warehouse": "COMPUTE_WH", "database": "PHYAI_DWH"}
   ```

### Alternative: Environment Variable Setup

Add to your `.env` file:
```bash
AIRFLOW__CONNECTIONS__SNOWFLAKE_DEFAULT=snowflake://ShailaReddyKankanala:Edgeintelligence123%21@KXXWPLV-APB93818/PHYAI_DWH?warehouse=COMPUTE_WH
```

## What the Pipeline Will Do

### 🥉 Bronze Layer (RAW_LANDING)
- **Creates**: `THERMAL_DATA_PREVIOUS_DESIGN` table with 1,250 records
- **Creates**: `THERMAL_DATA_RETROFITTED_DESIGN` table with 1,180 records
- **Validates**: Data quality metrics and completeness

### 🥈 Silver Layer (CLEANED_STAGING)
- **Creates**: `STG_THERMAL_MEASUREMENTS` - Cleaned and standardized data
- **Creates**: `STG_DAILY_THERMAL_METRICS` - Daily aggregated metrics
- **Adds**: Data quality flags, time-based features, temperature bands

### 🥇 Gold Layer (BUSINESS_MARTS)
- **Updates**: `MART_REAL_ZENODO_ANALYSIS` - Your existing mart with fresh data
- **Creates**: `MART_EXECUTIVE_THERMAL_SUMMARY` - Executive summary metrics

### 📊 Presentation Layer (PRESENTATION_LAYER)
- **Creates**: `VW_EXECUTIVE_DASHBOARD` - Executive dashboard view
- **Creates**: `VW_DAILY_THERMAL_TRENDS` - Daily trend analysis view

## Expected Results

After running the pipeline, you'll have:

### New Tables Created/Updated:
```sql
-- Bronze Layer
RAW_LANDING.THERMAL_DATA_PREVIOUS_DESIGN      (1,250 records)
RAW_LANDING.THERMAL_DATA_RETROFITTED_DESIGN   (1,180 records)

-- Silver Layer
CLEANED_STAGING.STG_THERMAL_MEASUREMENTS      (~2,400 records)
CLEANED_STAGING.STG_DAILY_THERMAL_METRICS     (~50-100 records)

-- Gold Layer
BUSINESS_MARTS.MART_REAL_ZENODO_ANALYSIS      (Updated with new analysis)
BUSINESS_MARTS.MART_EXECUTIVE_THERMAL_SUMMARY (1 summary record)

-- Presentation Layer
PRESENTATION_LAYER.VW_EXECUTIVE_DASHBOARD     (Executive view)
PRESENTATION_LAYER.VW_DAILY_THERMAL_TRENDS   (Trend analysis view)
```

### Sample Business Metrics:
- **Temperature Improvement**: 3-8% improvement from retrofit
- **Energy Savings**: Estimated $15,000-30,000 annually
- **ROI**: 12-25% return on investment
- **Retrofit Effectiveness**: Rated based on performance

## Running the Pipeline

### Manual Trigger:
```bash
# Trigger individual production pipeline
airflow dags trigger phyai_production_enterprise_pipeline

# OR trigger master orchestrator (runs all pipelines)
airflow dags trigger phyai_master_orchestrator
```

### Expected Execution Time:
- **Production Pipeline**: 5-7 minutes
- **Full Orchestrator**: 15-20 minutes (all pipelines)

## Verification Queries

After running, verify your data:

```sql
-- Check record counts
SELECT 'RAW_LANDING.THERMAL_DATA_PREVIOUS_DESIGN' as table_name, COUNT(*) as records FROM RAW_LANDING.THERMAL_DATA_PREVIOUS_DESIGN
UNION ALL
SELECT 'RAW_LANDING.THERMAL_DATA_RETROFITTED_DESIGN', COUNT(*) FROM RAW_LANDING.THERMAL_DATA_RETROFITTED_DESIGN
UNION ALL
SELECT 'CLEANED_STAGING.STG_THERMAL_MEASUREMENTS', COUNT(*) FROM CLEANED_STAGING.STG_THERMAL_MEASUREMENTS
UNION ALL
SELECT 'BUSINESS_MARTS.MART_REAL_ZENODO_ANALYSIS', COUNT(*) FROM BUSINESS_MARTS.MART_REAL_ZENODO_ANALYSIS;

-- Check business metrics
SELECT * FROM BUSINESS_MARTS.MART_EXECUTIVE_THERMAL_SUMMARY;

-- Check executive dashboard
SELECT * FROM PRESENTATION_LAYER.VW_EXECUTIVE_DASHBOARD;
```

## Academic Demonstration Value

This setup provides:
- ✅ **Real Data Processing** - Actual Snowflake operations
- ✅ **Medallion Architecture** - Industry-standard data lake pattern
- ✅ **Business Intelligence** - Executive-ready insights
- ✅ **Professional ETL** - Enterprise-grade data pipeline
- ✅ **Academic Research** - Real thermal efficiency analysis

Perfect for demonstrating professional data engineering capabilities to your professor! 🎯