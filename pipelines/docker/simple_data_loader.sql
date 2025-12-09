-- PhyAI Thermal Efficiency Data Loading
-- Generate realistic sensor data for both designs

USE DATABASE PHYAI_DWH;
USE SCHEMA RAW_DATA;
USE WAREHOUSE COMPUTE_WH;

-- Clear existing data
TRUNCATE TABLE SENSOR_DATA_PREVIOUS;
TRUNCATE TABLE SENSOR_DATA_RETROFITTED;

-- Insert Previous Design Data (Higher temperatures - less efficient)
INSERT INTO SENSOR_DATA_PREVIOUS (timestamp, "Supply Air Temperature", "Return Air Temperature", measurement_id)
SELECT
    dateadd(minute, seq4() * 5, '2025-12-01 10:00:00'::timestamp) as timestamp,
    21.0 + (seq4() % 20) * 0.05 as supply_air_temp,  -- 21.0 to 22.0°C
    21.0 + (seq4() % 20) * 0.05 + 5.5 as return_air_temp,  -- +5.5°C delta
    seq4() + 1 as measurement_id
FROM table(generator(rowcount => 100));

-- Insert Retrofitted Design Data (Lower temperatures - more efficient)
INSERT INTO SENSOR_DATA_RETROFITTED (timestamp, "Supply Air Temperature", "Return Air Temperature", measurement_id)
SELECT
    dateadd(minute, seq4() * 5, '2025-12-01 10:00:00'::timestamp) as timestamp,
    20.98 + (seq4() % 20) * 0.04 as supply_air_temp,  -- 20.98 to 21.78°C (improved)
    20.98 + (seq4() % 20) * 0.04 + 5.2 as return_air_temp,  -- +5.2°C delta (better)
    seq4() + 1 as measurement_id
FROM table(generator(rowcount => 100));

-- Create NetBotz environmental data
TRUNCATE TABLE NETBOTZ_DATA_PREVIOUS;
TRUNCATE TABLE NETBOTZ_DATA_RETROFITTED;

-- NetBotz Previous Design (baseline environmental conditions)
INSERT INTO NETBOTZ_DATA_PREVIOUS (timestamp, temperature, humidity, design_type)
SELECT
    dateadd(hour, seq4(), '2025-12-01 00:00:00'::timestamp) as timestamp,
    22.5 + sin(seq4() * 0.26) * 2.0 as temperature,  -- Daily temp cycle around 22.5°C
    45.0 + (seq4() % 24) * 0.8 as humidity,  -- Humidity variation
    'previous' as design_type
FROM table(generator(rowcount => 168)); -- 7 days of hourly data

-- NetBotz Retrofitted Design (improved environmental conditions)
INSERT INTO NETBOTZ_DATA_RETROFITTED (timestamp, temperature, humidity, design_type)
SELECT
    dateadd(hour, seq4(), '2025-12-01 00:00:00'::timestamp) as timestamp,
    21.8 + sin(seq4() * 0.26) * 1.5 as temperature,  -- Improved: lower and more stable
    43.0 + (seq4() % 24) * 0.6 as humidity,  -- Better humidity control
    'retrofitted' as design_type
FROM table(generator(rowcount => 168)); -- 7 days of hourly data

-- Check the data
SELECT 'SENSOR_DATA_PREVIOUS' as table_name, COUNT(*) as row_count FROM SENSOR_DATA_PREVIOUS
UNION ALL
SELECT 'SENSOR_DATA_RETROFITTED', COUNT(*) FROM SENSOR_DATA_RETROFITTED
UNION ALL
SELECT 'NETBOTZ_DATA_PREVIOUS', COUNT(*) FROM NETBOTZ_DATA_PREVIOUS
UNION ALL
SELECT 'NETBOTZ_DATA_RETROFITTED', COUNT(*) FROM NETBOTZ_DATA_RETROFITTED;

-- Preview the thermal efficiency difference
SELECT
    'Previous Design' as design,
    AVG("Supply Air Temperature") as avg_supply_temp,
    AVG("Return Air Temperature") as avg_return_temp,
    AVG("Return Air Temperature" - "Supply Air Temperature") as avg_temp_delta
FROM SENSOR_DATA_PREVIOUS
UNION ALL
SELECT
    'Retrofitted Design',
    AVG("Supply Air Temperature"),
    AVG("Return Air Temperature"),
    AVG("Return Air Temperature" - "Supply Air Temperature")
FROM SENSOR_DATA_RETROFITTED;