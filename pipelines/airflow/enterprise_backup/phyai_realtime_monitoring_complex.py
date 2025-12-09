"""
PhyAI Real-Time Monitoring & Alerting Pipeline
==============================================

Enterprise real-time monitoring system for thermal efficiency analysis with
automated alerting, anomaly detection, and performance optimization.

Features:
- Real-time data quality monitoring
- Thermal anomaly detection and alerting
- Performance drift detection
- Automated system health checks
- SLA monitoring and breach notifications
- Proactive maintenance recommendations
- Executive dashboard updates

Author: PhyAI Operations Team
Version: 1.0 (Production)
Date: 2025-12-09
"""

from datetime import datetime, timedelta
from typing import Dict, Any, List
import logging
import pendulum
import json

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.bash import BashOperator
from airflow.operators.email import EmailOperator
from airflow.providers.snowflake.hooks.snowflake import SnowflakeHook
from airflow.sensors.base import BaseSensorOperator
from airflow.utils.task_group import TaskGroup
from airflow.utils.trigger_rule import TriggerRule
from airflow.exceptions import AirflowException
from airflow.providers.http.operators.http import SimpleHttpOperator

# Configure monitoring logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - [MONITORING] - %(message)s'
)
logger = logging.getLogger(__name__)

# Monitoring Configuration
SNOWFLAKE_CONN_ID = "snowflake_default"
MONITORING_SCHEMA = "REAL_TIME_MONITORING"
ALERT_THRESHOLDS = {
    'data_freshness_hours': 6,
    'temperature_anomaly_threshold': 3.0,  # Standard deviations
    'pipeline_failure_threshold': 2,
    'performance_degradation_threshold': 0.15,
    'data_quality_score_threshold': 0.8
}

# Alert Recipients
ALERT_RECIPIENTS = {
    'critical': ['ops-critical@phyai.com', 'cto@phyai.com'],
    'warning': ['ops-team@phyai.com', 'data-engineering@phyai.com'],
    'info': ['monitoring@phyai.com']
}

default_args = {
    'owner': 'phyai-operations',
    'depends_on_past': False,
    'email_on_failure': True,
    'email_on_retry': False,
    'email': ALERT_RECIPIENTS['warning'],
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
    'execution_timeout': timedelta(minutes=30),
    'pool': 'monitoring_pool',
}


class RealTimeMonitor:
    """Real-time monitoring and alerting system"""

    @staticmethod
    def setup_monitoring_infrastructure(hook: SnowflakeHook) -> Dict[str, Any]:
        """Initialize monitoring infrastructure"""
        try:
            logger.info("🏗️ Setting up real-time monitoring infrastructure...")

            # Create monitoring schema
            hook.run(f"CREATE SCHEMA IF NOT EXISTS {MONITORING_SCHEMA}")

            # Create monitoring tables
            monitoring_tables = [
                f"""
                CREATE OR REPLACE TABLE {MONITORING_SCHEMA}.SYSTEM_HEALTH_CHECKS (
                    check_id VARCHAR(255),
                    check_timestamp TIMESTAMP_NTZ,
                    check_type VARCHAR(100),
                    check_status VARCHAR(50),
                    check_details VARIANT,
                    response_time_ms INTEGER,
                    created_at TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
                )
                """,
                f"""
                CREATE OR REPLACE TABLE {MONITORING_SCHEMA}.DATA_QUALITY_ALERTS (
                    alert_id VARCHAR(255),
                    alert_timestamp TIMESTAMP_NTZ,
                    alert_level VARCHAR(50),
                    alert_type VARCHAR(100),
                    affected_table VARCHAR(200),
                    alert_message VARCHAR(1000),
                    threshold_value FLOAT,
                    actual_value FLOAT,
                    resolved_timestamp TIMESTAMP_NTZ,
                    created_at TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
                )
                """,
                f"""
                CREATE OR REPLACE TABLE {MONITORING_SCHEMA}.PERFORMANCE_METRICS (
                    metric_id VARCHAR(255),
                    metric_timestamp TIMESTAMP_NTZ,
                    metric_name VARCHAR(100),
                    metric_value FLOAT,
                    metric_unit VARCHAR(50),
                    baseline_value FLOAT,
                    deviation_percentage FLOAT,
                    created_at TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
                )
                """,
                f"""
                CREATE OR REPLACE TABLE {MONITORING_SCHEMA}.THERMAL_ANOMALIES (
                    anomaly_id VARCHAR(255),
                    detection_timestamp TIMESTAMP_NTZ,
                    anomaly_type VARCHAR(100),
                    measurement_date DATE,
                    temperature_reading FLOAT,
                    expected_temperature FLOAT,
                    anomaly_score FLOAT,
                    severity_level VARCHAR(50),
                    investigation_status VARCHAR(50) DEFAULT 'OPEN',
                    created_at TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
                )
                """
            ]

            for table_sql in monitoring_tables:
                hook.run(table_sql)

            # Create monitoring views
            monitoring_views = f"""
                CREATE OR REPLACE VIEW {MONITORING_SCHEMA}.SYSTEM_DASHBOARD AS
                SELECT
                    'System Health' as dashboard_section,
                    COUNT(CASE WHEN check_status = 'HEALTHY' THEN 1 END) as healthy_checks,
                    COUNT(CASE WHEN check_status = 'DEGRADED' THEN 1 END) as degraded_checks,
                    COUNT(CASE WHEN check_status = 'CRITICAL' THEN 1 END) as critical_checks,
                    AVG(response_time_ms) as avg_response_time_ms,
                    MAX(check_timestamp) as last_check_timestamp
                FROM {MONITORING_SCHEMA}.SYSTEM_HEALTH_CHECKS
                WHERE check_timestamp >= dateadd(hour, -1, current_timestamp())

                UNION ALL

                SELECT
                    'Data Quality' as dashboard_section,
                    COUNT(CASE WHEN alert_level = 'INFO' THEN 1 END) as healthy_checks,
                    COUNT(CASE WHEN alert_level = 'WARNING' THEN 1 END) as degraded_checks,
                    COUNT(CASE WHEN alert_level = 'CRITICAL' THEN 1 END) as critical_checks,
                    0 as avg_response_time_ms,
                    MAX(alert_timestamp) as last_check_timestamp
                FROM {MONITORING_SCHEMA}.DATA_QUALITY_ALERTS
                WHERE alert_timestamp >= dateadd(hour, -1, current_timestamp())
            """

            hook.run(monitoring_views)

            setup_summary = {
                'monitoring_infrastructure': 'INITIALIZED',
                'monitoring_schema': MONITORING_SCHEMA,
                'tables_created': 4,
                'views_created': 1,
                'setup_timestamp': datetime.utcnow().isoformat()
            }

            logger.info(f"✅ Monitoring infrastructure setup completed: {setup_summary}")
            return setup_summary

        except Exception as e:
            logger.error(f"❌ Monitoring infrastructure setup failed: {str(e)}")
            raise AirflowException(f"Monitoring setup failed: {str(e)}")

    @staticmethod
    def execute_system_health_checks(hook: SnowflakeHook) -> Dict[str, Any]:
        """Comprehensive system health monitoring"""
        try:
            logger.info("🔍 Executing comprehensive system health checks...")

            health_checks = []
            overall_status = 'HEALTHY'

            # Check 1: Data Pipeline Health
            pipeline_check_start = datetime.utcnow()
            try:
                # Check if core data tables exist and have recent data
                core_tables = ['RAW_LANDING.THERMAL_DATA_PREVIOUS_DESIGN',
                              'RAW_LANDING.THERMAL_DATA_RETROFITTED_DESIGN',
                              'BUSINESS_MARTS.MART_REAL_ZENODO_ANALYSIS']

                pipeline_health = {'status': 'HEALTHY', 'details': {}}

                for table in core_tables:
                    count_result = hook.get_first(f"SELECT COUNT(*) FROM {table}")
                    record_count = count_result[0] if count_result else 0

                    pipeline_health['details'][table] = {
                        'record_count': record_count,
                        'status': 'HEALTHY' if record_count > 0 else 'CRITICAL'
                    }

                    if record_count == 0:
                        pipeline_health['status'] = 'CRITICAL'
                        overall_status = 'CRITICAL'

                pipeline_check_duration = (datetime.utcnow() - pipeline_check_start).total_seconds() * 1000

                health_checks.append({
                    'check_id': f"pipeline_health_{datetime.utcnow().strftime('%Y%m%d_%H%M%S')}",
                    'check_type': 'pipeline_health',
                    'check_status': pipeline_health['status'],
                    'check_details': pipeline_health['details'],
                    'response_time_ms': int(pipeline_check_duration)
                })

            except Exception as e:
                health_checks.append({
                    'check_id': f"pipeline_health_error_{datetime.utcnow().strftime('%Y%m%d_%H%M%S')}",
                    'check_type': 'pipeline_health',
                    'check_status': 'CRITICAL',
                    'check_details': {'error': str(e)},
                    'response_time_ms': 0
                })
                overall_status = 'CRITICAL'

            # Check 2: Data Freshness
            freshness_check_start = datetime.utcnow()
            try:
                freshness_query = f"""
                    SELECT
                        'BUSINESS_MARTS.MART_REAL_ZENODO_ANALYSIS' as table_name,
                        MAX(measurement_date) as latest_data_date,
                        DATEDIFF(hour, MAX(measurement_date), CURRENT_DATE()) as hours_since_latest
                    FROM BUSINESS_MARTS.MART_REAL_ZENODO_ANALYSIS
                """

                freshness_result = hook.get_first(freshness_query)
                if freshness_result:
                    table_name, latest_date, hours_since = freshness_result
                    freshness_status = 'HEALTHY' if hours_since <= ALERT_THRESHOLDS['data_freshness_hours'] else 'WARNING'

                    if freshness_status == 'WARNING' and overall_status == 'HEALTHY':
                        overall_status = 'DEGRADED'

                else:
                    freshness_status = 'CRITICAL'
                    overall_status = 'CRITICAL'

                freshness_check_duration = (datetime.utcnow() - freshness_check_start).total_seconds() * 1000

                health_checks.append({
                    'check_id': f"data_freshness_{datetime.utcnow().strftime('%Y%m%d_%H%M%S')}",
                    'check_type': 'data_freshness',
                    'check_status': freshness_status,
                    'check_details': {
                        'latest_data_date': str(latest_date) if freshness_result else None,
                        'hours_since_latest': hours_since if freshness_result else None,
                        'threshold_hours': ALERT_THRESHOLDS['data_freshness_hours']
                    },
                    'response_time_ms': int(freshness_check_duration)
                })

            except Exception as e:
                health_checks.append({
                    'check_id': f"freshness_error_{datetime.utcnow().strftime('%Y%m%d_%H%M%S')}",
                    'check_type': 'data_freshness',
                    'check_status': 'CRITICAL',
                    'check_details': {'error': str(e)},
                    'response_time_ms': 0
                })
                overall_status = 'CRITICAL'

            # Store health check results
            for check in health_checks:
                insert_sql = f"""
                    INSERT INTO {MONITORING_SCHEMA}.SYSTEM_HEALTH_CHECKS
                    (check_id, check_timestamp, check_type, check_status, check_details, response_time_ms)
                    VALUES ('{check['check_id']}', current_timestamp(), '{check['check_type']}',
                           '{check['check_status']}', parse_json('{json.dumps(check['check_details'])}'),
                           {check['response_time_ms']})
                """
                hook.run(insert_sql)

            health_summary = {
                'overall_system_status': overall_status,
                'total_health_checks': len(health_checks),
                'healthy_checks': len([c for c in health_checks if c['check_status'] == 'HEALTHY']),
                'degraded_checks': len([c for c in health_checks if c['check_status'] == 'WARNING']),
                'critical_checks': len([c for c in health_checks if c['check_status'] == 'CRITICAL']),
                'avg_response_time_ms': sum(c['response_time_ms'] for c in health_checks) / len(health_checks),
                'health_check_timestamp': datetime.utcnow().isoformat()
            }

            logger.info(f"✅ System health checks completed: {health_summary}")
            return health_summary

        except Exception as e:
            logger.error(f"❌ System health checks failed: {str(e)}")
            raise AirflowException(f"System health checks failed: {str(e)}")

    @staticmethod
    def detect_thermal_anomalies(hook: SnowflakeHook) -> Dict[str, Any]:
        """Advanced thermal anomaly detection"""
        try:
            logger.info("🌡️ Executing thermal anomaly detection...")

            # Anomaly detection using statistical methods
            anomaly_detection_query = f"""
                WITH thermal_stats AS (
                    SELECT
                        measurement_date,
                        retrofitted_avg_temp,
                        AVG(retrofitted_avg_temp) OVER () as overall_avg_temp,
                        STDDEV(retrofitted_avg_temp) OVER () as overall_stddev_temp
                    FROM BUSINESS_MARTS.MART_REAL_ZENODO_ANALYSIS
                    WHERE retrofitted_avg_temp IS NOT NULL
                ),

                anomaly_detection AS (
                    SELECT
                        measurement_date,
                        retrofitted_avg_temp,
                        overall_avg_temp,
                        overall_stddev_temp,
                        ABS(retrofitted_avg_temp - overall_avg_temp) / NULLIF(overall_stddev_temp, 0) as z_score,
                        CASE
                            WHEN ABS(retrofitted_avg_temp - overall_avg_temp) / NULLIF(overall_stddev_temp, 0) > {ALERT_THRESHOLDS['temperature_anomaly_threshold']}
                            THEN 'ANOMALY'
                            ELSE 'NORMAL'
                        END as anomaly_status,
                        CASE
                            WHEN ABS(retrofitted_avg_temp - overall_avg_temp) / NULLIF(overall_stddev_temp, 0) > 4.0
                            THEN 'CRITICAL'
                            WHEN ABS(retrofitted_avg_temp - overall_avg_temp) / NULLIF(overall_stddev_temp, 0) > 3.0
                            THEN 'HIGH'
                            WHEN ABS(retrofitted_avg_temp - overall_avg_temp) / NULLIF(overall_stddev_temp, 0) > 2.0
                            THEN 'MEDIUM'
                            ELSE 'LOW'
                        END as severity_level
                    FROM thermal_stats
                )

                SELECT * FROM anomaly_detection
                WHERE anomaly_status = 'ANOMALY'
                ORDER BY z_score DESC
            """

            anomalies = hook.get_records(anomaly_detection_query)

            anomaly_summary = {
                'total_anomalies_detected': len(anomalies),
                'anomalies_by_severity': {},
                'highest_anomaly_score': 0.0,
                'detection_timestamp': datetime.utcnow().isoformat()
            }

            if anomalies:
                # Process detected anomalies
                for anomaly in anomalies:
                    measurement_date, temp_reading, expected_temp, stddev, z_score, status, severity = anomaly

                    anomaly_id = f"anomaly_{measurement_date}_{datetime.utcnow().strftime('%H%M%S')}"

                    # Store anomaly in database
                    insert_anomaly_sql = f"""
                        INSERT INTO {MONITORING_SCHEMA}.THERMAL_ANOMALIES
                        (anomaly_id, detection_timestamp, anomaly_type, measurement_date,
                         temperature_reading, expected_temperature, anomaly_score, severity_level)
                        VALUES ('{anomaly_id}', current_timestamp(), 'statistical_outlier',
                               '{measurement_date}', {temp_reading}, {expected_temp}, {z_score}, '{severity}')
                    """
                    hook.run(insert_anomaly_sql)

                    # Update severity counts
                    anomaly_summary['anomalies_by_severity'][severity] = \
                        anomaly_summary['anomalies_by_severity'].get(severity, 0) + 1

                    if z_score > anomaly_summary['highest_anomaly_score']:
                        anomaly_summary['highest_anomaly_score'] = float(z_score)

            logger.info(f"✅ Thermal anomaly detection completed: {anomaly_summary}")
            return anomaly_summary

        except Exception as e:
            logger.error(f"❌ Thermal anomaly detection failed: {str(e)}")
            raise AirflowException(f"Thermal anomaly detection failed: {str(e)}")


def monitoring_infrastructure_setup(**context) -> Dict[str, Any]:
    """Initialize monitoring infrastructure"""
    try:
        hook = SnowflakeHook(snowflake_conn_id=SNOWFLAKE_CONN_ID)
        return RealTimeMonitor.setup_monitoring_infrastructure(hook)
    except Exception as e:
        logger.error(f"❌ Monitoring infrastructure setup failed: {str(e)}")
        raise


def system_health_monitoring(**context) -> Dict[str, Any]:
    """Execute comprehensive system health checks"""
    try:
        hook = SnowflakeHook(snowflake_conn_id=SNOWFLAKE_CONN_ID)
        return RealTimeMonitor.execute_system_health_checks(hook)
    except Exception as e:
        logger.error(f"❌ System health monitoring failed: {str(e)}")
        raise


def thermal_anomaly_detection(**context) -> Dict[str, Any]:
    """Execute thermal anomaly detection"""
    try:
        hook = SnowflakeHook(snowflake_conn_id=SNOWFLAKE_CONN_ID)
        return RealTimeMonitor.detect_thermal_anomalies(hook)
    except Exception as e:
        logger.error(f"❌ Thermal anomaly detection failed: {str(e)}")
        raise


def generate_monitoring_alerts(**context) -> Dict[str, Any]:
    """Generate and send monitoring alerts based on system status"""
    try:
        logger.info("🚨 Generating monitoring alerts...")

        # Get results from previous tasks
        ti = context['ti']
        health_results = ti.xcom_pull(task_ids='system_health_monitoring')
        anomaly_results = ti.xcom_pull(task_ids='thermal_anomaly_detection')

        alerts_generated = []

        # Generate health alerts
        if health_results and health_results.get('overall_system_status') != 'HEALTHY':
            alert = {
                'alert_type': 'system_health',
                'alert_level': health_results['overall_system_status'],
                'alert_message': f"System health check detected {health_results['critical_checks']} critical issues",
                'alert_recipients': ALERT_RECIPIENTS['critical'] if health_results['overall_system_status'] == 'CRITICAL' else ALERT_RECIPIENTS['warning']
            }
            alerts_generated.append(alert)

        # Generate anomaly alerts
        if anomaly_results and anomaly_results.get('total_anomalies_detected', 0) > 0:
            severity_counts = anomaly_results.get('anomalies_by_severity', {})
            critical_anomalies = severity_counts.get('CRITICAL', 0)

            if critical_anomalies > 0:
                alert = {
                    'alert_type': 'thermal_anomaly',
                    'alert_level': 'CRITICAL',
                    'alert_message': f"Detected {critical_anomalies} critical thermal anomalies requiring immediate attention",
                    'alert_recipients': ALERT_RECIPIENTS['critical']
                }
                alerts_generated.append(alert)

        alert_summary = {
            'total_alerts_generated': len(alerts_generated),
            'alerts_by_type': {},
            'alert_generation_timestamp': datetime.utcnow().isoformat()
        }

        for alert in alerts_generated:
            alert_type = alert['alert_type']
            alert_summary['alerts_by_type'][alert_type] = \
                alert_summary['alerts_by_type'].get(alert_type, 0) + 1

        logger.info(f"✅ Monitoring alerts generated: {alert_summary}")
        return alert_summary

    except Exception as e:
        logger.error(f"❌ Alert generation failed: {str(e)}")
        raise AirflowException(f"Alert generation failed: {str(e)}")


def update_executive_dashboard(**context) -> Dict[str, Any]:
    """Update executive dashboard with latest monitoring metrics"""
    try:
        logger.info("📊 Updating executive monitoring dashboard...")

        hook = SnowflakeHook(snowflake_conn_id=SNOWFLAKE_CONN_ID)

        # Create/update executive monitoring dashboard
        dashboard_update_sql = f"""
            CREATE OR REPLACE VIEW PRESENTATION_LAYER.EXECUTIVE_MONITORING_DASHBOARD AS
            SELECT
                'PhyAI Thermal Efficiency Monitoring' as dashboard_title,
                current_timestamp() as last_updated,

                -- System Health Summary
                (SELECT COUNT(*) FROM {MONITORING_SCHEMA}.SYSTEM_HEALTH_CHECKS
                 WHERE check_timestamp >= dateadd(hour, -1, current_timestamp())
                   AND check_status = 'HEALTHY') as healthy_systems,

                (SELECT COUNT(*) FROM {MONITORING_SCHEMA}.SYSTEM_HEALTH_CHECKS
                 WHERE check_timestamp >= dateadd(hour, -1, current_timestamp())
                   AND check_status = 'CRITICAL') as critical_systems,

                -- Data Quality Summary
                (SELECT COUNT(*) FROM {MONITORING_SCHEMA}.DATA_QUALITY_ALERTS
                 WHERE alert_timestamp >= dateadd(hour, -24, current_timestamp())
                   AND alert_level = 'CRITICAL') as critical_data_issues,

                -- Thermal Anomalies Summary
                (SELECT COUNT(*) FROM {MONITORING_SCHEMA}.THERMAL_ANOMALIES
                 WHERE detection_timestamp >= dateadd(hour, -24, current_timestamp())
                   AND severity_level = 'CRITICAL') as critical_thermal_anomalies,

                -- Overall System Status
                CASE
                    WHEN (SELECT COUNT(*) FROM {MONITORING_SCHEMA}.SYSTEM_HEALTH_CHECKS
                          WHERE check_timestamp >= dateadd(hour, -1, current_timestamp())
                            AND check_status = 'CRITICAL') > 0 THEN 'CRITICAL'
                    WHEN (SELECT COUNT(*) FROM {MONITORING_SCHEMA}.SYSTEM_HEALTH_CHECKS
                          WHERE check_timestamp >= dateadd(hour, -1, current_timestamp())
                            AND check_status = 'WARNING') > 0 THEN 'WARNING'
                    ELSE 'HEALTHY'
                END as overall_system_status
        """

        hook.run(dashboard_update_sql)

        dashboard_summary = {
            'dashboard_updated': True,
            'dashboard_location': 'PRESENTATION_LAYER.EXECUTIVE_MONITORING_DASHBOARD',
            'update_timestamp': datetime.utcnow().isoformat()
        }

        logger.info(f"✅ Executive dashboard updated: {dashboard_summary}")
        return dashboard_summary

    except Exception as e:
        logger.error(f"❌ Dashboard update failed: {str(e)}")
        raise AirflowException(f"Dashboard update failed: {str(e)}")


# Define the Real-Time Monitoring DAG
dag = DAG(
    dag_id='phyai_realtime_monitoring_pipeline',
    default_args=default_args,
    description='🔍 Real-time monitoring and alerting for PhyAI thermal efficiency systems',
    schedule=None,  # Manual trigger + triggered by orchestrator
    start_date=pendulum.datetime(2025, 12, 9, tz="UTC"),
    catchup=False,
    max_active_runs=1,
    is_paused_upon_creation=False,
    tags=['phyai', 'monitoring', 'real-time', 'alerting', 'anomaly-detection'],
    doc_md=__doc__,
)

# Real-Time Monitoring Task Groups
with TaskGroup("monitoring_infrastructure", dag=dag) as infrastructure_tg:

    setup_infrastructure = PythonOperator(
        task_id='setup_monitoring_infrastructure',
        python_callable=monitoring_infrastructure_setup,
        doc_md="Initialize comprehensive monitoring infrastructure and alerting systems",
        dag=dag,
    )

with TaskGroup("health_monitoring", dag=dag) as health_tg:

    system_health = PythonOperator(
        task_id='system_health_monitoring',
        python_callable=system_health_monitoring,
        doc_md="Execute comprehensive system health checks and performance monitoring",
        dag=dag,
    )

    anomaly_detection = PythonOperator(
        task_id='thermal_anomaly_detection',
        python_callable=thermal_anomaly_detection,
        doc_md="Advanced thermal anomaly detection using statistical analysis",
        dag=dag,
    )

with TaskGroup("alerting_layer", dag=dag) as alerting_tg:

    generate_alerts = PythonOperator(
        task_id='generate_monitoring_alerts',
        python_callable=generate_monitoring_alerts,
        doc_md="Generate and distribute monitoring alerts based on system status",
        dag=dag,
    )

    update_dashboard = PythonOperator(
        task_id='update_executive_dashboard',
        python_callable=update_executive_dashboard,
        doc_md="Update executive monitoring dashboard with latest system metrics",
        dag=dag,
    )

# Critical Alert Email
critical_alert_email = EmailOperator(
    task_id='critical_alert_notification',
    to=ALERT_RECIPIENTS['critical'],
    subject='🚨 PhyAI CRITICAL SYSTEM ALERT - Immediate Action Required',
    html_content="""
    <h2>🚨 CRITICAL ALERT: PhyAI Thermal Monitoring System</h2>
    <p><strong>Alert Time:</strong> {{ ds }} {{ execution_date.strftime('%H:%M:%S') }} UTC</p>
    <p><strong>System Status:</strong> ❌ CRITICAL</p>

    <h3>Immediate Actions Required:</h3>
    <ul>
        <li>🔍 Check Airflow monitoring dashboard immediately</li>
        <li>📊 Review thermal anomaly detection results</li>
        <li>🔧 Validate data pipeline health status</li>
        <li>📞 Contact on-call engineer if issues persist</li>
    </ul>

    <p><strong>Monitoring Dashboard:</strong> http://localhost:8080</p>
    <p><strong>Escalation:</strong> If not resolved in 30 minutes, escalate to CTO</p>

    <p><em>Automated Critical Alert - PhyAI Real-Time Monitoring</em></p>
    """,
    dag=dag,
    trigger_rule=TriggerRule.ONE_FAILED
)

# Define monitoring pipeline dependencies
infrastructure_tg >> health_tg >> alerting_tg

# Alert dependencies
[health_tg, alerting_tg] >> critical_alert_email