"""
PhyAI Enterprise Master Orchestrator DAG
========================================

This master DAG orchestrates the execution of core enterprise-grade PhyAI pipeline DAGs
in a logical sequence to ensure proper data flow and dependencies.

Clean Enterprise Architecture - 3 Core DAGs:
1. Core Processing Layer (Production pipeline with data quality framework)
2. Analytics Layer (ML pipeline with MLOps workflows)
3. Monitoring Layer (Real-time monitoring with anomaly detection)

Author: PhyAI Team
Date: 2025-12-08
Enterprise Architecture: Clean, focused, production-ready
"""

from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.trigger_dagrun import TriggerDagRunOperator
from airflow.operators.python import PythonOperator
from airflow.sensors.external_task import ExternalTaskSensor
from airflow.utils.task_group import TaskGroup
import pendulum
import logging

# Configure logging
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

default_args = {
    'owner': 'phyai-master-orchestrator',
    'depends_on_past': False,
    'email_on_failure': True,
    'email_on_retry': False,
    'email': ['phyai-alerts@company.com'],
    'retries': 2,
    'retry_delay': timedelta(minutes=10),
    'execution_timeout': timedelta(hours=1),  # Allow time for complete pipeline execution
}

def log_orchestration_start(**kwargs):
    """Log the start of the master orchestration process"""
    execution_date = kwargs['execution_date']
    logger.info(f"🚀 Starting PhyAI Master Orchestration at {execution_date}")

    orchestration_info = {
        'execution_date': execution_date.isoformat(),
        'total_dags_to_execute': 3,
        'enterprise_architecture': 'Clean, focused, production-ready',
        'orchestration_layers': [
            'Core Processing Layer (Enterprise Data Quality)',
            'Analytics Layer (MLOps Pipeline)',
            'Monitoring Layer (Real-time Anomaly Detection)'
        ]
    }

    print("🎯 PhyAI Master Pipeline Orchestration Started")
    print("=" * 60)
    for key, value in orchestration_info.items():
        print(f"📊 {key}: {value}")
    print("=" * 60)

    return orchestration_info

def log_layer_completion(layer_name: str, **kwargs):
    """Log completion of each orchestration layer"""
    execution_date = kwargs['execution_date']
    logger.info(f"✅ Completed {layer_name} at {execution_date}")

    print(f"✅ {layer_name} - COMPLETED")
    print(f"⏰ Completed at: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")

    return f"{layer_name}_completed"

def log_orchestration_completion(**kwargs):
    """Log the completion of the entire orchestration process"""
    execution_date = kwargs['execution_date']
    logger.info(f"🎉 PhyAI Master Orchestration completed successfully at {execution_date}")

    completion_report = f"""
🎉 PhyAI Enterprise Pipeline Orchestration - COMPLETION REPORT
==============================================================
Execution Date: {execution_date.strftime('%Y-%m-%d %H:%M:%S UTC')}
Completion Time: {datetime.now().strftime('%Y-%m-%d %H:%M:%S UTC')}

✅ ORCHESTRATION STATUS: SUCCESS
✅ ENTERPRISE ARCHITECTURE: Clean, focused, production-ready
✅ CORE DAGS EXECUTED: 3 enterprise-grade pipelines
✅ DATA QUALITY: Enterprise validation framework
✅ ANALYTICS PIPELINE: Advanced MLOps workflows
✅ MONITORING SYSTEMS: Real-time anomaly detection

📊 ENTERPRISE DAG EXECUTION SUMMARY:
┌─ Core Processing Layer
│  └── phyai_production_enterprise_pipeline (Enterprise Data Quality Framework)
├─ Analytics Layer
│  └── phyai_ml_thermal_efficiency_pipeline (Advanced MLOps Pipeline)
└─ Monitoring Layer
   └── phyai_realtime_monitoring_pipeline (Statistical Anomaly Detection)

🎯 ENTERPRISE PHYAI ORCHESTRATION COMPLETED SUCCESSFULLY!
🏆 All 3 enterprise pipelines executed and completed in sequence
📅 Scheduled: Weekly automation + Manual triggers available
🚀 Complete end-to-end execution with synchronized workflow
🔗 Full pipeline suite executed - Ready for business insights
✅ Production → Analytics → Monitoring: ALL COMPLETE
    """

    print(completion_report)
    return completion_report

# Define the master orchestrator DAG
dag = DAG(
    dag_id='phyai_master_orchestrator',
    default_args=default_args,
    description='Master orchestrator that executes all PhyAI pipeline DAGs in sequence with synchronized completion',
    schedule='0 6 * * 0',  # Weekly on Sunday at 6 AM UTC (supports manual trigger too)
    start_date=pendulum.datetime(2025, 12, 8, tz="UTC"),
    catchup=False,
    max_active_runs=1,
    tags=['phyai', 'orchestrator', 'master', 'production', 'enterprise'],
)

# Start orchestration logging
start_orchestration = PythonOperator(
    task_id='start_orchestration',
    python_callable=log_orchestration_start,
    dag=dag,
)

# Layer 1: Core Processing Layer (Enterprise Data Quality)
with TaskGroup("core_processing_layer", dag=dag) as core_processing_group:

    # Trigger production pipeline (enterprise data quality framework)
    trigger_production_pipeline = TriggerDagRunOperator(
        task_id='trigger_production_pipeline',
        trigger_dag_id='phyai_production_enterprise_pipeline',
        wait_for_completion=True,  # Wait for complete execution
        execution_timeout=timedelta(minutes=15),
        dag=dag,
    )

    # Log completion of core processing layer
    log_core_processing_completion = PythonOperator(
        task_id='log_core_processing_completion',
        python_callable=lambda **kwargs: log_layer_completion("Core Processing Layer", **kwargs),
        dag=dag,
    )

    trigger_production_pipeline >> log_core_processing_completion

# Layer 2: Analytics Layer (MLOps Pipeline)
with TaskGroup("analytics_layer", dag=dag) as analytics_group:

    # Trigger ML pipeline (advanced MLOps workflows)
    trigger_ml_pipeline = TriggerDagRunOperator(
        task_id='trigger_ml_pipeline',
        trigger_dag_id='phyai_ml_thermal_efficiency_pipeline',
        wait_for_completion=True,  # Wait for complete execution
        execution_timeout=timedelta(minutes=15),
        dag=dag,
    )

    # Log completion of analytics layer
    log_analytics_completion = PythonOperator(
        task_id='log_analytics_completion',
        python_callable=lambda **kwargs: log_layer_completion("Analytics Layer", **kwargs),
        dag=dag,
    )

    trigger_ml_pipeline >> log_analytics_completion

# Layer 3: Monitoring Layer (Real-time Anomaly Detection)
with TaskGroup("monitoring_layer", dag=dag) as monitoring_group:

    # Trigger real-time monitoring (statistical anomaly detection)
    trigger_realtime_monitoring = TriggerDagRunOperator(
        task_id='trigger_realtime_monitoring',
        trigger_dag_id='phyai_realtime_monitoring_pipeline',
        wait_for_completion=True,  # Wait for complete execution
        execution_timeout=timedelta(minutes=15),
        dag=dag,
    )

    # Log completion of monitoring layer
    log_monitoring_completion = PythonOperator(
        task_id='log_monitoring_completion',
        python_callable=lambda **kwargs: log_layer_completion("Monitoring Layer", **kwargs),
        dag=dag,
    )

    trigger_realtime_monitoring >> log_monitoring_completion

# Final completion logging
complete_orchestration = PythonOperator(
    task_id='complete_orchestration',
    python_callable=log_orchestration_completion,
    dag=dag,
)

# Define the clean enterprise orchestration flow
start_orchestration >> core_processing_group >> analytics_group >> monitoring_group >> complete_orchestration