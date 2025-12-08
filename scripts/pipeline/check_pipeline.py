#!/usr/bin/env python3
"""
PhyAI Pipeline Status Checker

This script checks the status of the PhyAI pipeline components and generates
a demo readiness report.
"""

import subprocess
import json
import time
from datetime import datetime

def check_docker_status():
    """Check if Docker containers are running."""
    try:
        result = subprocess.run(['docker-compose', 'ps'], capture_output=True, text=True)
        output = result.stdout

        # Check for key services
        services = ['airflow_webserver', 'airflow_scheduler', 'postgres']
        status = {}

        for service in services:
            if service in output and 'Up' in output:
                status[service] = 'Running'
            else:
                status[service] = 'Not Running'

        return status
    except Exception as e:
        return {'error': str(e)}

def check_airflow_accessibility():
    """Check if Airflow UI is accessible."""
    try:
        result = subprocess.run(['curl', '-s', '-o', '/dev/null', '-w', '%{http_code}', 'http://localhost:8080'],
                              capture_output=True, text=True)

        if result.stdout.strip() in ['200', '302']:
            return 'Accessible'
        else:
            return f'Not Accessible (HTTP {result.stdout.strip()})'
    except Exception as e:
        return f'Error: {str(e)}'

def check_data_files():
    """Check if required data files exist."""
    import os

    required_files = [
        'data/previousDesign/inrow_cooler_sensor_door_opened.txt',
        'data/previousDesign/netbotz_sensor_values_door_opened_temperature.txt',
        'data/retrofittedDesign/inrow_cooler_sensor_door_closed.txt',
        'data/retrofittedDesign/netbotz_sensor_values_door_closed_temperature.txt',
        'experimental/previousDesign/layout.csv',
        'experimental/retrofittedDesign/layout.csv',
        'postProcess/postProcessing/probes/0/T.csv'
    ]

    status = {}
    for file_path in required_files:
        if os.path.exists(file_path):
            size = os.path.getsize(file_path)
            status[file_path] = f'Found ({size:,} bytes)'
        else:
            status[file_path] = 'Missing'

    return status

def check_dag_files():
    """Check if DAG files exist."""
    import os

    dag_files = [
        'dags/phyai_pipeline_dag.py',
        'dags/phyai_snowflake_pipeline_dag.py',
        'dags/phyai_monitoring_dag.py'
    ]

    status = {}
    for dag_file in dag_files:
        if os.path.exists(dag_file):
            status[dag_file] = 'Found'
        else:
            status[dag_file] = 'Missing'

    return status

def generate_status_report():
    """Generate a comprehensive status report."""
    print("=" * 60)
    print("PHYAI PIPELINE STATUS REPORT")
    print("=" * 60)
    print(f"Generated: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")
    print()

    # Docker Status
    print("🐳 DOCKER CONTAINERS")
    print("-" * 20)
    docker_status = check_docker_status()
    for service, status in docker_status.items():
        status_icon = "✅" if status == "Running" else "❌"
        print(f"{status_icon} {service}: {status}")
    print()

    # Airflow Accessibility
    print("🌬️ AIRFLOW STATUS")
    print("-" * 20)
    airflow_status = check_airflow_accessibility()
    status_icon = "✅" if "Accessible" in airflow_status else "❌"
    print(f"{status_icon} Airflow UI: {airflow_status}")
    if "Accessible" in airflow_status:
        print("   📋 Access URL: http://localhost:8080")
        print("   👤 Username: admin")
        print("   🔑 Password: admin")
    print()

    # Data Files
    print("📊 DATA FILES")
    print("-" * 20)
    data_status = check_data_files()
    for file_path, status in data_status.items():
        status_icon = "✅" if "Found" in status else "❌"
        print(f"{status_icon} {file_path}: {status}")
    print()

    # DAG Files
    print("🔄 DAG FILES")
    print("-" * 20)
    dag_status = check_dag_files()
    for dag_file, status in dag_status.items():
        status_icon = "✅" if status == "Found" else "❌"
        print(f"{status_icon} {dag_file}: {status}")
    print()

    # Overall Status
    print("📋 DEMO READINESS")
    print("-" * 20)

    # Calculate readiness score
    checks = []
    checks.extend([status == "Running" for status in docker_status.values() if 'error' not in docker_status])
    checks.append("Accessible" in airflow_status)
    checks.extend(["Found" in status for status in data_status.values()])
    checks.extend([status == "Found" for status in dag_status.values()])

    passed_checks = sum(checks)
    total_checks = len(checks)
    readiness_score = (passed_checks / total_checks) * 100

    if readiness_score >= 90:
        readiness_icon = "🟢"
        readiness_text = "READY FOR DEMO"
    elif readiness_score >= 70:
        readiness_icon = "🟡"
        readiness_text = "MOSTLY READY (minor issues)"
    else:
        readiness_icon = "🔴"
        readiness_text = "NOT READY (requires fixes)"

    print(f"{readiness_icon} Demo Readiness: {readiness_score:.1f}% - {readiness_text}")
    print(f"   ✅ Passed: {passed_checks}/{total_checks} checks")
    print()

    # Next Steps
    print("🚀 NEXT STEPS")
    print("-" * 20)

    if readiness_score >= 90:
        print("1. Open Airflow UI: http://localhost:8080")
        print("2. Configure Snowflake connection (Admin → Connections)")
        print("3. Set Airflow variables (Admin → Variables)")
        print("4. Trigger phyai_snowflake_pipeline DAG")
        print("5. Monitor execution and take screenshots")
    else:
        print("1. Fix failed checks above")
        print("2. Restart Docker containers if needed:")
        print("   docker-compose down && docker-compose up -d")
        print("3. Re-run this status check")

    print()
    print("📖 For detailed setup instructions, see:")
    print("   - DEMO_GUIDE.md")
    print("   - snowflake_setup.md")
    print("=" * 60)

if __name__ == "__main__":
    generate_status_report()