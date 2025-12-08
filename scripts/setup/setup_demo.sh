#!/bin/bash

# PhyAI Pipeline Demo Setup Script
# This script sets up the complete demo environment for the PhyAI cloud pipeline

set -e  # Exit on any error

echo "🚀 PhyAI Pipeline Demo Setup"
echo "=============================="

# Colors for output
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
NC='\033[0m' # No Color

# Function to print colored output
print_status() {
    echo -e "${GREEN}✅ $1${NC}"
}

print_warning() {
    echo -e "${YELLOW}⚠️  $1${NC}"
}

print_error() {
    echo -e "${RED}❌ $1${NC}"
}

print_info() {
    echo -e "${YELLOW}ℹ️  $1${NC}"
}

# Step 1: Check prerequisites
echo "📋 Checking prerequisites..."

if ! command -v docker &> /dev/null; then
    print_error "Docker is not installed. Please install Docker Desktop."
    exit 1
fi

if ! command -v docker-compose &> /dev/null; then
    print_error "Docker Compose is not installed. Please install Docker Desktop."
    exit 1
fi

print_status "Docker and Docker Compose are available"

# Step 2: Check if containers are running
echo
echo "🐳 Checking Docker containers..."

if docker-compose ps | grep -q "Up"; then
    print_status "Docker containers are running"
else
    print_warning "Starting Docker containers..."
    docker-compose up -d

    echo "⏳ Waiting for containers to be ready..."
    sleep 30

    # Check if containers started successfully
    if docker-compose ps | grep -q "Up"; then
        print_status "Docker containers started successfully"
    else
        print_error "Failed to start Docker containers"
        docker-compose logs
        exit 1
    fi
fi

# Step 3: Check data files
echo
echo "📊 Checking data files..."

data_files=(
    "data/previousDesign/inrow_cooler_sensor_door_opened.txt"
    "data/previousDesign/netbotz_sensor_values_door_opened_temperature.txt"
    "data/retrofittedDesign/inrow_cooler_sensor_door_closed.txt"
    "data/retrofittedDesign/netbotz_sensor_values_door_closed_temperature.txt"
    "experimental/previousDesign/layout.csv"
    "experimental/retrofittedDesign/layout.csv"
    "postProcess/postProcessing/probes/0/T.csv"
)

missing_files=0
for file in "${data_files[@]}"; do
    if [[ -f "$file" ]]; then
        print_status "Found: $file"
    else
        print_error "Missing: $file"
        missing_files=$((missing_files + 1))
    fi
done

if [[ $missing_files -gt 0 ]]; then
    print_error "Missing $missing_files data files. Please ensure all data files are present."
    exit 1
fi

# Step 4: Check DAG files
echo
echo "🔄 Checking DAG files..."

dag_files=(
    "dags/phyai_pipeline_dag.py"
    "dags/phyai_snowflake_pipeline_dag.py"
    "dags/phyai_monitoring_dag.py"
)

for dag in "${dag_files[@]}"; do
    if [[ -f "$dag" ]]; then
        print_status "Found: $dag"
    else
        print_error "Missing: $dag"
        exit 1
    fi
done

# Step 5: Check Airflow accessibility
echo
echo "🌬️  Checking Airflow accessibility..."

max_attempts=12
attempt=1

while [[ $attempt -le $max_attempts ]]; do
    if curl -s -o /dev/null -w "%{http_code}" http://localhost:8080 | grep -q "302\|200"; then
        print_status "Airflow UI is accessible at http://localhost:8080"
        break
    else
        print_warning "Attempt $attempt/$max_attempts: Waiting for Airflow UI..."
        sleep 10
        attempt=$((attempt + 1))
    fi
done

if [[ $attempt -gt $max_attempts ]]; then
    print_error "Airflow UI is not accessible after waiting"
    exit 1
fi

# Step 6: Generate final status report
echo
echo "📊 Generating status report..."
python3 check_pipeline.py

echo
echo "🎯 DEMO SETUP COMPLETE!"
echo "======================="
echo
print_info "Next steps for your demo:"
echo "1. 🌐 Open Airflow UI: http://localhost:8080"
echo "   👤 Username: admin"
echo "   🔑 Password: admin"
echo
echo "2. ⚙️  Configure Snowflake connection:"
echo "   • Go to Admin → Connections"
echo "   • Create 'snowflake_default' connection"
echo "   • See snowflake_setup.md for details"
echo
echo "3. 📝 Set Airflow variables:"
echo "   • Go to Admin → Variables"
echo "   • Set SNOWFLAKE_DATABASE, SNOWFLAKE_SCHEMA, SNOWFLAKE_WAREHOUSE"
echo
echo "4. 🚀 Run the pipeline:"
echo "   • Trigger 'phyai_snowflake_pipeline' DAG"
echo "   • Monitor execution in Graph View"
echo "   • Take screenshots for demo"
echo
echo "5. 📊 Run monitoring:"
echo "   • Trigger 'phyai_monitoring_analytics' DAG"
echo "   • Review data quality and evaluation metrics"
echo
echo "📖 For detailed instructions, see:"
echo "   • DEMO_GUIDE.md - Complete demo walkthrough"
echo "   • snowflake_setup.md - Snowflake configuration"
echo
print_status "Your PhyAI cloud pipeline is ready for demo!"