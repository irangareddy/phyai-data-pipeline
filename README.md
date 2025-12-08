# PhyAI Datacenter Thermal Management Pipeline

A comprehensive data pipeline for analyzing datacenter thermal management, comparing previous and retrofitted cooling designs through EDA, CFD simulations, and power analysis.

## 📁 Project Structure

```
phyai/
├── 📊 raw_data/                    # Source datasets (gitignored)
│   ├── data/                       # Sensor and simulation data
│   ├── experimental/               # CFD experimental scenarios
│   └── fictiousScenarios/         # CFD fictious scenarios
│
├── 📈 eda_results/                 # Generated EDA outputs (gitignored)
│   ├── plots/                      # Interactive visualizations
│   ├── data_summaries/             # Processed datasets
│   ├── correlations/               # Temperature correlation analysis
│   ├── power_analysis/             # Power consumption analysis
│   ├── temperature_analysis/       # Temperature distribution analysis
│   └── equipment_analysis/         # Equipment efficiency analysis
│
├── 📓 notebooks/                   # Jupyter notebooks
│   ├── Comprehensive_EDA_with_Results_Fixed.ipynb  # Main EDA analysis
│   └── EDA.ipynb                   # Original EDA notebook
│
├── 🔧 scripts/                     # Python scripts
│   ├── setup/                      # Setup and installation scripts
│   │   ├── setup_demo.sh
│   │   └── setup_notebook.sh
│   ├── pipeline/                   # Pipeline execution scripts
│   │   ├── check_pipeline.py
│   │   └── local_pipeline.py
│   └── eda/                        # EDA scripts
│       └── EDA.py
│
├── 🚀 pipelines/                   # Pipeline infrastructure
│   ├── airflow/                    # Airflow DAGs
│   │   └── dags/
│   │       ├── phyai_pipeline_dag.py
│   │       ├── phyai_snowflake_pipeline_dag.py
│   │       └── phyai_monitoring_dag.py
│   └── docker/                     # Docker configuration
│       ├── docker-compose.yml
│       └── Dockerfile
│
├── ⚙️ config/                      # Configuration files
│   └── requirements.txt            # Python dependencies
│
├── 📚 docs/                        # Documentation
│   ├── setup/                      # Setup documentation
│   │   ├── airflow_instructions.md
│   │   ├── gcp_setup_instructions.md
│   │   └── snowflake_setup.md
│   ├── pipeline/                   # Pipeline documentation
│   │   ├── pipeline_plan.md
│   │   └── presentation_outline.md
│   └── demo/                       # Demo guides
│       ├── DEMO_GUIDE.md
│       └── QUICK_START_GUIDE.md
│
├── 📄 reports/                     # Analysis reports
│   ├── FINAL_EDA_REPORT.md         # Comprehensive analysis report
│   └── EDA_RESULTS_README.md       # EDA results documentation
│
├── 📖 references/                  # Reference materials
│   └── 2504.04982v2.pdf           # Research paper
│
└── 🔍 logs/                        # Pipeline logs (gitignored)
    ├── dag_processor_manager/
    └── scheduler/
```

## 🎯 Key Features

### Data Analysis
- **Temperature Analysis**: 10.8% improvement in thermal stability with retrofitted design
- **Power Analysis**: Scenario-based power consumption comparison
- **CFD Simulation**: 16-probe validation across 44,249 time steps
- **Equipment Analysis**: Power efficiency by equipment type

### Pipeline Infrastructure
- **Snowflake Data Warehouse**: Raw → Silver → Gold layer architecture
- **Airflow Orchestration**: Automated ingestion, transformation, and monitoring
- **Docker Containerization**: Portable development and deployment
- **LLM Evaluation**: Automated model performance assessment

### Results & Reports
- **96 Analysis Files**: Comprehensive EDA outputs
- **Interactive Visualizations**: HTML plots for exploration
- **Static Reports**: PNG exports for presentations
- **Structured Data**: CSV exports for further analysis

## 🚀 Quick Start

### 1. Setup Environment
```bash
# Setup Python environment and dependencies
chmod +x scripts/setup/setup_notebook.sh
./scripts/setup/setup_notebook.sh
```

### 2. Run EDA Analysis
```bash
# Activate environment
source venv/bin/activate

# Start Jupyter and run analysis
jupyter notebook
# Open: notebooks/Comprehensive_EDA_with_Results_Fixed.ipynb
```

### 3. Pipeline Deployment
```bash
# Docker deployment
cd pipelines/docker/
docker-compose up -d

# Manual Airflow setup
# See: docs/setup/airflow_instructions.md
```

## 📊 Key Findings

| Metric | Previous Design | Retrofitted Design | Improvement |
|--------|----------------|-------------------|-------------|
| **Temperature Range** | 11.1°C | 9.9°C | **10.8% reduction** |
| **Peak Temperature** | 34.5°C | 33.4°C | **1.1°C reduction** |
| **Power (Experimental)** | 1,987 kW | 1,999 kW | +0.6% increase |
| **Power (Fictitious)** | 15,500 kW | 15,500 kW | No change |

**Recommendation**: Proceed with retrofitted design implementation - thermal benefits justify minor power trade-offs.

## 🔗 Documentation

- **[FINAL_EDA_REPORT.md](reports/FINAL_EDA_REPORT.md)**: Comprehensive analysis results
- **[Pipeline Plan](docs/pipeline/pipeline_plan.md)**: Implementation roadmap
- **[Demo Guide](docs/demo/DEMO_GUIDE.md)**: Presentation instructions
- **[Setup Instructions](docs/setup/)**: Environment configuration

## 🏗️ Pipeline Architecture

```
Data Sources → Ingestion → Transformation → Warehouse → Analytics → Monitoring
     ↓              ↓           ↓            ↓          ↓         ↓
  Raw Data    → Snowflake → Silver/Gold → Data Marts → LLM → Dashboards
     ↓           Stage       Layer         Tables     Eval      Alerts
CFD/Sensor        ↓           ↓            ↓          ↓         ↓
Equipment    → Airflow → Data Quality → Feature → Model → Pipeline
Power Data      DAGs       Validation   Engineering Performance Monitoring
```

## 🤝 Contributing

1. Follow the established folder structure
2. Update documentation for new features
3. Ensure all analysis outputs go to `eda_results/`
4. Use meaningful commit messages
5. Test pipeline components before submission

---

*Project: PhyAI Datacenter Thermal Management*
*Analysis Date: December 8, 2025*
*Pipeline Status: Ready for Implementation*