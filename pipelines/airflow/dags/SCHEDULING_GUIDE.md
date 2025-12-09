# PhyAI Pipeline Scheduling Configuration

## Overview
This document outlines the dual scheduling approach for PhyAI enterprise pipelines, supporting both automated weekly execution and manual triggers for demonstration purposes.

## Scheduling Strategy

### 🎯 Master Orchestrator
- **DAG ID**: `phyai_master_orchestrator`
- **Schedule**: `0 6 * * 0` (Every Sunday at 6:00 AM UTC)
- **Manual Trigger**: ✅ Available anytime
- **Purpose**: Coordinates execution of all enterprise pipelines

### 🏭 Individual Enterprise DAGs
All individual DAGs are configured with `schedule=None` to support:
- **Manual triggers** for demonstrations
- **Orchestrated execution** via master DAG
- **Independent operation** when needed

| DAG | DAG ID | Schedule | Manual Trigger |
|-----|---------|----------|----------------|
| Production Pipeline | `phyai_production_enterprise_pipeline` | None (orchestrated) | ✅ |
| ML Pipeline | `phyai_ml_thermal_efficiency_pipeline` | None (orchestrated) | ✅ |
| Real-time Monitoring | `phyai_realtime_monitoring_pipeline` | None (orchestrated) | ✅ |

## Usage Patterns

### 📅 Automated Weekly Execution
- **When**: Every Sunday at 6:00 AM UTC
- **What**: Master orchestrator executes all enterprise pipelines sequentially and waits for completion
- **Duration**: ~15-20 minutes for full synchronized enterprise pipeline suite
- **Purpose**: Complete end-to-end production data processing with full orchestration

### 🎯 Manual Demonstration
- **When**: Anytime via Airflow UI
- **What**: Individual DAGs or master orchestrator (with complete execution)
- **Duration**: 15-20 minutes for full synchronized execution
- **Purpose**: Academic demonstrations, complete pipeline showcase, testing

### ⚡ Quick Demo (Recommended for Academic Presentations)
```bash
# Trigger master orchestrator for full enterprise demo
airflow dags trigger phyai_master_orchestrator
```

### 🔧 Individual Pipeline Testing
```bash
# Trigger specific pipelines for focused testing
airflow dags trigger phyai_production_enterprise_pipeline
airflow dags trigger phyai_ml_thermal_efficiency_pipeline
airflow dags trigger phyai_realtime_monitoring_pipeline
```

## Enterprise Benefits

✅ **Automated Operations**: Weekly execution ensures regular data processing
✅ **Demonstration Ready**: Manual triggers available for academic presentations
✅ **Flexible Architecture**: Individual DAGs can be triggered independently
✅ **Production Ready**: Scheduled execution follows enterprise best practices
✅ **Fast Execution**: Non-blocking triggers for quick demonstrations

## Configuration Details

### Master Orchestrator Features:
- **Task Groups**: Organized pipeline layers
- **Parallel Execution**: All pipelines trigger simultaneously
- **Fast Completion**: Non-blocking triggers (2-3 minutes)
- **Enterprise Logging**: Comprehensive execution reports

### Individual DAG Features:
- **Manual Trigger Ready**: Always available for immediate execution
- **Orchestrator Compatible**: Designed to work with master DAG
- **Enterprise Standards**: Data quality, monitoring, ML workflows
- **Academic Focused**: Clear separation of concerns for educational value

## Academic Demonstration Script

For professor presentations:

1. **Show Architecture**: "We have 4 enterprise-grade DAGs"
2. **Demonstrate Scheduling**: "Automated weekly + manual triggers"
3. **Trigger Master**: "One click executes entire pipeline suite end-to-end"
4. **Show Complete Execution**: "Full synchronized execution in 15-20 minutes"
5. **Highlight Features**: "Sequential orchestration, task groups, monitoring, ML workflows"
6. **Demonstrate Integration**: "Each pipeline waits for previous to complete"

---
*This configuration provides the best of both worlds: automated production scheduling with instant manual demonstration capabilities for academic evaluation.*