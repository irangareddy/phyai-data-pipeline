#!/bin/bash

# Setup script for Comprehensive EDA Jupyter Notebook
echo "🔧 Setting up environment for Comprehensive EDA notebook..."

# Create virtual environment if it doesn't exist
if [ ! -d "venv" ]; then
    echo "📦 Creating virtual environment..."
    python3 -m venv venv
fi

# Activate virtual environment and install packages
echo "📥 Installing required packages..."
source venv/bin/activate

# Install core packages
pip install pandas plotly jupyter numpy kaleido

# Install additional packages from requirements.txt if they exist in the config directory
if [ -f "config/requirements.txt" ]; then
    echo "📋 Installing additional packages from config/requirements.txt..."
    pip install -r config/requirements.txt
fi

echo "✅ Environment setup complete!"
echo ""
echo "🚀 To run the notebooks:"
echo "   1. Activate the environment: source venv/bin/activate"
echo "   2. Start Jupyter: jupyter notebook"
echo "   3. Choose your notebook:"
echo "      • notebooks/EDA.ipynb - Basic analysis"
echo "      • notebooks/Comprehensive_EDA_with_Results_Fixed.ipynb - Analysis + Results Export (RECOMMENDED)"
echo ""
echo "📊 Available notebooks:"
echo "   🔍 notebooks/EDA.ipynb:"
echo "      • All original scripts/eda/EDA.py functionality"
echo "      • Extended analysis of missing data sources"
echo "      • Interactive visualizations"
echo "      • Comprehensive analysis"
echo ""
echo "   💾 notebooks/Comprehensive_EDA_with_Results_Fixed.ipynb (RECOMMENDED):"
echo "      • Everything from basic notebook PLUS:"
echo "      • Automatic results export to eda_results/ folder"
echo "      • Organized file naming system"
echo "      • Comprehensive analysis report generation"
echo "      • 18+ saved visualizations (HTML + PNG)"
echo "      • 15+ processed datasets and summaries"
echo "      • JSON serialization issues FIXED"
echo "      • Ready for interpretation and report writing"
echo ""
echo "💡 Note: Make sure you're in the project directory when running the notebook"
echo "   so it can access the raw_data/ folder correctly."