#!/bin/bash

# AI ETL Pipeline Setup Script
echo "🚀 Setting up AI ETL Pipeline..."

# Create directories if they don't exist
echo "📁 Creating directory structure..."
mkdir -p raw_csv tmp_csv final_csv

# Install Python dependencies
echo "📦 Installing Python dependencies..."
pip install -r requirements_etl.txt

# Make scripts executable
echo "🔧 Making scripts executable..."
chmod +x ai_etl_pipeline.py
chmod +x test_etl_pipeline.py
chmod +x demo_etl_pipeline.py

echo "✅ Setup complete!"
echo ""
echo "📋 Next steps:"
echo "1. Ensure LM Studio is running with a model loaded"
echo "2. Run the demo: python demo_etl_pipeline.py"
echo "3. Or test without LM Studio: python test_etl_pipeline.py"
echo "4. Or run the full pipeline: python ai_etl_pipeline.py"
echo ""
echo "📁 Directory structure:"
echo "  raw_csv/     - Place your CSV files here"
echo "  tmp_csv/     - Temporary processed files"
echo "  final_csv/   - Final output and analysis reports"
