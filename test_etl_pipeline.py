#!/usr/bin/env python3
"""
Test script for the AI ETL Pipeline
This script demonstrates the pipeline functionality without requiring LM Studio
"""

import os
import sys
import pandas as pd
import numpy as np
import json
from pathlib import Path
from datetime import datetime
import warnings
warnings.filterwarnings('ignore')

# Add the parent directory to the path
sys.path.append(str(Path(__file__).parent.parent))

# Import the ETL pipeline components
from ai_etl_pipeline import ETLPipeline, RAW_CSV_DIR, TMP_CSV_DIR, FINAL_CSV_DIR

def test_file_discovery():
    """Test CSV file discovery."""
    print("🔍 Testing file discovery...")
    pipeline = ETLPipeline()
    csv_files = pipeline.discover_csv_files()
    print(f"Found {len(csv_files)} CSV files:")
    for file in csv_files:
        print(f"  - {file.name}")
    return csv_files

def test_metadata_analysis():
    """Test enhanced metadata analysis for each CSV file."""
    print("\n📊 Testing enhanced metadata analysis...")
    pipeline = ETLPipeline()
    csv_files = pipeline.discover_csv_files()
    
    for file_path in csv_files[:3]:  # Test first 3 files
        print(f"\nAnalyzing: {file_path.name}")
        metadata = pipeline.analyze_file_metadata(file_path)
        
        if 'error' not in metadata:
            print(f"  Shape: {metadata['shape']}")
            print(f"  Columns: {len(metadata['columns'])}")
            print(f"  Separator: '{metadata['separator']}'")
            print(f"  Data Quality Score: {metadata['data_quality_score']}/100")
            print(f"  Numeric columns: {len(metadata['numeric_columns'])}")
            print(f"  Categorical columns: {len(metadata['categorical_columns'])}")
            print(f"  Missing values: {sum(metadata['null_counts'].values())}")
            
            # Test metadata table saving
            pipeline.save_metadata_tables(metadata)
            print(f"  ✅ Metadata tables saved")
            
            # Test LLM data model creation
            llm_model = pipeline.create_llm_data_model(metadata)
            if 'error' not in llm_model:
                print(f"  ✅ LLM data model created")
                print(f"    - Processing recommendations: {len(llm_model['processing_recommendations'])}")
                print(f"    - Anomaly indicators: {llm_model['anomaly_indicators']}")
                print(f"    - Clustering potential: {llm_model['clustering_potential']['suitable_for_clustering']}")
            else:
                print(f"  ❌ LLM data model error: {llm_model['error']}")
        else:
            print(f"  Error: {metadata['error']}")

def test_data_cleaning():
    """Test data cleaning and transformation."""
    print("\n🧹 Testing data cleaning...")
    pipeline = ETLPipeline()
    csv_files = pipeline.discover_csv_files()
    
    if csv_files:
        file_path = csv_files[0]  # Test first file
        print(f"Cleaning: {file_path.name}")
        
        # Analyze metadata first
        metadata = pipeline.analyze_file_metadata(file_path)
        
        if 'error' not in metadata:
            # Clean the data
            df_cleaned = pipeline.clean_and_transform_data(file_path, metadata)
            
            if not df_cleaned.empty:
                print(f"  Original shape: {metadata['shape']}")
                print(f"  Cleaned shape: {df_cleaned.shape}")
                print(f"  Transformations applied: {len(pipeline.transformation_log)}")
                for transformation in pipeline.transformation_log[-3:]:  # Show last 3
                    print(f"    - {transformation}")
            else:
                print("  Failed to clean data")

def test_anomaly_detection():
    """Test anomaly detection."""
    print("\n🚨 Testing anomaly detection...")
    pipeline = ETLPipeline()
    csv_files = pipeline.discover_csv_files()
    
    if csv_files:
        file_path = csv_files[0]  # Test first file
        print(f"Detecting anomalies in: {file_path.name}")
        
        # Analyze and clean data first
        metadata = pipeline.analyze_file_metadata(file_path)
        
        if 'error' not in metadata:
            df_cleaned = pipeline.clean_and_transform_data(file_path, metadata)
            
            if not df_cleaned.empty and len(df_cleaned.select_dtypes(include=[np.number]).columns) >= 2:
                anomaly_report = pipeline.detect_anomalies(df_cleaned, metadata)
                
                if 'error' not in anomaly_report:
                    print(f"  Total anomalies: {anomaly_report['total_anomalies']}")
                    print(f"  Anomaly percentage: {anomaly_report['anomaly_percentage']:.2f}%")
                    print(f"  Columns analyzed: {len(anomaly_report['numeric_columns_analyzed'])}")
                else:
                    print(f"  Error: {anomaly_report['error']}")
            else:
                print("  Insufficient numeric data for anomaly detection")

def test_clustering():
    """Test clustering analysis."""
    print("\n🎯 Testing clustering analysis...")
    pipeline = ETLPipeline()
    csv_files = pipeline.discover_csv_files()
    
    if csv_files:
        file_path = csv_files[0]  # Test first file
        print(f"Clustering: {file_path.name}")
        
        # Analyze and clean data first
        metadata = pipeline.analyze_file_metadata(file_path)
        
        if 'error' not in metadata:
            df_cleaned = pipeline.clean_and_transform_data(file_path, metadata)
            
            if not df_cleaned.empty and len(df_cleaned.select_dtypes(include=[np.number]).columns) >= 2:
                clustering_results = pipeline.perform_clustering(df_cleaned, metadata)
                
                if 'error' not in clustering_results:
                    print(f"  Optimal clusters: {clustering_results['optimal_clusters']}")
                    print(f"  Clusters found:")
                    for cluster_name, cluster_info in clustering_results['cluster_analysis'].items():
                        print(f"    {cluster_name}: {cluster_info['size']} items ({cluster_info['percentage']:.1f}%)")
                else:
                    print(f"  Error: {clustering_results['error']}")
            else:
                print("  Insufficient numeric data for clustering")

def test_complete_workflow():
    """Test the complete ETL workflow for one file."""
    print("\n🔄 Testing complete workflow...")
    pipeline = ETLPipeline()
    csv_files = pipeline.discover_csv_files()
    
    if csv_files:
        file_path = csv_files[0]  # Test first file
        print(f"Processing complete workflow for: {file_path.name}")
        
        # Step 1: Analyze metadata
        metadata = pipeline.analyze_file_metadata(file_path)
        if 'error' in metadata:
            print(f"  Error in metadata analysis: {metadata['error']}")
            return
        
        # Step 2: Clean and transform
        df_cleaned = pipeline.clean_and_transform_data(file_path, metadata)
        if df_cleaned.empty:
            print("  Error in data cleaning")
            return
        
        # Step 3: Anomaly detection
        anomaly_report = pipeline.detect_anomalies(df_cleaned, metadata)
        
        # Step 4: Clustering
        clustering_results = pipeline.perform_clustering(df_cleaned, metadata)
        
        # Step 5: Save results
        final_file = FINAL_CSV_DIR / f"test_processed_{metadata['file_name']}"
        df_cleaned.to_csv(final_file, index=False)
        
        # Save analysis
        analysis_file = FINAL_CSV_DIR / f"test_analysis_{metadata['file_name'].replace('.csv', '.json')}"
        analysis_data = {
            'file_metadata': metadata,
            'transformation_log': pipeline.transformation_log,
            'anomaly_report': anomaly_report,
            'clustering_results': clustering_results,
            'processing_timestamp': datetime.now().isoformat()
        }
        
        with open(analysis_file, 'w') as f:
            json.dump(analysis_data, f, indent=2, default=str)
        
        print(f"  ✅ Complete workflow successful!")
        print(f"  📁 Output file: {final_file}")
        print(f"  📊 Analysis file: {analysis_file}")
        print(f"  🔧 Transformations: {len(pipeline.transformation_log)}")
        print(f"  🚨 Anomalies: {anomaly_report.get('total_anomalies', 0)}")
        print(f"  🎯 Clusters: {clustering_results.get('optimal_clusters', 0)}")

def main():
    """Run all tests."""
    print("🚀 AI ETL Pipeline Test Suite")
    print("=" * 50)
    
    # Ensure directories exist
    RAW_CSV_DIR.mkdir(exist_ok=True)
    TMP_CSV_DIR.mkdir(exist_ok=True)
    FINAL_CSV_DIR.mkdir(exist_ok=True)
    
    try:
        # Run tests
        test_file_discovery()
        test_metadata_analysis()
        test_data_cleaning()
        test_anomaly_detection()
        test_clustering()
        test_complete_workflow()
        
        print("\n✅ All tests completed successfully!")
        print(f"\n📁 Check the following directories for results:")
        print(f"  - Raw data: {RAW_CSV_DIR}")
        print(f"  - Temporary files: {TMP_CSV_DIR}")
        print(f"  - Final output: {FINAL_CSV_DIR}")
        
    except Exception as e:
        print(f"\n❌ Test failed with error: {e}")
        import traceback
        traceback.print_exc()

if __name__ == "__main__":
    main()
