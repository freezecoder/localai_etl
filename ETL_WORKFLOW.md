# AI ETL Pipeline Workflow

## Overview
The AI ETL Pipeline uses LangGraph and LM Studio to create an intelligent, decision-driven data processing workflow.

## Workflow Diagram

```
┌─────────────────────────────────────────────────────────────────┐
│                    AI ETL Pipeline Workflow                     │
└─────────────────────────────────────────────────────────────────┘

START
  │
  ▼
┌─────────────────┐
│ Discover CSV    │
│ Files           │
└─────────────────┘
  │
  ▼
┌─────────────────┐
│ AI Decision     │ ◄─── LM Studio AI
│ (Continue/      │
│  Complete)      │
└─────────────────┘
  │
  ▼
┌─────────────────┐
│ Analyze File    │ ◄─── AI analyzes metadata
│ Metadata        │      (structure, types, quality)
└─────────────────┘
  │
  ▼
┌─────────────────┐
│ Clean &         │
│ Transform Data  │
│ • Handle missing│
│ • Standardize   │
│ • Convert types │
│ • Remove dups   │
└─────────────────┘
  │
  ▼
┌─────────────────┐
│ Detect          │
│ Anomalies       │ ◄─── Isolation Forest
│ (Outliers)      │
└─────────────────┘
  │
  ▼
┌─────────────────┐
│ K-Means         │
│ Clustering      │ ◄─── Group similar data
└─────────────────┘
  │
  ▼
┌─────────────────┐
│ Save Results    │
│ • Cleaned CSV   │
│ • Analysis JSON │
└─────────────────┘
  │
  ▼
┌─────────────────┐
│ More Files?     │ ◄─── AI Decision
│                 │
└─────────────────┘
  │
  ▼
┌─────────────────┐
│ Generate Final  │
│ Summary         │
└─────────────────┘
  │
  ▼
  END
```

## Key Components

### 1. AI Decision Engine
- **LM Studio Integration**: Uses local AI model for intelligent decisions
- **Context-Aware**: Analyzes current state and makes informed choices
- **Adaptive**: Adjusts processing based on data characteristics

### 2. Data Analysis
- **Automatic Format Detection**: Identifies separators, data types, structure
- **Quality Assessment**: Evaluates missing values, duplicates, inconsistencies
- **AI Recommendations**: Suggests specific transformations based on analysis

### 3. Data Processing
- **Cleaning**: Handles missing values, standardizes formats
- **Transformation**: Converts data types, normalizes column names
- **Validation**: Ensures data integrity throughout the process

### 4. Advanced Analytics
- **Anomaly Detection**: Uses Isolation Forest to identify outliers
- **Clustering**: K-means clustering to discover data patterns
- **Statistical Analysis**: Comprehensive data profiling

### 5. Output Generation
- **Processed Data**: Clean, transformed CSV files
- **Analysis Reports**: Detailed JSON reports with insights
- **Transformation Logs**: Complete audit trail of changes

## AI Decision Points

The pipeline makes intelligent decisions at several key points:

1. **File Processing Order**: AI determines which files to process first
2. **Transformation Strategy**: AI recommends specific cleaning approaches
3. **Quality Thresholds**: AI decides when data quality is acceptable
4. **Completion Criteria**: AI determines when the pipeline is complete

## Benefits

- **Intelligent Automation**: AI-driven decisions reduce manual intervention
- **Adaptive Processing**: Handles diverse data formats automatically
- **Quality Assurance**: Comprehensive data validation and cleaning
- **Audit Trail**: Complete logging of all transformations
- **Scalable**: Can process multiple files with different structures
- **Extensible**: Easy to add new processing steps or AI models

## Usage Examples

### Basic Processing
```bash
python ai_etl_pipeline.py
```

### Custom Goal
```bash
python ai_etl_pipeline.py --goal "Process customer data for business intelligence"
```

### Specific Model
```bash
python ai_etl_pipeline.py --model "your-model-name"
```

## Output Structure

```
final_csv/
├── processed_customer_data.csv
├── analysis_customer_data.json
├── processed_sales_data.csv
├── analysis_sales_data.json
└── pipeline_summary.txt
```

Each analysis JSON contains:
- File metadata and structure
- Data quality assessment
- Transformation log
- Anomaly detection results
- Clustering analysis
- Processing timestamp
