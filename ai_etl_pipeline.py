#!/usr/bin/env python3
"""
AI-Powered ETL Pipeline using LangGraph and LM Studio
This pipeline uses AI decision-making to process CSV files with inconsistent formats,
perform data cleaning, transformation, anomaly detection, and clustering.
"""

import os
import sys
import pandas as pd
import numpy as np
import json
import tempfile
import subprocess
import signal
import time
import uuid
import io
from pathlib import Path
from typing import Annotated, Dict, List, Literal, Optional, Any
from datetime import datetime
import argparse
import warnings
warnings.filterwarnings('ignore')

# Add the parent directory to the path to import langraph_code_exec
sys.path.append(str(Path(__file__).parent.parent))

from langraph_code_exec import (
    create_repl_graph, REPLState, 
    LM_STUDIO_URL, LM_STUDIO_API_KEY,
    console, get_best_model
)
from langchain_core.messages import AnyMessage
from langchain_core.prompts import ChatPromptTemplate
from langchain_openai import ChatOpenAI
from langgraph.graph import END, START, StateGraph
from langgraph.graph.message import add_messages
from pydantic import BaseModel, Field
from rich.panel import Panel
from rich.console import Console
from sklearn.preprocessing import StandardScaler, LabelEncoder
from sklearn.cluster import KMeans
from sklearn.ensemble import IsolationForest
from sklearn.impute import SimpleImputer
import matplotlib.pyplot as plt
import seaborn as sns

# Default Configuration (can be overridden by CLI arguments)
DEFAULT_RAW_CSV_DIR = Path(__file__).parent / "raw_csv"
DEFAULT_TMP_CSV_DIR = Path(__file__).parent / "tmp_csv"
DEFAULT_FINAL_CSV_DIR = Path(__file__).parent / "final_csv"
DEFAULT_INPUT_METADATA_DIR = Path(__file__).parent / "input_metadata"
DEFAULT_DATA_SCRIPTS_DIR = Path(__file__).parent / "data_scripts"
DEFAULT_LOGS_DIR = Path(__file__).parent / "logs"

# Global variables that will be set by CLI arguments
RAW_CSV_DIR = DEFAULT_RAW_CSV_DIR
TMP_CSV_DIR = DEFAULT_TMP_CSV_DIR
FINAL_CSV_DIR = DEFAULT_FINAL_CSV_DIR
INPUT_METADATA_DIR = DEFAULT_INPUT_METADATA_DIR
DATA_SCRIPTS_DIR = DEFAULT_DATA_SCRIPTS_DIR
LOGS_DIR = DEFAULT_LOGS_DIR

class ETLState(BaseModel):
    """State for the ETL pipeline process."""
    
    action: Literal["continue", "complete"] = Field(default="continue")
    messages: Annotated[List[AnyMessage], add_messages] = Field(default_factory=list)
    current_file: str = Field(default="")
    file_metadata: Dict[str, Any] = Field(default_factory=dict)
    llm_data_model: Dict[str, Any] = Field(default_factory=dict)
    processed_files: List[str] = Field(default_factory=list)
    data_quality_report: Dict[str, Any] = Field(default_factory=dict)
    transformation_log: List[str] = Field(default_factory=list)
    anomaly_report: Dict[str, Any] = Field(default_factory=dict)
    clustering_results: Dict[str, Any] = Field(default_factory=dict)
    final_summary: str = Field(default="")
    error: str | None = None
    goal: str | None = None
    goal_elaboration: Dict[str, Any] = Field(default_factory=dict)
    execution_plan: List[Dict[str, Any]] = Field(default_factory=list)
    progress_report: Dict[str, Any] = Field(default_factory=dict)
    iteration_count: int = Field(default=0)
    max_iterations: int = Field(default=50)
    csv_files_to_process: List[str] = Field(default_factory=list)
    current_file_index: int = Field(default=0)
    timeout_seconds: int = Field(default=300)  # 5 minutes default timeout
    failed_files: List[str] = Field(default_factory=list)
    skipped_files: List[str] = Field(default_factory=list)
    run_id: str = Field(default="")
    start_time: Optional[datetime] = None
    end_time: Optional[datetime] = None
    elapsed_time: Optional[float] = None

class ETLDecision(BaseModel):
    """Decision on ETL pipeline steps."""
    
    action: Literal["continue", "complete"]
    rationale: str
    next_step: str

class DataAnalysis(BaseModel):
    """Data analysis results."""
    
    analysis: str
    recommendations: str
    transformations_needed: List[str]

class GoalElaboration(BaseModel):
    """AI elaboration of ETL pipeline goal into actionable steps."""
    
    original_goal: str
    elaborated_goal: str
    reasoning: str
    execution_steps: List[Dict[str, str]]
    success_criteria: List[str]
    estimated_complexity: str
    recommended_approach: str

class ExecutionStep(BaseModel):
    """Individual execution step in the ETL pipeline."""
    
    step_id: str
    step_name: str
    description: str
    rationale: str
    dependencies: List[str]
    expected_outcome: str
    success_metrics: List[str]
    estimated_duration: str

class TimeoutError(Exception):
    """Custom timeout exception."""
    pass

def safe_compare(value1, operator, value2):
    """Safe comparison function that handles type conversion and natural language operators."""
    try:
        # Convert values to appropriate types
        if isinstance(value1, str) and value1.replace('.', '').replace('-', '').isdigit():
            value1 = float(value1)
        if isinstance(value2, str) and value2.replace('.', '').replace('-', '').isdigit():
            value2 = float(value2)
        
        # Handle natural language operators
        if operator in ['greater than', '>', 'gt']:
            return value1 > value2
        elif operator in ['less than', '<', 'lt']:
            return value1 < value2
        elif operator in ['greater than or equal', '>=', 'gte']:
            return value1 >= value2
        elif operator in ['less than or equal', '<=', 'lte']:
            return value1 <= value2
        elif operator in ['equal to', '==', 'eq']:
            return value1 == value2
        elif operator in ['not equal to', '!=', 'ne']:
            return value1 != value2
        else:
            # Fallback to direct comparison
            return eval(f"{value1} {operator} {value2}")
    except (ValueError, TypeError, AttributeError):
        # If comparison fails, return False for safety
        return False

def timeout_handler(signum, frame):
    """Signal handler for timeout."""
    raise TimeoutError("Operation timed out")

def with_timeout(timeout_seconds):
    """Decorator to add timeout to functions."""
    def decorator(func):
        def wrapper(*args, **kwargs):
            # Set up signal handler for timeout
            old_handler = signal.signal(signal.SIGALRM, timeout_handler)
            signal.alarm(timeout_seconds)
            
            try:
                result = func(*args, **kwargs)
                return result
            except TimeoutError:
                raise TimeoutError(f"Function {func.__name__} timed out after {timeout_seconds} seconds")
            finally:
                # Restore old signal handler
                signal.alarm(0)
                signal.signal(signal.SIGALRM, old_handler)
        return wrapper
    return decorator

class ETLPipeline:
    """Main ETL Pipeline class."""
    
    def __init__(self, custom_model=None, force_refresh_metadata=False, 
                 raw_csv_dir=None, tmp_csv_dir=None, final_csv_dir=None, input_metadata_dir=None,
                 data_scripts_dir=None, logs_dir=None, enable_goal_elaboration=False, timeout_seconds=300, 
                 generate_scripts=False, metadata_only=False, temperature=0.4, file_pattern=None):
        self.model_name = get_best_model(custom_model)
        self.llm = ChatOpenAI(
            model=self.model_name,
            api_key=LM_STUDIO_API_KEY,
            base_url=LM_STUDIO_URL,
            temperature=temperature,  # Configurable temperature for more focused responses
        )
        self.console = Console()
        self.processed_files = []
        self.data_quality_report = {}
        self.transformation_log = []
        self.anomaly_report = {}
        self.clustering_results = {}
        self.force_refresh_metadata = force_refresh_metadata
        self.enable_goal_elaboration = enable_goal_elaboration
        self.timeout_seconds = timeout_seconds
        self.generate_scripts = generate_scripts
        self.metadata_only = metadata_only
        self.file_pattern = file_pattern
        
        # Set directory paths (use provided or defaults)
        self.raw_csv_dir = Path(raw_csv_dir) if raw_csv_dir else RAW_CSV_DIR
        self.tmp_csv_dir = Path(tmp_csv_dir) if tmp_csv_dir else TMP_CSV_DIR
        self.final_csv_dir = Path(final_csv_dir) if final_csv_dir else FINAL_CSV_DIR
        self.input_metadata_dir = Path(input_metadata_dir) if input_metadata_dir else INPUT_METADATA_DIR
        self.data_scripts_dir = Path(data_scripts_dir) if data_scripts_dir else DATA_SCRIPTS_DIR
        self.logs_dir = Path(logs_dir) if logs_dir else LOGS_DIR
        
        # Ensure directories exist
        self.raw_csv_dir.mkdir(parents=True, exist_ok=True)
        self.tmp_csv_dir.mkdir(parents=True, exist_ok=True)
        self.final_csv_dir.mkdir(parents=True, exist_ok=True)
        self.input_metadata_dir.mkdir(parents=True, exist_ok=True)
        self.logs_dir.mkdir(parents=True, exist_ok=True)
        if self.generate_scripts:
            self.data_scripts_dir.mkdir(parents=True, exist_ok=True)
        
        # Progress tracking
        self.progress_file = self.final_csv_dir / "etl_progress.json"
        self.incremental_reports_dir = self.final_csv_dir / "incremental_reports"
        self.incremental_reports_dir.mkdir(exist_ok=True)
        
        # Run tracking
        self.run_id = str(uuid.uuid4())[:8]  # Short unique run ID
        self.start_time = None
        self.end_time = None
        self.stdout_capture = None
        self.original_stdout = None
        
    def discover_data_files(self, file_pattern: Optional[str] = None) -> List[Path]:
        """Discover CSV and XLSX files in the raw_csv directory, optionally filtered by pattern."""
        if file_pattern:
            # Use glob pattern matching for more flexible filtering
            csv_files = list(self.raw_csv_dir.glob(f"*{file_pattern}*.csv"))
            xlsx_files = list(self.raw_csv_dir.glob(f"*{file_pattern}*.xlsx"))
            all_files = csv_files + xlsx_files
            self.console.print(f"[green]Found {len(csv_files)} CSV files and {len(xlsx_files)} XLSX files matching pattern '{file_pattern}' in {self.raw_csv_dir}[/green]")
        else:
            # Default behavior - all files
            csv_files = list(self.raw_csv_dir.glob("*.csv"))
            xlsx_files = list(self.raw_csv_dir.glob("*.xlsx"))
            all_files = csv_files + xlsx_files
            self.console.print(f"[green]Found {len(csv_files)} CSV files and {len(xlsx_files)} XLSX files to process in {self.raw_csv_dir}[/green]")
        
        return all_files
    
    def start_stdout_capture(self) -> None:
        """Start capturing STDOUT to a log file."""
        self.stdout_capture = io.StringIO()
        self.original_stdout = sys.stdout
        sys.stdout = self.stdout_capture
    
    def stop_stdout_capture(self) -> str:
        """Stop capturing STDOUT and return the captured content."""
        if self.stdout_capture:
            captured_content = self.stdout_capture.getvalue()
            sys.stdout = self.original_stdout
            return captured_content
        return ""
    
    def save_run_log(self, captured_stdout: str) -> None:
        """Save the captured STDOUT to a log file."""
        timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
        log_filename = f"etl_run_{self.run_id}_{timestamp}.log"
        log_file = self.logs_dir / log_filename
        
        with open(log_file, 'w', encoding='utf-8') as f:
            f.write(f"ETL Pipeline Run Log\n")
            f.write(f"Run ID: {self.run_id}\n")
            f.write(f"Start Time: {self.start_time.isoformat() if self.start_time else 'Unknown'}\n")
            f.write(f"End Time: {self.end_time.isoformat() if self.end_time else 'Unknown'}\n")
            f.write(f"Elapsed Time: {self.elapsed_time:.2f} seconds\n" if self.elapsed_time else "Elapsed Time: Unknown\n")
            f.write("=" * 80 + "\n\n")
            f.write(captured_stdout)
        
        self.console.print(f"[blue]Run log saved to: {log_file}[/blue]")
    
    def calculate_elapsed_time(self) -> float:
        """Calculate elapsed time in seconds."""
        if self.start_time and self.end_time:
            return (self.end_time - self.start_time).total_seconds()
        return 0.0
    
    def process_metadata_only(self) -> None:
        """Process all CSV files to generate metadata and AI JSON files only."""
        self.console.print(
            Panel(
                f"[bold blue]Metadata-Only Processing Mode[/bold blue]\n"
                f"Raw Data: {self.raw_csv_dir}\n"
                f"Metadata Output: {self.input_metadata_dir}\n"
                f"Force Refresh: {self.force_refresh_metadata}",
                title="Metadata Processing",
                border_style="blue",
            )
        )
        
        data_files = self.discover_data_files(self.file_pattern)
        
        if not data_files:
            if self.file_pattern:
                self.console.print(f"[red]No CSV or XLSX files found matching pattern '{self.file_pattern}' in raw_csv directory![/red]")
            else:
                self.console.print("[red]No CSV or XLSX files found in raw_csv directory![/red]")
            return
        
        processed_count = 0
        failed_count = 0
        
        for i, file_path in enumerate(data_files, 1):
            self.console.print(f"\n[cyan]Processing {i}/{len(data_files)}: {file_path.name}[/cyan]")
            
            try:
                # Generate metadata
                metadata = self.analyze_file_metadata(file_path, force_refresh=self.force_refresh_metadata)
                
                if 'error' in metadata:
                    self.console.print(f"[red]Failed to process {file_path.name}: {metadata['error']}[/red]")
                    failed_count += 1
                    continue
                
                # Save metadata tables
                self.save_metadata_tables(metadata)
                
                # Create and save LLM data model
                llm_data_model = self.create_llm_data_model(metadata)
                
                if 'error' in llm_data_model:
                    self.console.print(f"[red]Failed to create LLM model for {file_path.name}: {llm_data_model['error']}[/red]")
                    failed_count += 1
                    continue
                
                processed_count += 1
                self.console.print(f"[green]✓ Successfully processed {file_path.name}[/green]")
                
            except Exception as e:
                self.console.print(f"[red]Error processing {file_path.name}: {e}[/red]")
                failed_count += 1
        
        # Summary
        self.console.print(
            Panel(
                f"[bold green]Metadata Processing Complete![/bold green]\n"
                f"Files processed: {processed_count}\n"
                f"Files failed: {failed_count}\n"
                f"Total files: {len(data_files)}\n"
                f"Success rate: {(processed_count/len(data_files)*100):.1f}%",
                title="Processing Summary",
                border_style="green",
            )
        )
    
    def save_progress(self, state: ETLState) -> None:
        """Save current ETL pipeline progress to file."""
        try:
            progress_data = {
                'timestamp': datetime.now().isoformat(),
                'iteration_count': state.iteration_count,
                'current_file': state.current_file,
                'current_file_index': state.current_file_index,
                'processed_files': state.processed_files,
                'csv_files_to_process': state.csv_files_to_process,
                'goal': state.goal,
                'transformation_log': state.transformation_log,
                'data_quality_report': state.data_quality_report,
                'anomaly_report': state.anomaly_report,
                'clustering_results': state.clustering_results,
                'progress_report': state.progress_report,
                'file_metadata': state.file_metadata,
                'llm_data_model': state.llm_data_model
            }
            
            with open(self.progress_file, 'w') as f:
                json.dump(progress_data, f, indent=2, default=str)
            
            self.console.print(f"[blue]Progress saved to {self.progress_file}[/blue]")
            
        except Exception as e:
            self.console.print(f"[red]Error saving progress: {e}[/red]")
    
    def load_progress(self) -> Optional[Dict[str, Any]]:
        """Load ETL pipeline progress from file."""
        try:
            if not self.progress_file.exists():
                return None
            
            with open(self.progress_file, 'r') as f:
                progress_data = json.load(f)
            
            self.console.print(f"[green]Loaded progress from {self.progress_file}[/green]")
            return progress_data
            
        except Exception as e:
            self.console.print(f"[red]Error loading progress: {e}[/red]")
            return None
    
    def save_incremental_report(self, state: ETLState, step_name: str) -> None:
        """Save incremental progress report."""
        try:
            report_data = {
                'timestamp': datetime.now().isoformat(),
                'step_name': step_name,
                'iteration_count': state.iteration_count,
                'current_file': state.current_file,
                'processed_files': state.processed_files,
                'progress_summary': {
                    'total_files': len(state.csv_files_to_process),
                    'processed_count': len(state.processed_files),
                    'current_index': state.current_file_index,
                    'completion_percentage': (len(state.processed_files) / len(state.csv_files_to_process) * 100) if state.csv_files_to_process else 0
                },
                'recent_transformations': state.transformation_log[-10:] if state.transformation_log else [],
                'data_quality_summary': {
                    'files_analyzed': len(state.processed_files),
                    'total_anomalies': sum(1 for report in [state.anomaly_report] if report and 'total_anomalies' in report),
                    'clustering_completed': len(state.clustering_results) > 0 if state.clustering_results else False
                }
            }
            
            report_file = self.incremental_reports_dir / f"report_{step_name}_{datetime.now().strftime('%Y%m%d_%H%M%S')}.json"
            with open(report_file, 'w') as f:
                json.dump(report_data, f, indent=2, default=str)
            
            self.console.print(f"[cyan]Incremental report saved: {report_file.name}[/cyan]")
            
        except Exception as e:
            self.console.print(f"[red]Error saving incremental report: {e}[/red]")
    
    def generate_progress_summary(self, state: ETLState) -> str:
        """Generate a human-readable progress summary."""
        total_files = len(state.csv_files_to_process)
        processed_count = len(state.processed_files)
        completion_pct = (processed_count / total_files * 100) if total_files > 0 else 0
        
        summary = f"""
ETL Pipeline Progress Report
============================
Timestamp: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}
Iteration: {state.iteration_count}/{state.max_iterations}

File Processing Progress:
- Total files to process: {total_files}
- Files processed: {processed_count}
- Current file: {state.current_file or 'None'}
- Completion: {completion_pct:.1f}%

Processed Files:
{chr(10).join(f"  ✓ {file}" for file in state.processed_files)}

Recent Transformations:
{chr(10).join(f"  • {transform}" for transform in state.transformation_log[-5:])}

Data Quality Summary:
- Files analyzed: {processed_count}
- Total transformations applied: {len(state.transformation_log)}
- Anomaly detection completed: {'Yes' if state.anomaly_report else 'No'}
- Clustering completed: {'Yes' if state.clustering_results else 'No'}

Goal: {state.goal}
        """
        return summary.strip()
    
    def analyze_file_metadata(self, file_path: Path, force_refresh: bool = False) -> Dict[str, Any]:
        """Analyze CSV file metadata including structure, data types, and comprehensive statistics.
        
        Args:
            file_path: Path to the CSV file
            force_refresh: If True, always regenerate metadata. If False, use cached metadata if available.
        """
        try:
            # Check if we should use cached metadata
            if not force_refresh:
                cached_metadata = self._load_cached_metadata(file_path)
                if cached_metadata:
                    self.console.print(f"[blue]Using cached metadata for {file_path.name}[/blue]")
                    return cached_metadata
            
            self.console.print(f"[yellow]Generating fresh metadata for {file_path.name}[/yellow]")
            
            # Handle different file types
            if file_path.suffix.lower() == '.xlsx':
                # Read XLSX file
                df = pd.read_excel(file_path, nrows=5)
                df_full = pd.read_excel(file_path)
                separator_used = 'xlsx'
            else:
                # Try different separators for CSV files
                separators = [',', ';', '|', '\t']
                df = None
                separator_used = None
                
                for sep in separators:
                    try:
                        df = pd.read_csv(file_path, sep=sep, nrows=5)
                        if len(df.columns) > 1:
                            separator_used = sep
                            break
                    except:
                        continue
                
                if df is None or len(df.columns) <= 1:
                    # Fallback to default
                    df = pd.read_csv(file_path, nrows=5)
                    separator_used = ','
                
                # Read full file with detected separator
                df_full = pd.read_csv(file_path, sep=separator_used)
            
            # Get numeric columns for detailed statistics
            numeric_cols = df_full.select_dtypes(include=[np.number]).columns.tolist()
            categorical_cols = df_full.select_dtypes(include=['object']).columns.tolist()
            datetime_cols = df_full.select_dtypes(include=['datetime64']).columns.tolist()
            
            # Calculate comprehensive descriptive statistics for numeric columns
            numeric_statistics = {}
            for col in numeric_cols:
                col_data = df_full[col].dropna()
                if len(col_data) > 0:
                    numeric_statistics[col] = {
                        'count': len(col_data),
                        'count_non_null': len(col_data),
                        'count_null': df_full[col].isnull().sum(),
                        'null_percentage': (df_full[col].isnull().sum() / len(df_full)) * 100,
                        'mean': float(col_data.mean()) if len(col_data) > 0 else None,
                        'median': float(col_data.median()) if len(col_data) > 0 else None,
                        'std': float(col_data.std()) if len(col_data) > 1 else None,
                        'variance': float(col_data.var()) if len(col_data) > 1 else None,
                        'min': float(col_data.min()) if len(col_data) > 0 else None,
                        'max': float(col_data.max()) if len(col_data) > 0 else None,
                        'range': float(col_data.max() - col_data.min()) if len(col_data) > 0 else None,
                        'q25': float(col_data.quantile(0.25)) if len(col_data) > 0 else None,
                        'q75': float(col_data.quantile(0.75)) if len(col_data) > 0 else None,
                        'iqr': float(col_data.quantile(0.75) - col_data.quantile(0.25)) if len(col_data) > 0 else None,
                        'skewness': float(col_data.skew()) if len(col_data) > 2 else None,
                        'kurtosis': float(col_data.kurtosis()) if len(col_data) > 3 else None,
                        'unique_values': int(col_data.nunique()),
                        'duplicate_values': int(len(col_data) - col_data.nunique()),
                        'zero_values': int((col_data == 0).sum()),
                        'negative_values': int((col_data < 0).sum()),
                        'positive_values': int((col_data > 0).sum()),
                        'outliers_iqr': self._count_outliers_iqr(col_data),
                        'outliers_zscore': self._count_outliers_zscore(col_data)
                    }
            
            # Calculate statistics for categorical columns
            categorical_statistics = {}
            for col in categorical_cols:
                col_data = df_full[col].dropna()
                if len(col_data) > 0:
                    categorical_statistics[col] = {
                        'count': len(col_data),
                        'count_non_null': len(col_data),
                        'count_null': df_full[col].isnull().sum(),
                        'null_percentage': (df_full[col].isnull().sum() / len(df_full)) * 100,
                        'unique_values': int(col_data.nunique()),
                        'duplicate_values': int(len(col_data) - col_data.nunique()),
                        'most_frequent': str(col_data.mode().iloc[0]) if len(col_data.mode()) > 0 else None,
                        'most_frequent_count': int(col_data.value_counts().iloc[0]) if len(col_data) > 0 else None,
                        'most_frequent_percentage': float((col_data.value_counts().iloc[0] / len(col_data)) * 100) if len(col_data) > 0 else None,
                        'avg_length': float(col_data.astype(str).str.len().mean()) if len(col_data) > 0 else None,
                        'min_length': int(col_data.astype(str).str.len().min()) if len(col_data) > 0 else None,
                        'max_length': int(col_data.astype(str).str.len().max()) if len(col_data) > 0 else None,
                        'empty_strings': int((col_data.astype(str).str.strip() == '').sum()),
                        'whitespace_only': int((col_data.astype(str).str.strip() != col_data.astype(str)).sum())
                    }
            
            # Calculate statistics for datetime columns
            datetime_statistics = {}
            for col in datetime_cols:
                col_data = df_full[col].dropna()
                if len(col_data) > 0:
                    datetime_statistics[col] = {
                        'count': len(col_data),
                        'count_non_null': len(col_data),
                        'count_null': df_full[col].isnull().sum(),
                        'null_percentage': (df_full[col].isnull().sum() / len(df_full)) * 100,
                        'unique_values': int(col_data.nunique()),
                        'duplicate_values': int(len(col_data) - col_data.nunique()),
                        'min_date': str(col_data.min()),
                        'max_date': str(col_data.max()),
                        'date_range_days': int((col_data.max() - col_data.min()).days) if len(col_data) > 0 else None,
                        'most_frequent': str(col_data.mode().iloc[0]) if len(col_data.mode()) > 0 else None,
                        'most_frequent_count': int(col_data.value_counts().iloc[0]) if len(col_data) > 0 else None
                    }
            
            metadata = {
                'file_name': file_path.name,
                'file_size': file_path.stat().st_size,
                'separator': separator_used,
                'shape': df_full.shape,
                'columns': list(df_full.columns),
                'dtypes': df_full.dtypes.to_dict(),
                'null_counts': df_full.isnull().sum().to_dict(),
                'sample_data': df_full.head(3).to_dict(),
                'numeric_columns': numeric_cols,
                'categorical_columns': categorical_cols,
                'datetime_columns': datetime_cols,
                'memory_usage': df_full.memory_usage(deep=True).sum(),
                'duplicate_rows': df_full.duplicated().sum(),
                'numeric_statistics': numeric_statistics,
                'categorical_statistics': categorical_statistics,
                'datetime_statistics': datetime_statistics,
                'data_quality_score': self._calculate_data_quality_score(df_full, numeric_statistics, categorical_statistics),
                'processing_timestamp': datetime.now().isoformat()
            }
            
            # Save the LLM-optimized JSON metadata
            self._save_llm_metadata(file_path, metadata)
            
            return metadata
            
        except Exception as e:
            self.console.print(f"[red]Error analyzing {file_path}: {e}[/red]")
            return {'error': str(e), 'file_name': file_path.name}
    
    def _count_outliers_iqr(self, data: pd.Series) -> int:
        """Count outliers using IQR method."""
        if len(data) < 4:
            return 0
        Q1 = data.quantile(0.25)
        Q3 = data.quantile(0.75)
        IQR = Q3 - Q1
        lower_bound = Q1 - 1.5 * IQR
        upper_bound = Q3 + 1.5 * IQR
        return int(((data < lower_bound) | (data > upper_bound)).sum())
    
    def _count_outliers_zscore(self, data: pd.Series, threshold: float = 3.0) -> int:
        """Count outliers using Z-score method."""
        if len(data) < 2:
            return 0
        z_scores = np.abs((data - data.mean()) / data.std())
        return int((z_scores > threshold).sum())
    
    def _calculate_data_quality_score(self, df: pd.DataFrame, numeric_stats: Dict, categorical_stats: Dict) -> float:
        """Calculate overall data quality score (0-100)."""
        total_score = 0
        total_weight = 0
        
        # Completeness score (40% weight)
        completeness = 1 - (df.isnull().sum().sum() / (len(df) * len(df.columns)))
        total_score += completeness * 40
        total_weight += 40
        
        # Consistency score (30% weight)
        consistency_score = 0
        for col in df.columns:
            if col in numeric_stats:
                # Check for reasonable numeric ranges
                if numeric_stats[col]['std'] is not None and numeric_stats[col]['std'] > 0:
                    consistency_score += 1
            elif col in categorical_stats:
                # Check for reasonable categorical distribution
                if categorical_stats[col]['most_frequent_percentage'] < 90:  # Not too dominated by one value
                    consistency_score += 1
        consistency = consistency_score / len(df.columns) if len(df.columns) > 0 else 0
        total_score += consistency * 30
        total_weight += 30
        
        # Uniqueness score (20% weight)
        uniqueness = 1 - (df.duplicated().sum() / len(df))
        total_score += uniqueness * 20
        total_weight += 20
        
        # Validity score (10% weight)
        validity_score = 0
        for col in df.columns:
            if col in categorical_stats:
                # Check for empty strings and whitespace issues
                if categorical_stats[col]['empty_strings'] == 0 and categorical_stats[col]['whitespace_only'] == 0:
                    validity_score += 1
            else:
                validity_score += 1  # Assume numeric columns are valid
        validity = validity_score / len(df.columns) if len(df.columns) > 0 else 0
        total_score += validity * 10
        total_weight += 10
        
        return round(total_score, 2)
    
    def _save_llm_metadata(self, file_path: Path, metadata: Dict[str, Any]) -> None:
        """Save LLM-optimized metadata as JSON for AI decision-making."""
        try:
            # Create LLM-optimized data model
            llm_model = self.create_llm_data_model(metadata)
            
            # Save to JSON file
            json_file = self.input_metadata_dir / f"{file_path.stem}_llm_model.json"
            with open(json_file, 'w') as f:
                json.dump(llm_model, f, indent=2, default=str)
            
            self.console.print(f"[blue]LLM metadata saved: {json_file.name}[/blue]")
            
        except Exception as e:
            self.console.print(f"[red]Error saving LLM metadata: {e}[/red]")
    
    def _load_cached_metadata(self, file_path: Path) -> Optional[Dict[str, Any]]:
        """Load cached metadata if it exists and is up-to-date."""
        try:
            # Check for LLM model file (most comprehensive metadata)
            llm_model_file = self.input_metadata_dir / f"{file_path.stem}_llm_model.json"
            
            if not llm_model_file.exists():
                return None
            
            # Check if the cached metadata is newer than the source file
            if llm_model_file.stat().st_mtime < file_path.stat().st_mtime:
                self.console.print(f"[yellow]Source file {file_path.name} is newer than cached metadata, will regenerate[/yellow]")
                return None
            
            # Load the LLM model and reconstruct the full metadata
            with open(llm_model_file, 'r') as f:
                llm_model = json.load(f)
            
            # Reconstruct metadata from LLM model
            metadata = {
                'file_name': llm_model['file_info']['name'],
                'file_size': llm_model['file_info']['size_bytes'],
                'separator': llm_model['file_info']['separator'],
                'shape': (llm_model['file_info']['rows'], llm_model['file_info']['columns']),
                'columns': llm_model['data_structure']['column_names'],
                'dtypes': llm_model['data_structure']['column_types'],
                'data_quality_score': llm_model['file_info']['quality_score'],
                'processing_timestamp': llm_model['file_info']['processing_timestamp'],
                'numeric_columns': [col for col in llm_model['data_structure']['column_names'] 
                                  if col in llm_model['numeric_insights']],
                'categorical_columns': [col for col in llm_model['data_structure']['column_names'] 
                                      if col in llm_model['categorical_insights']],
                'datetime_columns': [col for col in llm_model['data_structure']['column_names'] 
                                   if col in llm_model['datetime_insights']],
                'numeric_statistics': self._reconstruct_numeric_stats(llm_model['numeric_insights']),
                'categorical_statistics': self._reconstruct_categorical_stats(llm_model['categorical_insights']),
                'datetime_statistics': self._reconstruct_datetime_stats(llm_model['datetime_insights']),
                'null_counts': self._reconstruct_null_counts(llm_model),
                'memory_usage': llm_model['data_quality']['memory_usage_bytes'],
                'duplicate_rows': llm_model['data_quality']['duplicate_rows']
            }
            
            return metadata
            
        except Exception as e:
            self.console.print(f"[yellow]Error loading cached metadata: {e}[/yellow]")
            return None
    
    def _reconstruct_numeric_stats(self, numeric_insights: Dict) -> Dict[str, Any]:
        """Reconstruct numeric statistics from LLM model."""
        stats = {}
        for col, insights in numeric_insights.items():
            stats[col] = {
                'count': insights['data_quality'].get('count', 0),
                'count_non_null': insights['data_quality'].get('count_non_null', 0),
                'count_null': insights['data_quality'].get('count_null', 0),
                'null_percentage': insights['data_quality']['null_percentage'],
                'mean': insights['distribution']['mean'],
                'median': insights['distribution']['median'],
                'std': insights['distribution']['std'],
                'variance': insights['distribution'].get('variance', None),
                'min': insights['distribution'].get('min', None),
                'max': insights['distribution'].get('max', None),
                'range': insights['distribution']['range'],
                'q25': insights['distribution'].get('q25', None),
                'q75': insights['distribution'].get('q75', None),
                'iqr': insights['distribution']['iqr'],
                'skewness': insights['characteristics'].get('skewness', None),
                'kurtosis': insights['characteristics'].get('kurtosis', None),
                'unique_values': insights['data_quality'].get('unique_values', 0),
                'duplicate_values': insights['data_quality'].get('duplicate_values', 0),
                'zero_values': insights['characteristics'].get('zero_values', 0),
                'negative_values': insights['characteristics'].get('negative_values', 0),
                'positive_values': insights['characteristics'].get('positive_values', 0),
                'outliers_iqr': insights['data_quality'].get('outliers_iqr', 0),
                'outliers_zscore': insights['data_quality'].get('outliers_zscore', 0)
            }
        return stats
    
    def _reconstruct_categorical_stats(self, categorical_insights: Dict) -> Dict[str, Any]:
        """Reconstruct categorical statistics from LLM model."""
        stats = {}
        for col, insights in categorical_insights.items():
            stats[col] = {
                'count': insights['data_quality'].get('count', 0),
                'count_non_null': insights['data_quality'].get('count_non_null', 0),
                'count_null': insights['data_quality'].get('count_null', 0),
                'null_percentage': insights['data_quality']['null_percentage'],
                'unique_values': insights['distribution']['unique_count'],
                'duplicate_values': insights['data_quality'].get('duplicate_values', 0),
                'most_frequent': insights['distribution']['most_frequent'],
                'most_frequent_count': insights['distribution'].get('most_frequent_count', 0),
                'most_frequent_percentage': insights['distribution']['most_frequent_percentage'],
                'avg_length': insights['distribution']['avg_length'],
                'min_length': insights['distribution'].get('min_length', 0),
                'max_length': insights['distribution'].get('max_length', 0),
                'empty_strings': insights['data_quality'].get('empty_strings', 0),
                'whitespace_only': insights['characteristics'].get('whitespace_only', 0)
            }
        return stats
    
    def _reconstruct_datetime_stats(self, datetime_insights: Dict) -> Dict[str, Any]:
        """Reconstruct datetime statistics from LLM model."""
        stats = {}
        for col, insights in datetime_insights.items():
            stats[col] = {
                'count': insights['data_quality'].get('count', 0),
                'count_non_null': insights['data_quality'].get('count_non_null', 0),
                'count_null': insights['data_quality'].get('count_null', 0),
                'null_percentage': insights['data_quality']['null_percentage'],
                'unique_values': insights['data_quality'].get('unique_values', 0),
                'duplicate_values': insights['data_quality'].get('duplicate_values', 0),
                'min_date': insights['temporal_range']['min_date'],
                'max_date': insights['temporal_range']['max_date'],
                'date_range_days': insights['temporal_range']['range_days'],
                'most_frequent': insights['temporal_range'].get('most_frequent', None),
                'most_frequent_count': insights['temporal_range'].get('most_frequent_count', 0)
            }
        return stats
    
    def _reconstruct_null_counts(self, llm_model: Dict) -> Dict[str, int]:
        """Reconstruct null counts from LLM model."""
        null_counts = {}
        
        # Get null counts from numeric insights
        for col, insights in llm_model['numeric_insights'].items():
            null_counts[col] = insights['data_quality'].get('count_null', 0)
        
        # Get null counts from categorical insights
        for col, insights in llm_model['categorical_insights'].items():
            null_counts[col] = insights['data_quality'].get('count_null', 0)
        
        # Get null counts from datetime insights
        for col, insights in llm_model['datetime_insights'].items():
            null_counts[col] = insights['data_quality'].get('count_null', 0)
        
        return null_counts
    
    def elaborate_goal(self, goal: str, csv_files: List[Path]) -> Dict[str, Any]:
        """Use AI to elaborate the goal into actionable steps with reasoning."""
        try:
            # Prepare file information for goal elaboration
            file_info = []
            for file_path in csv_files:
                file_size = file_path.stat().st_size
                file_info.append({
                    'name': file_path.name,
                    'size_mb': round(file_size / (1024 * 1024), 2),
                    'path': str(file_path)
                })
            
            # Create goal elaboration prompt
            prompt = ChatPromptTemplate.from_messages([
                (
                    "system",
                    """You are an expert ETL pipeline architect and data engineer. Your task is to take a high-level goal 
                    and elaborate it into a detailed, actionable execution plan with clear reasoning.
                    
                    Consider the following aspects:
                    - Data discovery and profiling requirements
                    - Data quality assessment and improvement strategies
                    - Transformation and cleaning operations needed
                    - Anomaly detection and outlier handling
                    - Clustering and pattern analysis opportunities
                    - Performance optimization considerations
                    - Success criteria and validation metrics
                    - Risk assessment and mitigation strategies
                    
                    Provide a comprehensive plan that breaks down the goal into logical, sequential steps
                    with clear rationale for each decision."""
                ),
                (
                    "human",
                    """Elaborate this ETL pipeline goal into actionable steps:
                    
                    Original Goal: {goal}
                    
                    Available Data Files:
                    {file_info}
                    
                    Please provide:
                    1. An elaborated version of the goal with more specific details
                    2. Clear reasoning for the approach
                    3. Step-by-step execution plan
                    4. Success criteria for each step
                    5. Estimated complexity and recommended approach
                    
                    Focus on practical, implementable steps that can be executed by the ETL pipeline."""
                ),
            ])
            
            chain = prompt | self.llm.with_structured_output(GoalElaboration)
            result = chain.invoke({
                "goal": goal,
                "file_info": file_info
            })
            
            # Display the goal elaboration
            self.console.print(
                Panel(
                    f"[bold blue]Goal Elaboration[/bold blue]\n\n"
                    f"[yellow]Original Goal:[/yellow] {result.original_goal}\n\n"
                    f"[yellow]Elaborated Goal:[/yellow] {result.elaborated_goal}\n\n"
                    f"[yellow]Reasoning:[/yellow] {result.reasoning}\n\n"
                    f"[yellow]Complexity:[/yellow] {result.estimated_complexity}\n\n"
                    f"[yellow]Approach:[/yellow] {result.recommended_approach}",
                    title="AI Goal Elaboration",
                    border_style="blue",
                )
            )
            
            # Display execution steps
            if result.execution_steps:
                self.console.print("\n[bold green]Execution Plan:[/bold green]")
                for i, step in enumerate(result.execution_steps, 1):
                    self.console.print(f"\n[cyan]Step {i}: {step.get('name', 'Unnamed Step')}[/cyan]")
                    self.console.print(f"  Description: {step.get('description', 'No description')}")
                    self.console.print(f"  Rationale: {step.get('rationale', 'No rationale')}")
                    if step.get('dependencies'):
                        self.console.print(f"  Dependencies: {', '.join(step['dependencies'])}")
                    if step.get('expected_outcome'):
                        self.console.print(f"  Expected Outcome: {step['expected_outcome']}")
            
            # Display success criteria
            if result.success_criteria:
                self.console.print(f"\n[bold green]Success Criteria:[/bold green]")
                for i, criteria in enumerate(result.success_criteria, 1):
                    self.console.print(f"  {i}. {criteria}")
            
            # Save goal elaboration to file
            elaboration_data = {
                'timestamp': datetime.now().isoformat(),
                'original_goal': result.original_goal,
                'elaborated_goal': result.elaborated_goal,
                'reasoning': result.reasoning,
                'execution_steps': result.execution_steps,
                'success_criteria': result.success_criteria,
                'estimated_complexity': result.estimated_complexity,
                'recommended_approach': result.recommended_approach,
                'file_info': file_info
            }
            
            elaboration_file = self.final_csv_dir / "goal_elaboration.json"
            with open(elaboration_file, 'w') as f:
                json.dump(elaboration_data, f, indent=2)
            
            self.console.print(f"\n[green]✅ Goal elaboration saved to: {elaboration_file}[/green]")
            
            return elaboration_data
            
        except Exception as e:
            self.console.print(f"[red]Error elaborating goal: {e}[/red]")
            return {
                'error': str(e),
                'original_goal': goal,
                'elaborated_goal': goal,
                'reasoning': 'Goal elaboration failed due to error',
                'execution_steps': [],
                'success_criteria': ['Complete basic ETL processing'],
                'estimated_complexity': 'Unknown',
                'recommended_approach': 'Standard ETL pipeline execution'
            }
    
    def save_metadata_tables(self, metadata: Dict[str, Any]) -> None:
        """Save metadata as human-readable tables in input_metadata/ folder."""
        try:
            file_name = metadata['file_name'].replace('.csv', '')
            
            # Create summary table
            summary_data = {
                'Metric': [
                    'File Name', 'File Size (bytes)', 'Rows', 'Columns', 'Separator',
                    'Data Quality Score', 'Memory Usage (bytes)', 'Duplicate Rows',
                    'Numeric Columns', 'Categorical Columns', 'Datetime Columns',
                    'Processing Timestamp'
                ],
                'Value': [
                    metadata['file_name'],
                    metadata['file_size'],
                    metadata['shape'][0],
                    metadata['shape'][1],
                    f"'{metadata['separator']}'",
                    f"{metadata['data_quality_score']}/100",
                    metadata['memory_usage'],
                    metadata['duplicate_rows'],
                    len(metadata['numeric_columns']),
                    len(metadata['categorical_columns']),
                    len(metadata['datetime_columns']),
                    metadata['processing_timestamp']
                ]
            }
            
            summary_df = pd.DataFrame(summary_data)
            summary_file = self.input_metadata_dir / f"{file_name}_summary.csv"
            summary_df.to_csv(summary_file, index=False)
            
            # Create numeric statistics table
            if metadata['numeric_statistics']:
                numeric_data = []
                for col, stats in metadata['numeric_statistics'].items():
                    numeric_data.append({
                        'Column': col,
                        'Count': stats['count'],
                        'Non-Null': stats['count_non_null'],
                        'Null': stats['count_null'],
                        'Null %': f"{stats['null_percentage']:.2f}%",
                        'Mean': f"{stats['mean']:.4f}" if stats['mean'] is not None else 'N/A',
                        'Median': f"{stats['median']:.4f}" if stats['median'] is not None else 'N/A',
                        'Std Dev': f"{stats['std']:.4f}" if stats['std'] is not None else 'N/A',
                        'Variance': f"{stats['variance']:.4f}" if stats['variance'] is not None else 'N/A',
                        'Min': f"{stats['min']:.4f}" if stats['min'] is not None else 'N/A',
                        'Max': f"{stats['max']:.4f}" if stats['max'] is not None else 'N/A',
                        'Range': f"{stats['range']:.4f}" if stats['range'] is not None else 'N/A',
                        'Q25': f"{stats['q25']:.4f}" if stats['q25'] is not None else 'N/A',
                        'Q75': f"{stats['q75']:.4f}" if stats['q75'] is not None else 'N/A',
                        'IQR': f"{stats['iqr']:.4f}" if stats['iqr'] is not None else 'N/A',
                        'Skewness': f"{stats['skewness']:.4f}" if stats['skewness'] is not None else 'N/A',
                        'Kurtosis': f"{stats['kurtosis']:.4f}" if stats['kurtosis'] is not None else 'N/A',
                        'Unique Values': stats['unique_values'],
                        'Duplicates': stats['duplicate_values'],
                        'Zero Values': stats['zero_values'],
                        'Negative Values': stats['negative_values'],
                        'Positive Values': stats['positive_values'],
                        'Outliers (IQR)': stats['outliers_iqr'],
                        'Outliers (Z-score)': stats['outliers_zscore']
                    })
                
                numeric_df = pd.DataFrame(numeric_data)
                numeric_file = self.input_metadata_dir / f"{file_name}_numeric_stats.csv"
                numeric_df.to_csv(numeric_file, index=False)
            
            # Create categorical statistics table
            if metadata['categorical_statistics']:
                categorical_data = []
                for col, stats in metadata['categorical_statistics'].items():
                    categorical_data.append({
                        'Column': col,
                        'Count': stats['count'],
                        'Non-Null': stats['count_non_null'],
                        'Null': stats['count_null'],
                        'Null %': f"{stats['null_percentage']:.2f}%",
                        'Unique Values': stats['unique_values'],
                        'Duplicates': stats['duplicate_values'],
                        'Most Frequent': stats['most_frequent'] or 'N/A',
                        'Most Frequent Count': stats['most_frequent_count'],
                        'Most Frequent %': f"{stats['most_frequent_percentage']:.2f}%" if stats['most_frequent_percentage'] is not None else 'N/A',
                        'Avg Length': f"{stats['avg_length']:.2f}" if stats['avg_length'] is not None else 'N/A',
                        'Min Length': stats['min_length'],
                        'Max Length': stats['max_length'],
                        'Empty Strings': stats['empty_strings'],
                        'Whitespace Only': stats['whitespace_only']
                    })
                
                categorical_df = pd.DataFrame(categorical_data)
                categorical_file = self.input_metadata_dir / f"{file_name}_categorical_stats.csv"
                categorical_df.to_csv(categorical_file, index=False)
            
            # Create datetime statistics table
            if metadata['datetime_statistics']:
                datetime_data = []
                for col, stats in metadata['datetime_statistics'].items():
                    datetime_data.append({
                        'Column': col,
                        'Count': stats['count'],
                        'Non-Null': stats['count_non_null'],
                        'Null': stats['count_null'],
                        'Null %': f"{stats['null_percentage']:.2f}%",
                        'Unique Values': stats['unique_values'],
                        'Duplicates': stats['duplicate_values'],
                        'Min Date': stats['min_date'],
                        'Max Date': stats['max_date'],
                        'Date Range (days)': stats['date_range_days'],
                        'Most Frequent': stats['most_frequent'] or 'N/A',
                        'Most Frequent Count': stats['most_frequent_count']
                    })
                
                datetime_df = pd.DataFrame(datetime_data)
                datetime_file = self.input_metadata_dir / f"{file_name}_datetime_stats.csv"
                datetime_df.to_csv(datetime_file, index=False)
            
            # Create column overview table
            column_data = []
            for col in metadata['columns']:
                col_type = 'Numeric' if col in metadata['numeric_columns'] else \
                          'Categorical' if col in metadata['categorical_columns'] else \
                          'Datetime' if col in metadata['datetime_columns'] else 'Unknown'
                
                null_count = metadata['null_counts'].get(col, 0)
                null_pct = (null_count / metadata['shape'][0]) * 100
                
                column_data.append({
                    'Column': col,
                    'Type': col_type,
                    'Data Type': str(metadata['dtypes'].get(col, 'Unknown')),
                    'Null Count': null_count,
                    'Null %': f"{null_pct:.2f}%",
                    'Non-Null Count': metadata['shape'][0] - null_count
                })
            
            column_df = pd.DataFrame(column_data)
            column_file = self.input_metadata_dir / f"{file_name}_column_overview.csv"
            column_df.to_csv(column_file, index=False)
            
            self.console.print(f"[green]Metadata tables saved for {metadata['file_name']}[/green]")
            
        except Exception as e:
            self.console.print(f"[red]Error saving metadata tables: {e}[/red]")
    
    def create_llm_data_model(self, metadata: Dict[str, Any]) -> Dict[str, Any]:
        """Create a structured data model optimized for LLM decision making."""
        try:
            # Create LLM-optimized data model
            llm_model = {
                'file_info': {
                    'name': metadata['file_name'],
                    'size_bytes': metadata['file_size'],
                    'rows': metadata['shape'][0],
                    'columns': metadata['shape'][1],
                    'separator': metadata['separator'],
                    'quality_score': metadata['data_quality_score'],
                    'processing_timestamp': metadata['processing_timestamp']
                },
                'data_structure': {
                    'total_columns': len(metadata['columns']),
                    'numeric_columns': len(metadata['numeric_columns']),
                    'categorical_columns': len(metadata['categorical_columns']),
                    'datetime_columns': len(metadata['datetime_columns']),
                    'column_names': metadata['columns'],
                    'column_types': {col: str(dtype) for col, dtype in metadata['dtypes'].items()}
                },
                'data_quality': {
                    'overall_score': metadata['data_quality_score'],
                    'total_nulls': sum(metadata['null_counts'].values()),
                    'duplicate_rows': metadata['duplicate_rows'],
                    'memory_usage_bytes': metadata['memory_usage'],
                    'null_percentage': (sum(metadata['null_counts'].values()) / (metadata['shape'][0] * metadata['shape'][1])) * 100
                },
                'numeric_insights': {},
                'categorical_insights': {},
                'datetime_insights': {},
                'processing_recommendations': [],
                'anomaly_indicators': {},
                'clustering_potential': {}
            }
            
            # Add numeric insights
            for col, stats in metadata['numeric_statistics'].items():
                llm_model['numeric_insights'][col] = {
                    'distribution': {
                        'mean': stats['mean'],
                        'median': stats['median'],
                        'std': stats['std'],
                        'range': stats['range'],
                        'iqr': stats['iqr']
                    },
                    'data_quality': {
                        'null_percentage': float(stats['null_percentage']),
                        'unique_ratio': int(stats['unique_values']) / int(stats['count']) if safe_compare(stats['count'], 'greater than', 0) else 0,
                        'outlier_ratio': int(stats['outliers_iqr']) / int(stats['count']) if safe_compare(stats['count'], 'greater than', 0) else 0
                    },
                    'characteristics': {
                        'has_negatives': safe_compare(stats['negative_values'], 'greater than', 0),
                        'has_zeros': safe_compare(stats['zero_values'], 'greater than', 0),
                        'is_skewed': safe_compare(abs(stats['skewness']), 'greater than', 1) if stats['skewness'] is not None else False,
                        'is_high_kurtosis': safe_compare(abs(stats['kurtosis']), 'greater than', 3) if stats['kurtosis'] is not None else False
                    }
                }
            
            # Add categorical insights
            for col, stats in metadata['categorical_statistics'].items():
                llm_model['categorical_insights'][col] = {
                    'distribution': {
                        'unique_count': stats['unique_values'],
                        'most_frequent': stats['most_frequent'],
                        'most_frequent_percentage': stats['most_frequent_percentage'],
                        'avg_length': stats['avg_length']
                    },
                    'data_quality': {
                        'null_percentage': float(stats['null_percentage']),
                        'duplicate_ratio': int(stats['duplicate_values']) / int(stats['count']) if safe_compare(stats['count'], 'greater than', 0) else 0,
                        'empty_string_ratio': int(stats['empty_strings']) / int(stats['count']) if safe_compare(stats['count'], 'greater than', 0) else 0
                    },
                    'characteristics': {
                        'is_high_cardinality': safe_compare(stats['unique_values'], 'greater than', metadata['shape'][0] * 0.8),
                        'is_low_cardinality': safe_compare(stats['unique_values'], 'less than', 10),
                        'is_dominated': safe_compare(stats['most_frequent_percentage'], 'greater than', 80) if stats['most_frequent_percentage'] is not None else False,
                        'has_whitespace_issues': safe_compare(stats['whitespace_only'], 'greater than', 0)
                    }
                }
            
            # Add datetime insights
            for col, stats in metadata['datetime_statistics'].items():
                llm_model['datetime_insights'][col] = {
                    'temporal_range': {
                        'min_date': stats['min_date'],
                        'max_date': stats['max_date'],
                        'range_days': stats['date_range_days']
                    },
                    'data_quality': {
                        'null_percentage': float(stats['null_percentage']),
                        'duplicate_ratio': int(stats['duplicate_values']) / int(stats['count']) if safe_compare(stats['count'], 'greater than', 0) else 0
                    },
                    'characteristics': {
                        'is_continuous': safe_compare(stats['date_range_days'], 'greater than', 365) if stats['date_range_days'] is not None else False,
                        'has_duplicates': safe_compare(stats['duplicate_values'], 'greater than', 0)
                    }
                }
            
            # Generate processing recommendations
            recommendations = []
            
            # Data quality recommendations using natural language comparisons
            try:
                if safe_compare(llm_model['data_quality']['null_percentage'], 'greater than', 20):
                    recommendations.append("High null percentage detected - consider imputation strategies")
                
                if safe_compare(llm_model['data_quality']['duplicate_rows'], 'greater than', 0):
                    recommendations.append("Duplicate rows found - consider deduplication")
                
                # Numeric column recommendations
                for col, insights in llm_model['numeric_insights'].items():
                    if safe_compare(insights['data_quality']['outlier_ratio'], 'greater than', 0.1):
                        recommendations.append(f"Column '{col}' has high outlier ratio - consider outlier treatment")
                    if insights['characteristics']['is_skewed']:
                        recommendations.append(f"Column '{col}' is highly skewed - consider transformation")
                
                # Categorical column recommendations
                for col, insights in llm_model['categorical_insights'].items():
                    if insights['characteristics']['is_dominated']:
                        recommendations.append(f"Column '{col}' is dominated by one value - consider if useful for analysis")
                    if safe_compare(insights['data_quality']['empty_string_ratio'], 'greater than', 0.05):
                        recommendations.append(f"Column '{col}' has empty strings - consider cleaning")
            except (ValueError, TypeError, KeyError) as e:
                # If type conversion fails, add a generic recommendation
                recommendations.append("Data quality analysis completed with some type conversion issues")
            
            llm_model['processing_recommendations'] = recommendations
            
            # Anomaly indicators using natural language comparisons
            try:
                llm_model['anomaly_indicators'] = {
                    'high_null_percentage': safe_compare(llm_model['data_quality']['null_percentage'], 'greater than', 20),
                    'many_duplicates': safe_compare(llm_model['data_quality']['duplicate_rows'], 'greater than', llm_model['file_info']['rows'] * 0.1),
                    'low_quality_score': safe_compare(llm_model['data_quality']['overall_score'], 'less than', 70),
                    'high_outlier_columns': sum(1 for insights in llm_model['numeric_insights'].values() 
                                              if safe_compare(insights['data_quality']['outlier_ratio'], 'greater than', 0.1))
                }
            except (ValueError, TypeError, KeyError) as e:
                # Fallback to safe defaults if type conversion fails
                llm_model['anomaly_indicators'] = {
                    'high_null_percentage': False,
                    'many_duplicates': False,
                    'low_quality_score': False,
                    'high_outlier_columns': 0
                }
            
            # Clustering potential assessment using natural language comparisons
            numeric_cols = len(llm_model['numeric_insights'])
            categorical_cols = len(llm_model['categorical_insights'])
            
            try:
                total_rows = int(llm_model['file_info']['rows'])
                recommended_clusters = min(8, max(2, total_rows // 20))
            except (ValueError, TypeError, KeyError):
                recommended_clusters = 3  # Safe default
            
            llm_model['clustering_potential'] = {
                'suitable_for_clustering': safe_compare(numeric_cols, 'greater than or equal', 2),
                'numeric_features_available': numeric_cols,
                'categorical_features_available': categorical_cols,
                'recommended_clusters': recommended_clusters,
                'dimensionality_concerns': safe_compare(numeric_cols, 'greater than', 10)
            }
            
            return llm_model
            
        except Exception as e:
            self.console.print(f"[red]Error creating LLM data model: {e}[/red]")
            return {'error': str(e)}
    
    @with_timeout(30)  # 30 second timeout for script generation
    def generate_data_processing_script(self, file_path: Path, metadata: Dict[str, Any], 
                                      transformations: List[str], anomaly_report: Dict[str, Any], 
                                      clustering_results: Dict[str, Any]) -> str:
        """Generate a complete Python script that reproduces the data processing for a specific file."""
        try:
            file_name = file_path.stem
            script_content = f'''#!/usr/bin/env python3
"""
Auto-generated data processing script for {file_name}.csv
Generated by AI-Powered ETL Pipeline on {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}

This script reproduces the exact data cleaning, transformation, anomaly detection,
and clustering analysis performed on the original file.

Original file: {file_path.name}
Processing timestamp: {datetime.now().isoformat()}
"""

import pandas as pd
import numpy as np
import json
from pathlib import Path
from sklearn.preprocessing import StandardScaler
from sklearn.cluster import KMeans
from sklearn.ensemble import IsolationForest
import warnings
warnings.filterwarnings('ignore')

def main():
    """Main function to reproduce the data processing pipeline."""
    
    # File paths - UPDATE THESE PATHS AS NEEDED
    input_file = Path("{file_path}")
    output_file = Path("processed_{file_name}.csv")
    analysis_file = Path("analysis_{file_name}.json")
    
    print(f"Processing file: {{input_file}}")
    print(f"Output file: {{output_file}}")
    print(f"Analysis file: {{analysis_file}}")
    
    # Read the original data
    try:
        df = pd.read_csv(input_file, sep='{metadata.get('separator', ',')}')
        print(f"Loaded data shape: {{df.shape}}")
    except Exception as e:
        print(f"Error reading file: {{e}}")
        return
    
    # Store original shape for comparison
    original_shape = df.shape
    transformations_applied = []
    
    print("\\n=== DATA CLEANING AND TRANSFORMATION ===")
    
    # 1. Handle missing values
'''
            
            # Add missing value handling based on metadata
            for col in metadata.get('columns', []):
                null_count = metadata.get('null_counts', {}).get(col, 0)
                if null_count > 0:
                    col_type = 'object' if col in metadata.get('categorical_columns', []) else 'numeric'
                    if col_type == 'object':
                        script_content += f'''    # Handle missing values in {col} (categorical)
    if df['{col}'].isnull().sum() > 0:
        df['{col}'] = df['{col}'].fillna('Unknown')
        transformations_applied.append(f"Filled missing values in {col} with 'Unknown'")
        print(f"Filled {{df['{col}'].isnull().sum()}} missing values in {col}")
'''
                    else:
                        script_content += f'''    # Handle missing values in {col} (numeric)
    if df['{col}'].isnull().sum() > 0:
        df['{col}'] = df['{col}'].fillna(df['{col}'].median())
        transformations_applied.append(f"Filled missing values in {col} with median")
        print(f"Filled {{df['{col}'].isnull().sum()}} missing values in {col}")
'''
            
            script_content += '''
    # 2. Standardize column names
    df.columns = df.columns.str.strip().str.lower().str.replace(' ', '_').str.replace('-', '_')
    transformations_applied.append("Standardized column names")
    print("Standardized column names")
    
    # 3. Handle data type conversions
'''
            
            # Add data type conversions
            for col in metadata.get('numeric_columns', []):
                script_content += f'''    # Convert {col} to numeric
    df['{col}'] = pd.to_numeric(df['{col}'], errors='coerce')
    transformations_applied.append(f"Converted {col} to numeric")
    print(f"Converted {col} to numeric")
'''
            
            for col in metadata.get('datetime_columns', []):
                script_content += f'''    # Convert {col} to datetime
    try:
        df['{col}'] = pd.to_datetime(df['{col}'], errors='coerce')
        transformations_applied.append(f"Converted {col} to datetime")
        print(f"Converted {col} to datetime")
    except Exception as e:
        print(f"Could not convert {col} to datetime: {{e}}")
'''
            
            # Add duplicate removal
            if metadata.get('duplicate_rows', 0) > 0:
                script_content += f'''
    # 4. Remove duplicates
    df = df.drop_duplicates()
    transformations_applied.append(f"Removed {metadata['duplicate_rows']} duplicate rows")
    print(f"Removed {metadata['duplicate_rows']} duplicate rows")
'''
            
            # Add outlier handling
            script_content += '''
    # 5. Handle outliers in numeric columns
    numeric_cols = df.select_dtypes(include=[np.number]).columns
    for col in numeric_cols:
        Q1 = df[col].quantile(0.25)
        Q3 = df[col].quantile(0.75)
        IQR = Q3 - Q1
        lower_bound = Q1 - 1.5 * IQR
        upper_bound = Q3 + 1.5 * IQR
        
        outliers = ((df[col] < lower_bound) | (df[col] > upper_bound)).sum()
        if outliers > 0:
            df[col] = df[col].clip(lower=lower_bound, upper=upper_bound)
            transformations_applied.append(f"Capped {outliers} outliers in {col}")
            print(f"Capped {outliers} outliers in {col}")
    
    print(f"\\nData cleaning complete: {original_shape} -> {df.shape}")
    print(f"Transformations applied: {len(transformations_applied)}")
    
    # === ANOMALY DETECTION ===
    print("\\n=== ANOMALY DETECTION ===")
'''
            
            # Add anomaly detection if applicable
            if anomaly_report and 'total_anomalies' in anomaly_report:
                script_content += f'''
    # Perform anomaly detection using Isolation Forest
    numeric_cols_for_anomaly = {anomaly_report.get('numeric_columns_analyzed', [])}
    
    if len(numeric_cols_for_anomaly) >= 2:
        # Prepare data for anomaly detection
        X = df[numeric_cols_for_anomaly].fillna(df[numeric_cols_for_anomaly].median())
        
        # Standardize the data
        scaler = StandardScaler()
        X_scaled = scaler.fit_transform(X)
        
        # Apply Isolation Forest
        iso_forest = IsolationForest(contamination=0.1, random_state=42)
        anomaly_labels = iso_forest.fit_predict(X_scaled)
        
        # Get anomaly indices
        anomaly_indices = np.where(anomaly_labels == -1)[0]
        
        anomaly_report = {{
            'total_anomalies': len(anomaly_indices),
            'anomaly_percentage': (len(anomaly_indices) / len(df)) * 100,
            'anomaly_indices': anomaly_indices.tolist(),
            'numeric_columns_analyzed': numeric_cols_for_anomaly
        }}
        
        print(f"Detected {{len(anomaly_indices)}} anomalies ({{anomaly_report['anomaly_percentage']:.2f}}%)")
    else:
        anomaly_report = {{'message': 'Insufficient numeric columns for anomaly detection'}}
        print("Insufficient numeric columns for anomaly detection")
'''
            else:
                script_content += '''
    anomaly_report = {'message': 'Anomaly detection was not performed'}
    print("Anomaly detection was not performed")
'''
            
            # Add clustering analysis
            script_content += '''
    
    # === CLUSTERING ANALYSIS ===
    print("\\n=== CLUSTERING ANALYSIS ===")
'''
            
            if clustering_results and 'optimal_clusters' in clustering_results:
                script_content += f'''
    # Perform K-means clustering
    numeric_cols_for_clustering = {clustering_results.get('numeric_columns_used', [])}
    
    if len(numeric_cols_for_clustering) >= 2:
        # Prepare data for clustering
        X = df[numeric_cols_for_clustering].fillna(df[numeric_cols_for_clustering].median())
        
        # Standardize the data
        scaler = StandardScaler()
        X_scaled = scaler.fit_transform(X)
        
        # Perform clustering with optimal number of clusters
        optimal_k = {clustering_results.get('optimal_clusters', 3)}
        kmeans = KMeans(n_clusters=optimal_k, random_state=42, n_init=10)
        cluster_labels = kmeans.fit_predict(X_scaled)
        
        # Add cluster labels to dataframe
        df['cluster'] = cluster_labels
        
        # Analyze clusters
        cluster_analysis = {{}}
        for i in range(optimal_k):
            cluster_data = df[df['cluster'] == i]
            cluster_analysis[f'cluster_{{i}}'] = {{
                'size': len(cluster_data),
                'percentage': (len(cluster_data) / len(df)) * 100,
                'mean_values': cluster_data[numeric_cols_for_clustering].mean().to_dict()
            }}
        
        clustering_results = {{
            'optimal_clusters': optimal_k,
            'cluster_labels': cluster_labels.tolist(),
            'cluster_analysis': cluster_analysis,
            'numeric_columns_used': numeric_cols_for_clustering,
            'inertia': kmeans.inertia_
        }}
        
        print(f"Clustering completed with {{optimal_k}} clusters")
        for i in range(optimal_k):
            cluster_info = cluster_analysis[f'cluster_{{i}}']
            print(f"  Cluster {{i}}: {{cluster_info['size']}} samples ({{cluster_info['percentage']:.1f}}%)")
    else:
        clustering_results = {{'message': 'Insufficient numeric columns for clustering'}}
        print("Insufficient numeric columns for clustering")
'''
            else:
                script_content += '''
    clustering_results = {'message': 'Clustering analysis was not performed'}
    print("Clustering analysis was not performed")
'''
            
            # Add final output and summary
            script_content += f'''
    
    # === SAVE RESULTS ===
    print("\\n=== SAVING RESULTS ===")
    
    # Save processed data
    df.to_csv(output_file, index=False)
    print(f"Processed data saved to: {{output_file}}")
    
    # Save analysis results
    analysis_data = {{
        'file_metadata': {json.dumps(metadata, indent=8, default=str)},
        'transformations_applied': transformations_applied,
        'anomaly_report': anomaly_report,
        'clustering_results': clustering_results,
        'processing_timestamp': '{datetime.now().isoformat()}',
        'original_shape': original_shape,
        'final_shape': df.shape
    }}
    
    with open(analysis_file, 'w') as f:
        json.dump(analysis_data, f, indent=2, default=str)
    
    print(f"Analysis results saved to: {{analysis_file}}")
    
    # Print summary
    print("\\n=== PROCESSING SUMMARY ===")
    print(f"Original data shape: {{original_shape}}")
    print(f"Final data shape: {{df.shape}}")
    print(f"Transformations applied: {{len(transformations_applied)}}")
    print(f"Anomalies detected: {{anomaly_report.get('total_anomalies', 0)}}")
    print(f"Clusters created: {{clustering_results.get('optimal_clusters', 0)}}")
    print("\\nProcessing complete!")

if __name__ == "__main__":
    main()
'''
            
            return script_content
            
        except Exception as e:
            self.console.print(f"[red]Error generating script: {e}[/red]")
            return f"# Error generating script: {e}"
    
    @with_timeout(60)  # 1 minute timeout for script generation
    def save_processing_script(self, file_path: Path, metadata: Dict[str, Any], 
                             transformations: List[str], anomaly_report: Dict[str, Any], 
                             clustering_results: Dict[str, Any]) -> None:
        """Save the generated processing script to the data_scripts directory."""
        try:
            if not self.generate_scripts:
                return
            
            file_name = file_path.stem
            script_content = self.generate_data_processing_script(
                file_path, metadata, transformations, anomaly_report, clustering_results
            )
            
            script_file = self.data_scripts_dir / f"{file_name}.process.py"
            with open(script_file, 'w') as f:
                f.write(script_content)
            
            # Make the script executable
            script_file.chmod(0o755)
            
            self.console.print(f"[green]Processing script saved: {script_file.name}[/green]")
            
        except Exception as e:
            self.console.print(f"[red]Error saving processing script: {e}[/red]")
    
    @with_timeout(300)  # 5 minute timeout
    def clean_and_transform_data(self, file_path: Path, metadata: Dict[str, Any]) -> pd.DataFrame:
        """Clean and transform data based on AI recommendations."""
        try:
            self.console.print(f"[yellow]Starting data cleaning for {file_path.name} (timeout: 5 minutes)[/yellow]")
            
            # Read the file based on type
            if file_path.suffix.lower() == '.xlsx':
                df = pd.read_excel(file_path)
            else:
                df = pd.read_csv(file_path, sep=metadata.get('separator', ','))
            
            original_shape = df.shape
            transformations = []
            
            # 1. Handle missing values
            for col in df.columns:
                if df[col].isnull().sum() > 0:
                    if df[col].dtype in ['object']:
                        df[col] = df[col].fillna('Unknown')
                        transformations.append(f"Filled missing values in {col} with 'Unknown'")
                    else:
                        df[col] = df[col].fillna(df[col].median())
                        transformations.append(f"Filled missing values in {col} with median")
            
            # 2. Standardize column names
            df.columns = df.columns.str.strip().str.lower().str.replace(' ', '_').str.replace('-', '_')
            transformations.append("Standardized column names")
            
            # 3. Handle data type conversions
            for col in df.columns:
                if col in metadata.get('numeric_columns', []):
                    # Try to convert to numeric, handling common issues
                    df[col] = pd.to_numeric(df[col], errors='coerce')
                    transformations.append(f"Converted {col} to numeric")
                elif 'date' in col.lower() or 'time' in col.lower():
                    try:
                        df[col] = pd.to_datetime(df[col], errors='coerce')
                        transformations.append(f"Converted {col} to datetime")
                    except:
                        pass
            
            # 4. Remove duplicates
            duplicate_rows = int(metadata.get('duplicate_rows', 0))
            if duplicate_rows > 0:
                df = df.drop_duplicates()
                transformations.append(f"Removed {duplicate_rows} duplicate rows")
            
            # 5. Handle outliers in numeric columns
            numeric_cols = df.select_dtypes(include=[np.number]).columns
            for col in numeric_cols:
                Q1 = df[col].quantile(0.25)
                Q3 = df[col].quantile(0.75)
                IQR = Q3 - Q1
                lower_bound = Q1 - 1.5 * IQR
                upper_bound = Q3 + 1.5 * IQR
                
                outliers = ((df[col] < lower_bound) | (df[col] > upper_bound)).sum()
                if outliers > 0:
                    # Cap outliers instead of removing them
                    df[col] = df[col].clip(lower=lower_bound, upper=upper_bound)
                    transformations.append(f"Capped {outliers} outliers in {col}")
            
            # Save cleaned data to tmp directory
            file_name = metadata.get('file_name', file_path.name)
            tmp_file = self.tmp_csv_dir / f"cleaned_{file_name}"
            df.to_csv(tmp_file, index=False)
            
            self.transformation_log.extend(transformations)
            
            self.console.print(f"[green]Cleaned data: {original_shape} -> {df.shape}[/green]")
            return df
            
        except Exception as e:
            self.console.print(f"[red]Error cleaning data: {e}[/red]")
            return pd.DataFrame()
    
    @with_timeout(180)  # 3 minute timeout
    def detect_anomalies(self, df: pd.DataFrame, metadata: Dict[str, Any]) -> Dict[str, Any]:
        """Detect anomalies in the dataset using Isolation Forest."""
        try:
            self.console.print(f"[yellow]Starting anomaly detection (timeout: 3 minutes)[/yellow]")
            
            numeric_cols = df.select_dtypes(include=[np.number]).columns.tolist()
            
            if len(numeric_cols) < 2:
                return {'message': 'Insufficient numeric columns for anomaly detection'}
            
            # Prepare data for anomaly detection
            X = df[numeric_cols].fillna(df[numeric_cols].median())
            
            # Standardize the data
            scaler = StandardScaler()
            X_scaled = scaler.fit_transform(X)
            
            # Apply Isolation Forest
            iso_forest = IsolationForest(contamination=0.1, random_state=42)
            anomaly_labels = iso_forest.fit_predict(X_scaled)
            
            # Get anomaly indices
            anomaly_indices = np.where(anomaly_labels == -1)[0]
            
            anomaly_report = {
                'total_anomalies': len(anomaly_indices),
                'anomaly_percentage': (len(anomaly_indices) / len(df)) * 100,
                'anomaly_indices': anomaly_indices.tolist(),
                'anomaly_data': df.iloc[anomaly_indices].to_dict() if len(anomaly_indices) > 0 else {},
                'numeric_columns_analyzed': numeric_cols
            }
            
            self.console.print(f"[yellow]Detected {len(anomaly_indices)} anomalies ({anomaly_report['anomaly_percentage']:.2f}%)[/yellow]")
            return anomaly_report
            
        except Exception as e:
            self.console.print(f"[red]Error in anomaly detection: {e}[/red]")
            return {'error': str(e)}
    
    @with_timeout(240)  # 4 minute timeout
    def perform_clustering(self, df: pd.DataFrame, metadata: Dict[str, Any]) -> Dict[str, Any]:
        """Perform K-means clustering on the dataset."""
        try:
            self.console.print(f"[yellow]Starting clustering analysis (timeout: 4 minutes)[/yellow]")
            
            numeric_cols = df.select_dtypes(include=[np.number]).columns.tolist()
            
            if len(numeric_cols) < 2:
                return {'message': 'Insufficient numeric columns for clustering'}
            
            # Prepare data for clustering
            X = df[numeric_cols].fillna(df[numeric_cols].median())
            
            # Standardize the data
            scaler = StandardScaler()
            X_scaled = scaler.fit_transform(X)
            
            # Determine optimal number of clusters (elbow method)
            max_clusters = min(8, len(df) // 10)  # Reasonable upper limit
            if max_clusters < 2:
                max_clusters = 2
            
            inertias = []
            K_range = range(2, max_clusters + 1)
            
            for k in K_range:
                kmeans = KMeans(n_clusters=k, random_state=42, n_init=10)
                kmeans.fit(X_scaled)
                inertias.append(kmeans.inertia_)
            
            # Choose optimal k (simple elbow detection)
            optimal_k = 3  # Default
            if len(inertias) > 1:
                # Find the elbow point
                diffs = np.diff(inertias)
                if len(diffs) > 0:
                    optimal_k = K_range[np.argmin(diffs) + 1]
            
            # Perform final clustering
            kmeans = KMeans(n_clusters=optimal_k, random_state=42, n_init=10)
            cluster_labels = kmeans.fit_predict(X_scaled)
            
            # Add cluster labels to dataframe
            df['cluster'] = cluster_labels
            
            # Analyze clusters
            cluster_analysis = {}
            for i in range(optimal_k):
                cluster_data = df[df['cluster'] == i]
                cluster_analysis[f'cluster_{i}'] = {
                    'size': len(cluster_data),
                    'percentage': (len(cluster_data) / len(df)) * 100,
                    'mean_values': cluster_data[numeric_cols].mean().to_dict()
                }
            
            clustering_results = {
                'optimal_clusters': optimal_k,
                'cluster_labels': cluster_labels.tolist(),
                'cluster_analysis': cluster_analysis,
                'numeric_columns_used': numeric_cols,
                'inertia': kmeans.inertia_
            }
            
            self.console.print(f"[blue]Clustering completed with {optimal_k} clusters[/blue]")
            return clustering_results
            
        except Exception as e:
            self.console.print(f"[red]Error in clustering: {e}[/red]")
            return {'error': str(e)}
    
    def create_etl_graph(self):
        """Create the ETL pipeline graph using LangGraph."""
        
        builder = StateGraph(ETLState)
        
        def decide_etl_action(state: ETLState) -> Dict:
            """Decide the next ETL action using AI with better termination logic."""
            # Increment iteration count
            new_iteration_count = state.iteration_count + 1
            
            # Check for termination conditions
            if new_iteration_count >= state.max_iterations:
                self.console.print(f"[red]Maximum iterations ({state.max_iterations}) reached. Forcing completion.[/red]")
                return {
                    "action": "complete",
                    "iteration_count": new_iteration_count,
                    "error": f"Maximum iterations ({state.max_iterations}) reached"
                }
            
            # Check if all files are processed
            if state.current_file_index >= len(state.csv_files_to_process):
                self.console.print("[green]All files processed. Completing pipeline.[/green]")
                return {
                    "action": "complete",
                    "iteration_count": new_iteration_count
                }
            
            # Check if we have too many failed files
            if len(state.failed_files) > len(state.csv_files_to_process) * 0.5:  # More than 50% failed
                self.console.print(f"[red]Too many failed files ({len(state.failed_files)}/{len(state.csv_files_to_process)}). Completing pipeline.[/red]")
                return {
                    "action": "complete",
                    "iteration_count": new_iteration_count,
                    "error": f"Too many failed files: {len(state.failed_files)}/{len(state.csv_files_to_process)}"
                }
            
            # Save progress before making decision
            self.save_progress(state)
            self.save_incremental_report(state, "decision_phase")
            
            self.console.print(
                Panel(
                    f"[bold blue]ETL Pipeline Status\n"
                    f"Iteration: {new_iteration_count}/{state.max_iterations}\n"
                    f"Processed Files: {len(state.processed_files)}/{len(state.csv_files_to_process)}\n"
                    f"Current File: {state.current_file}\n"
                    f"Goal: {state.goal}",
                    title="ETL Decision Phase",
                    border_style="blue",
                )
            )
            
            prompt = ChatPromptTemplate.from_messages([
                (
                    "system",
                    """You are an ETL pipeline coordinator. Decide whether to continue processing files or complete the pipeline.
                    
                    IMPORTANT: You are on iteration {iteration_count} of {max_iterations}. Be decisive to avoid infinite loops.
                    
                    Choose 'continue' if:
                    - There are more files to process (current index < total files)
                    - Current file needs processing and hasn't been processed yet
                    
                    Choose 'complete' if:
                    - All files have been processed
                    - You've been running for many iterations without progress
                    - The pipeline goals have been substantially achieved
                    
                    Be conservative - if in doubt, choose 'complete' to avoid infinite loops."""
                ),
                (
                    "human",
                    """ETL Pipeline Status:
                    Iteration: {iteration_count}/{max_iterations}
                    Goal: {goal}
                    Total Files: {total_files}
                    Processed Files: {processed_files}
                    Current File Index: {current_file_index}
                    Current File: {current_file}
                    Recent Transformations: {transformation_log}
                    
                    What should be the next action? Be decisive to avoid infinite loops."""
                ),
            ])
            
            # Add timeout protection for decision making
            try:
                self.console.print("[yellow]Starting AI decision making with timeout protection...[/yellow]")
                
                # Prepare decision data
                decision_data = {
                    "iteration_count": new_iteration_count,
                    "max_iterations": state.max_iterations,
                    "goal": state.goal,
                    "total_files": len(state.csv_files_to_process),
                    "processed_files": state.processed_files,
                    "current_file_index": state.current_file_index,
                    "current_file": state.current_file,
                    "transformation_log": state.transformation_log[-3:] if state.transformation_log else []
                }
                
                # Log the decision data being sent to AI with timestamp
                import json
                from datetime import datetime
                decision_str = json.dumps(decision_data, indent=2, default=str)
                timestamp = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
                self.console.print(f"[blue][{timestamp}] Decision data being sent to AI (length: {len(decision_str)} characters):[/blue]")
                self.console.print(f"[blue]{decision_str}[/blue]")
                
                chain = prompt | self.llm.with_structured_output(ETLDecision)
                
                # Use timeout decorator for the decision making
                @with_timeout(60)  # 1 minute timeout for decision making
                def run_decision():
                    return chain.invoke(decision_data)
                
                result = run_decision()
                timestamp = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
                self.console.print(f"[green][{timestamp}] AI decision making completed successfully[/green]")
                
            except TimeoutError as e:
                timestamp = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
                self.console.print(f"[red][{timestamp}] AI decision making timed out: {e}[/red]")
                raise e  # Re-raise to stop the pipeline
            except Exception as e:
                timestamp = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
                self.console.print(f"[red][{timestamp}] AI decision making failed: {e}[/red]")
                raise e  # Re-raise to stop the pipeline
            
            self.console.print(
                Panel(
                    f"[bold cyan]Goal:[/bold cyan] {state.goal}\n\n"
                    f"[yellow]Decision:[/yellow] {result.action}\n"
                    f"[yellow]Rationale:[/yellow] {result.rationale}\n"
                    f"[yellow]Next Step:[/yellow] {result.next_step}",
                    title="ETL Decision Result",
                    border_style="blue",
                )
            )
            
            return {
                "action": result.action,
                "iteration_count": new_iteration_count
            }
        
        def analyze_data_with_ai(state: ETLState) -> Dict:
            """Use AI to analyze data and recommend transformations."""
            # Set current file if not set
            if not state.current_file and state.current_file_index < len(state.csv_files_to_process):
                current_file = state.csv_files_to_process[state.current_file_index]
                return {"current_file": current_file}
            
            if not state.current_file:
                return {"error": "No current file to analyze"}
            
            file_path = self.raw_csv_dir / state.current_file
            metadata = self.analyze_file_metadata(file_path, force_refresh=self.force_refresh_metadata)
            
            if 'error' in metadata:
                return {"error": metadata['error']}
            
            # Save metadata tables for human review
            self.save_metadata_tables(metadata)
            
            # Create LLM-optimized data model
            llm_data_model = self.create_llm_data_model(metadata)
            
            # Check if LLM data model creation failed
            if 'error' in llm_data_model:
                self.console.print(f"[red]Failed to create LLM data model: {llm_data_model['error']}[/red]")
                return {"error": f"LLM data model creation failed: {llm_data_model['error']}"}
            
            # Save progress after analysis
            self.save_incremental_report(state, "data_analysis")
            
            self.console.print(
                Panel(
                    f"[bold yellow]Analyzing: {state.current_file}\n"
                    f"Goal: {state.goal}\n"
                    f"Shape: {metadata['shape']}\n"
                    f"Quality Score: {metadata['data_quality_score']}/100\n"
                    f"Numeric Columns: {len(metadata['numeric_columns'])}\n"
                    f"Categorical Columns: {len(metadata['categorical_columns'])}\n"
                    f"Separator: '{metadata['separator']}'",
                    title="Enhanced Data Analysis",
                    border_style="yellow",
                )
            )
            
            # Use AI to analyze the data with enhanced metadata
            prompt = ChatPromptTemplate.from_messages([
                (
                    "system",
                    """You are an advanced data quality expert analyzing CSV data through a structured JSON metadata model.

                    JSON METADATA STRUCTURE:
                    The data is provided in a structured JSON format with these key sections:
                    
                    1. FILE_INFO: Basic file properties (name, size, rows, columns, quality_score)
                    2. DATA_STRUCTURE: Column counts by type (numeric, categorical, datetime) and column names/types
                    3. DATA_QUALITY: Overall quality metrics (score, null_percentage, duplicate_rows, memory_usage)
                    4. NUMERIC_INSIGHTS: Per-column analysis for numeric data including:
                       - distribution: mean, median, std, range, iqr
                       - data_quality: null_percentage, unique_ratio, outlier_ratio
                       - characteristics: has_negatives, has_zeros, is_skewed, is_high_kurtosis
                    5. CATEGORICAL_INSIGHTS: Per-column analysis for text data including:
                       - distribution: unique_count, most_frequent, most_frequent_percentage, avg_length
                       - data_quality: null_percentage, duplicate_ratio, empty_string_ratio
                       - characteristics: is_high_cardinality, is_low_cardinality, is_dominated, has_whitespace_issues
                    6. PROCESSING_RECOMMENDATIONS: Pre-generated suggestions based on data quality analysis
                    7. ANOMALY_INDICATORS: Boolean flags for data quality issues (high_null_percentage, many_duplicates, etc.)
                    8. CLUSTERING_POTENTIAL: Assessment of suitability for clustering analysis
                    
                    ANALYSIS FOCUS:
                    - Examine statistical patterns and data quality issues
                    - Prioritize transformations based on severity and impact
                    - Consider downstream use cases and data integrity
                    - Provide specific, actionable recommendations with clear rationale
                    - Focus on the most critical issues first
                    
                    Be precise and data-driven in your analysis."""
                ),
                (
                    "human",
                    """Analyze this data file with comprehensive metadata:
                    
                    File Info: {file_info}
                    Data Structure: {data_structure}
                    Data Quality: {data_quality}
                    Numeric Insights: {numeric_insights}
                    Categorical Insights: {categorical_insights}
                    Processing Recommendations: {processing_recommendations}
                    Anomaly Indicators: {anomaly_indicators}
                    Clustering Potential: {clustering_potential}
                    
                    What specific transformations and processing steps are needed?"""
                ),
            ])
            
            # Add timeout protection for AI analysis
            try:
                self.console.print("[yellow]Starting AI analysis with timeout protection...[/yellow]")
                
                # Prepare minimal data for AI analysis (severe context window limits)
                ai_input_data = {
                    "file_info": {
                        "name": llm_data_model['file_info']['name'],
                        "rows": llm_data_model['file_info']['rows'],
                        "columns": llm_data_model['file_info']['columns'],
                        "quality_score": llm_data_model['file_info']['quality_score']
                    },
                    "data_structure": {
                        "numeric_columns": llm_data_model['data_structure']['numeric_columns'],
                        "categorical_columns": llm_data_model['data_structure']['categorical_columns'],
                        "datetime_columns": llm_data_model['data_structure']['datetime_columns']
                    },
                    "data_quality": {
                        "overall_score": llm_data_model['data_quality']['overall_score'],
                        "null_percentage": llm_data_model['data_quality']['null_percentage'],
                        "duplicate_rows": llm_data_model['data_quality']['duplicate_rows']
                    },
                    "processing_recommendations": llm_data_model['processing_recommendations'][:3],  # Limit to 3 recommendations
                    "anomaly_indicators": llm_data_model['anomaly_indicators'],
                    "clustering_potential": {
                        "suitable_for_clustering": llm_data_model['clustering_potential']['suitable_for_clustering'],
                        "numeric_features_available": llm_data_model['clustering_potential']['numeric_features_available']
                    }
                }
                
                # Limit numeric insights to just 2 key columns with minimal data
                numeric_insights_limited = {}
                for i, (col, insights) in enumerate(llm_data_model['numeric_insights'].items()):
                    if i >= 2:  # Limit to 2 numeric columns
                        break
                    numeric_insights_limited[col] = {
                        'mean': insights['distribution'].get('mean'),
                        'std': insights['distribution'].get('std'),
                        'null_percentage': insights['data_quality']['null_percentage'],
                        'outlier_ratio': insights['data_quality']['outlier_ratio']
                    }
                ai_input_data["numeric_insights"] = numeric_insights_limited
                
                # Limit categorical insights to just 2 key columns with minimal data
                categorical_insights_limited = {}
                for i, (col, insights) in enumerate(llm_data_model['categorical_insights'].items()):
                    if i >= 2:  # Limit to 2 categorical columns
                        break
                    categorical_insights_limited[col] = {
                        'unique_count': insights['distribution']['unique_count'],
                        'null_percentage': insights['data_quality']['null_percentage'],
                        'is_high_cardinality': insights['characteristics']['is_high_cardinality']
                    }
                ai_input_data["categorical_insights"] = categorical_insights_limited
                
                # Log the data being sent to AI with timestamp and token estimation
                import json
                from datetime import datetime
                ai_input_str = json.dumps(ai_input_data, indent=2, default=str)
                # Rough token estimation: 1 token ≈ 4 characters for English text
                estimated_tokens = len(ai_input_str) // 4
                timestamp = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
                self.console.print(f"[blue][{timestamp}] Data being sent to AI (length: {len(ai_input_str)} characters, ~{estimated_tokens} tokens):[/blue]")
                self.console.print(f"[blue]{ai_input_str[:1000]}{'...' if len(ai_input_str) > 1000 else ''}[/blue]")
                
                # Warn if approaching context limit
                if estimated_tokens > 3000:
                    self.console.print(f"[red][{timestamp}] WARNING: Estimated tokens ({estimated_tokens}) may exceed context window![/red]")
                elif estimated_tokens > 2000:
                    self.console.print(f"[yellow][{timestamp}] WARNING: Estimated tokens ({estimated_tokens}) is high, may cause issues[/yellow]")
                
                chain = prompt | self.llm.with_structured_output(DataAnalysis)
                
                # Use timeout decorator for the AI analysis
                @with_timeout(120)  # 2 minute timeout for AI analysis
                def run_ai_analysis():
                    return chain.invoke(ai_input_data)
                
                result = run_ai_analysis()
                timestamp = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
                self.console.print(f"[green][{timestamp}] AI analysis completed successfully[/green]")
                
            except TimeoutError as e:
                timestamp = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
                self.console.print(f"[red][{timestamp}] AI analysis timed out: {e}[/red]")
                raise e  # Re-raise to stop the pipeline
            except Exception as e:
                timestamp = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
                self.console.print(f"[red][{timestamp}] AI analysis failed: {e}[/red]")
                # Log more details about the error
                if "JSON" in str(e) or "validation error" in str(e):
                    self.console.print(f"[red][{timestamp}] This appears to be a JSON parsing/validation error. The LLM response may be malformed.[/red]")
                raise e  # Re-raise to stop the pipeline
            
            self.console.print(
                Panel(
                    f"[bold cyan]Goal:[/bold cyan] {state.goal}\n\n"
                    f"[yellow]Analysis:[/yellow] {result.analysis}\n\n"
                    f"[yellow]Recommendations:[/yellow] {result.recommendations}\n\n"
                    f"[yellow]Transformations:[/yellow] {', '.join(result.transformations_needed)}",
                    title="AI Enhanced Data Analysis",
                    border_style="yellow",
                )
            )
            
            return {
                "file_metadata": metadata,
                "llm_data_model": llm_data_model,
                "data_quality_report": {
                    "analysis": result.analysis,
                    "recommendations": result.recommendations,
                    "transformations_needed": result.transformations_needed
                }
            }
        
        def process_file(state: ETLState) -> Dict:
            """Process the current file through the ETL pipeline with timeout handling."""
            if not state.current_file:
                return {"error": "No current file to process"}
            
            file_path = self.raw_csv_dir / state.current_file
            metadata = state.file_metadata
            
            self.console.print(
                Panel(
                    f"[bold green]Processing: {state.current_file}[/bold green]\n"
                    f"Goal: {state.goal}\n"
                    f"Timeout: {state.timeout_seconds} seconds",
                    title="ETL Processing",
                    border_style="green",
                )
            )
            
            try:
                # 1. Clean and transform data with timeout
                try:
                    df_cleaned = self.clean_and_transform_data(file_path, metadata)
                except TimeoutError as e:
                    self.console.print(f"[red]Data cleaning timed out for {state.current_file}: {e}[/red]")
                    return {
                        "error": f"Data cleaning timed out: {e}",
                        "current_file": "",
                        "current_file_index": state.current_file_index + 1,
                        "failed_files": state.failed_files + [state.current_file]
                    }
                
                if df_cleaned.empty:
                    return {"error": "Failed to clean data"}
                
                # 2. Detect anomalies with timeout
                try:
                    anomaly_report = self.detect_anomalies(df_cleaned, metadata)
                except TimeoutError as e:
                    self.console.print(f"[yellow]Anomaly detection timed out for {state.current_file}, continuing...[/yellow]")
                    anomaly_report = {'error': f'Anomaly detection timed out: {e}'}
                
                # 3. Perform clustering with timeout
                try:
                    clustering_results = self.perform_clustering(df_cleaned, metadata)
                except TimeoutError as e:
                    self.console.print(f"[yellow]Clustering timed out for {state.current_file}, continuing...[/yellow]")
                    clustering_results = {'error': f'Clustering timed out: {e}'}
                
                # 4. Save final processed data
                file_name = metadata.get('file_name', state.current_file)
                final_file = self.final_csv_dir / f"processed_{file_name}"
                df_cleaned.to_csv(final_file, index=False)
                
                # 5. Save analysis results
                analysis_file = self.final_csv_dir / f"analysis_{file_name.replace('.csv', '.json')}"
                analysis_data = {
                    'file_metadata': metadata,
                    'data_quality_report': state.data_quality_report,
                    'transformation_log': self.transformation_log,
                    'anomaly_report': anomaly_report,
                    'clustering_results': clustering_results,
                    'processing_timestamp': datetime.now().isoformat()
                }
                
                with open(analysis_file, 'w') as f:
                    json.dump(analysis_data, f, indent=2, default=str)
                
                # 6. Generate and save processing script (with timeout protection)
                try:
                    self.save_processing_script(
                        file_path, metadata, self.transformation_log, 
                        anomaly_report, clustering_results
                    )
                except TimeoutError as e:
                    self.console.print(f"[yellow]Script generation timed out for {state.current_file}: {e}[/yellow]")
                    # Continue processing even if script generation times out
                except Exception as e:
                    self.console.print(f"[yellow]Script generation failed for {state.current_file}: {e}[/yellow]")
                    # Continue processing even if script generation fails
                
                # 7. Move to next file
                new_file_index = state.current_file_index + 1
                next_file = ""
                if new_file_index < len(state.csv_files_to_process):
                    next_file = state.csv_files_to_process[new_file_index]
                
                # 8. Save progress after processing
                self.save_incremental_report(state, "file_processed")
                
                self.console.print(f"[green]Successfully processed {state.current_file}[/green]")
                
                return {
                    "processed_files": state.processed_files + [state.current_file],
                    "anomaly_report": anomaly_report,
                    "clustering_results": clustering_results,
                    "current_file": next_file,
                    "current_file_index": new_file_index
                }
                
            except Exception as e:
                self.console.print(f"[red]Error processing {state.current_file}: {e}[/red]")
                # Move to next file even on error to avoid getting stuck
                new_file_index = state.current_file_index + 1
                next_file = ""
                if new_file_index < len(state.csv_files_to_process):
                    next_file = state.csv_files_to_process[new_file_index]
                
                return {
                    "error": str(e),
                    "current_file": next_file,
                    "current_file_index": new_file_index
                }
        
        def finalize_pipeline(state: ETLState) -> Dict:
            """Finalize the ETL pipeline and generate summary."""
            self.console.print(
                Panel(
                    f"[bold purple]ETL Pipeline Complete![/bold purple]\n"
                    f"[bold cyan]Goal Achieved:[/bold cyan] {state.goal}",
                    title="Pipeline Finalization",
                    border_style="purple",
                )
            )
            
            # Generate comprehensive final summary
            progress_summary = self.generate_progress_summary(state)
            
            final_summary = f"""
ETL Pipeline Final Summary
==========================
{progress_summary}

Data Quality Improvements:
- Standardized column names
- Handled missing values
- Removed duplicates
- Capped outliers

Anomaly Detection:
- Applied Isolation Forest algorithm
- Identified potential data quality issues

Clustering Analysis:
- Performed K-means clustering
- Identified data patterns and groupings

Output Files:
- Cleaned data: {self.final_csv_dir}
- Analysis reports: {self.final_csv_dir}
- Progress reports: {self.incremental_reports_dir}
- Transformation logs: Available in analysis files

Pipeline completed at {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}
Total iterations: {state.iteration_count}
            """
            
            # Save final summary
            summary_file = self.final_csv_dir / "pipeline_summary.txt"
            with open(summary_file, 'w') as f:
                f.write(final_summary)
            
            # Save final progress report
            self.save_incremental_report(state, "pipeline_complete")
            
            # Save final progress state
            self.save_progress(state)
            
            self.console.print(Panel(final_summary, title="Final Summary", border_style="purple"))
            
            return {"final_summary": final_summary}
        
        # Add nodes to the graph
        builder.add_node("decide_etl_action", decide_etl_action)
        builder.add_node("analyze_data_with_ai", analyze_data_with_ai)
        builder.add_node("process_file", process_file)
        builder.add_node("finalize_pipeline", finalize_pipeline)
        
        # Add edges
        builder.add_edge(START, "decide_etl_action")
        builder.add_conditional_edges(
            "decide_etl_action",
            lambda state, config: state.action,
            {"continue": "analyze_data_with_ai", "complete": "finalize_pipeline"},
        )
        builder.add_edge("analyze_data_with_ai", "process_file")
        builder.add_edge("process_file", "decide_etl_action")
        builder.add_edge("finalize_pipeline", END)
        
        return builder.compile()
    
    def run_pipeline(self, goal: str = "Process all CSV files through ETL pipeline", resume: bool = True):
        """Run the complete ETL pipeline with progress saving and resumption capability."""
        # Start timing and logging
        self.start_time = datetime.now()
        # self.start_stdout_capture()  # Disabled to preserve colored output
        
        # Handle metadata-only mode
        if self.metadata_only:
            try:
                self.process_metadata_only()
                # Calculate elapsed time and save logs for metadata-only mode
                self.end_time = datetime.now()
                self.elapsed_time = self.calculate_elapsed_time()
                # captured_stdout = self.stop_stdout_capture()  # Disabled to preserve colored output
                # self.save_run_log(captured_stdout)  # Disabled to preserve colored output
                self.console.print(f"[blue]Run ID: {self.run_id}[/blue]")
                self.console.print(f"[blue]Total elapsed time: {self.elapsed_time:.2f} seconds[/blue]")
                return
            except Exception as e:
                # Calculate elapsed time and save logs even on failure
                self.end_time = datetime.now()
                self.elapsed_time = self.calculate_elapsed_time()
                # captured_stdout = self.stop_stdout_capture()  # Disabled to preserve colored output
                # self.save_run_log(captured_stdout)  # Disabled to preserve colored output
                self.console.print(f"[red]Metadata processing failed: {e}[/red]")
                self.console.print(f"[blue]Run ID: {self.run_id}[/blue]")
                self.console.print(f"[blue]Elapsed time before failure: {self.elapsed_time:.2f} seconds[/blue]")
                return
        
        # Build initialization panel text
        panel_text = f"[bold purple]AI-Powered ETL Pipeline[/bold purple]\n"
        panel_text += f"Run ID: {self.run_id}\n"
        panel_text += f"Goal: {goal}\n"
        panel_text += f"Raw Data: {self.raw_csv_dir}\n"
        panel_text += f"Temporary: {self.tmp_csv_dir}\n"
        panel_text += f"Final Output: {self.final_csv_dir}\n"
        panel_text += f"Metadata: {self.input_metadata_dir}\n"
        panel_text += f"Logs: {self.logs_dir}\n"
        
        if self.file_pattern:
            panel_text += f"File Pattern: {self.file_pattern}\n"
            panel_text += "[yellow]✓ File filtering enabled[/yellow]\n"
        
        if self.generate_scripts:
            panel_text += f"Scripts: {self.data_scripts_dir}\n"
            panel_text += "[green]✓ Script generation enabled[/green]"
        
        self.console.print(
            Panel(
                panel_text,
                title="ETL Pipeline Initialization",
                border_style="purple",
            )
        )
        
        # Discover data files
        data_files = self.discover_data_files(self.file_pattern)
        
        if not data_files:
            if self.file_pattern:
                self.console.print(f"[red]No CSV or XLSX files found matching pattern '{self.file_pattern}' in raw_csv directory![/red]")
            else:
                self.console.print("[red]No CSV or XLSX files found in raw_csv directory![/red]")
            return
        
        data_file_names = [f.name for f in data_files]
        
        # Try to load existing progress if resume is enabled
        progress_data = None
        if resume:
            progress_data = self.load_progress()
        
        # Elaborate goal if enabled and not resuming
        goal_elaboration = {}
        if self.enable_goal_elaboration and not progress_data:
            self.console.print("\n[bold blue]🎯 Goal Elaboration Enabled[/bold blue]")
            goal_elaboration = self.elaborate_goal(goal, data_files)
        
        # Create and run the ETL graph
        etl_graph = self.create_etl_graph()
        
        # Initialize state
        if progress_data:
            # Resume from saved progress
            self.console.print("[green]Resuming from saved progress...[/green]")
            initial_state = ETLState(
                goal=progress_data.get('goal', goal),
                current_file=progress_data.get('current_file', ''),
                current_file_index=progress_data.get('current_file_index', 0),
                processed_files=progress_data.get('processed_files', []),
                csv_files_to_process=progress_data.get('csv_files_to_process', data_file_names),
                transformation_log=progress_data.get('transformation_log', []),
                data_quality_report=progress_data.get('data_quality_report', {}),
                anomaly_report=progress_data.get('anomaly_report', {}),
                clustering_results=progress_data.get('clustering_results', {}),
                file_metadata=progress_data.get('file_metadata', {}),
                llm_data_model=progress_data.get('llm_data_model', {}),
                iteration_count=progress_data.get('iteration_count', 0),
                goal_elaboration=progress_data.get('goal_elaboration', {}),
                execution_plan=progress_data.get('execution_plan', []),
                run_id=self.run_id,
                start_time=self.start_time
            )
        else:
            # Start fresh
            initial_state = ETLState(
                goal=goal,
                current_file=data_file_names[0] if data_file_names else "",
                current_file_index=0,
                processed_files=[],
                csv_files_to_process=data_file_names,
                goal_elaboration=goal_elaboration,
                execution_plan=goal_elaboration.get('execution_steps', []),
                timeout_seconds=self.timeout_seconds,
                run_id=self.run_id,
                start_time=self.start_time
            )
        
        # Run the pipeline with recursion limit handling
        try:
            # Set recursion limit in config
            config = {"recursion_limit": initial_state.max_iterations}
            result = etl_graph.invoke(initial_state, config=config)
            
            # Calculate elapsed time and save logs
            self.end_time = datetime.now()
            self.elapsed_time = self.calculate_elapsed_time()
            # captured_stdout = self.stop_stdout_capture()  # Disabled to preserve colored output
            # self.save_run_log(captured_stdout)  # Disabled to preserve colored output
            
            self.console.print(f"[green]ETL Pipeline completed successfully![/green]")
            self.console.print(f"[blue]Run ID: {self.run_id}[/blue]")
            self.console.print(f"[blue]Total elapsed time: {self.elapsed_time:.2f} seconds[/blue]")
            return result
        except Exception as e:
            # Calculate elapsed time and save logs even on failure
            self.end_time = datetime.now()
            self.elapsed_time = self.calculate_elapsed_time()
            # captured_stdout = self.stop_stdout_capture()  # Disabled to preserve colored output
            # self.save_run_log(captured_stdout)  # Disabled to preserve colored output
            
            self.console.print(f"[red]ETL Pipeline failed: {e}[/red]")
            self.console.print(f"[blue]Run ID: {self.run_id}[/blue]")
            self.console.print(f"[blue]Elapsed time before failure: {self.elapsed_time:.2f} seconds[/blue]")
            
            # Save final progress even on failure
            if hasattr(self, 'save_progress'):
                try:
                    # Create a final state with current progress
                    final_state = ETLState(
                        goal=initial_state.goal,
                        current_file=initial_state.current_file,
                        current_file_index=initial_state.current_file_index,
                        processed_files=initial_state.processed_files,
                        csv_files_to_process=initial_state.csv_files_to_process,
                        transformation_log=initial_state.transformation_log,
                        data_quality_report=initial_state.data_quality_report,
                        anomaly_report=initial_state.anomaly_report,
                        clustering_results=initial_state.clustering_results,
                        iteration_count=initial_state.iteration_count,
                        run_id=self.run_id,
                        start_time=self.start_time,
                        end_time=self.end_time,
                        elapsed_time=self.elapsed_time,
                        error=str(e)
                    )
                    self.save_progress(final_state)
                    self.save_incremental_report(final_state, "pipeline_failed")
                except:
                    pass
            
            return None

def main():
    """Main function to run the ETL pipeline."""
    parser = argparse.ArgumentParser(description="AI-Powered ETL Pipeline")
    parser.add_argument(
        "--model",
        default='openai/gpt-oss-20b',
        help="Specific model name to use (overrides auto-discovery)"
    )
    parser.add_argument(
        "--goal",
        default="Process all CSV files through ETL pipeline with data cleaning, transformation, anomaly detection, and clustering",
        help="ETL pipeline goal"
    )
    parser.add_argument(
        "--lm-studio-url",
        default="http://localhost:1234/v1",
        help="LM Studio server URL"
    )
    parser.add_argument(
        "--force-refresh-metadata",
        action="store_true",
        help="Force regeneration of metadata even if cached versions exist"
    )
    parser.add_argument(
        "--raw-csv-dir",
        default=None,
        help=f"Directory containing raw CSV files (default: {DEFAULT_RAW_CSV_DIR})"
    )
    parser.add_argument(
        "--tmp-csv-dir",
        default=None,
        help=f"Directory for temporary processed files (default: {DEFAULT_TMP_CSV_DIR})"
    )
    parser.add_argument(
        "--final-csv-dir",
        default=None,
        help=f"Directory for final output files (default: {DEFAULT_FINAL_CSV_DIR})"
    )
    parser.add_argument(
        "--input-metadata-dir",
        default=None,
        help=f"Directory for metadata files (default: {DEFAULT_INPUT_METADATA_DIR})"
    )
    parser.add_argument(
        "--enable-goal-elaboration",
        action="store_true",
        help="Enable AI-powered goal elaboration with reasoning and execution planning"
    )
    parser.add_argument(
        "--no-resume",
        action="store_true",
        help="Disable automatic resumption from saved progress (start fresh)"
    )
    parser.add_argument(
        "--max-iterations",
        type=int,
        default=50,
        help="Maximum number of iterations before forcing completion (default: 50)"
    )
    parser.add_argument(
        "--timeout-seconds",
        type=int,
        default=300,
        help="Timeout in seconds for individual file processing operations (default: 300)"
    )
    parser.add_argument(
        "--generate-scripts",
        action="store_true",
        help="Generate Python scripts for each file's data processing (saved to data_scripts/ directory)"
    )
    parser.add_argument(
        "--data-scripts-dir",
        default=None,
        help=f"Directory for generated processing scripts (default: {DEFAULT_DATA_SCRIPTS_DIR})"
    )
    parser.add_argument(
        "--logs-dir",
        default=None,
        help=f"Directory for run logs (default: {DEFAULT_LOGS_DIR})"
    )
    parser.add_argument(
        "--metadata-only",
        action="store_true",
        help="Only generate metadata files and AI JSON models (skip full ETL processing)"
    )
    parser.add_argument(
        "--temperature",
        type=float,
        default=0.3,
        help="LLM temperature for more focused responses (default: 0.3, range: 0.0-1.0)"
    )
    parser.add_argument(
        "--file-pattern",
        type=str,
        default=None,
        help="Filter files by pattern (e.g., 'inventory' to process only files containing 'inventory' in the name)"
    )
    
    args = parser.parse_args()
    
    # Validate temperature
    if not 0.0 <= args.temperature <= 2.0:
        console.print(f"[red]Error: Temperature must be between 0.0 and 2.0, got {args.temperature}[/red]")
        sys.exit(1)
    
    # Update global configuration if custom URL provided
    if args.lm_studio_url != "http://localhost:1234/v1":
        globals()['LM_STUDIO_URL'] = args.lm_studio_url
        console.print(f"[blue]Using custom LM Studio URL: {args.lm_studio_url}[/blue]")
    
    # Create and run the ETL pipeline
    pipeline = ETLPipeline(
        custom_model=args.model, 
        force_refresh_metadata=args.force_refresh_metadata,
        raw_csv_dir=args.raw_csv_dir,
        tmp_csv_dir=args.tmp_csv_dir,
        final_csv_dir=args.final_csv_dir,
        input_metadata_dir=args.input_metadata_dir,
        data_scripts_dir=args.data_scripts_dir,
        logs_dir=args.logs_dir,
        enable_goal_elaboration=args.enable_goal_elaboration,
        timeout_seconds=args.timeout_seconds,
        generate_scripts=args.generate_scripts,
        metadata_only=args.metadata_only,
        temperature=args.temperature,
        file_pattern=args.file_pattern
    )
    
    # Set max iterations
    pipeline.max_iterations = args.max_iterations
    
    result = pipeline.run_pipeline(
        goal=args.goal,
        resume=not args.no_resume
    )
    
    if args.metadata_only:
        console.print("[green]Metadata processing completed![/green]")
    elif result:
        console.print("[green]ETL Pipeline execution completed![/green]")
    else:
        console.print("[red]ETL Pipeline execution failed![/red]")
        sys.exit(1)

if __name__ == "__main__":
    main()
