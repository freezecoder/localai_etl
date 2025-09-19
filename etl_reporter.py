#!/usr/bin/env python3
"""
ETL Pipeline HTML Reporter with Jinja2 Templates
Generates a comprehensive HTML dashboard for ETL pipeline results
Inspired by MultiQC but tailored for ETL data processing results
"""

import os
import json
import pandas as pd
import numpy as np
from pathlib import Path
from datetime import datetime
from typing import Dict, List, Any, Optional
import argparse
from rich.console import Console
from rich.panel import Panel
import base64
import io
import matplotlib.pyplot as plt
import seaborn as sns
from matplotlib.backends.backend_agg import FigureCanvasAgg
from jinja2 import Environment, FileSystemLoader, Template

class ETLReporter:
    """Generate comprehensive HTML reports for ETL pipeline results using Jinja2 templates."""
    
    def __init__(self, final_csv_dir: Path, output_file: str = "templates/etl_report.html", 
                 title: str = "ETL Pipeline Report", description: str = "Comprehensive analysis of ETL pipeline results", 
                 version: str = "1.0.0"):
        self.final_csv_dir = Path(final_csv_dir)
        self.output_file = Path(output_file)
        self.title = title
        self.description = description
        self.version = version
        self.console = Console()
        self.report_data = {}
        self.general_stats = {}
        
        # Set up Jinja2 environment
        self.jinja_env = Environment(
            loader=FileSystemLoader(Path(__file__).parent),
            autoescape=True
        )
        
        # Add custom filters
        self.jinja_env.filters['format_number'] = lambda x: f"{x:,}" if isinstance(x, (int, float)) else str(x)
        
    def discover_analysis_files(self) -> List[Path]:
        """Discover all analysis JSON files in the final_csv directory."""
        analysis_files = list(self.final_csv_dir.glob("analysis_*.json"))
        self.console.print(f"[green]Found {len(analysis_files)} analysis files[/green]")
        return analysis_files
    
    def discover_metadata_files(self) -> List[Path]:
        """Discover all JSON metadata files in the input_metadata directory."""
        metadata_dir = Path(__file__).parent / "input_metadata"
        if not metadata_dir.exists():
            self.console.print(f"[yellow]Warning: {metadata_dir} not found[/yellow]")
            return []
        
        metadata_files = list(metadata_dir.glob("*_llm_model.json"))
        self.console.print(f"[green]Found {len(metadata_files)} metadata files[/green]")
        return metadata_files
    
    def load_metadata_file(self, metadata_file: Path) -> Dict[str, Any]:
        """Load and parse a JSON metadata file."""
        try:
            with open(metadata_file, 'r') as f:
                data = json.load(f)
            return data
        except Exception as e:
            self.console.print(f"[red]Error loading {metadata_file}: {e}[/red]")
            return {}
    
    def load_analysis_data(self, analysis_file: Path) -> Dict[str, Any]:
        """Load and parse analysis data from JSON file."""
        try:
            with open(analysis_file, 'r') as f:
                data = json.load(f)
            
            # Extract file name from analysis filename
            file_name = analysis_file.stem.replace('analysis_', '')
            
            return {
                'file_name': file_name,
                'analysis_file': str(analysis_file),
                'data': data,
                'metadata': data.get('file_metadata', {}),
                'data_quality': data.get('data_quality_report', {}),
                'anomaly_report': data.get('anomaly_report', {}),
                'clustering_results': data.get('clustering_results', {}),
                'transformation_log': data.get('transformation_log', []),
                'processing_timestamp': data.get('processing_timestamp', '')
            }
        except Exception as e:
            self.console.print(f"[red]Error loading {analysis_file}: {e}[/red]")
            return {}
    
    def generate_summary_statistics(self, analysis_data_list: List[Dict]) -> Dict[str, Any]:
        """Generate summary statistics across all processed files."""
        if not analysis_data_list:
            return {}
        
        total_files = len(analysis_data_list)
        total_rows = sum(data['metadata'].get('shape', [0, 0])[0] for data in analysis_data_list)
        total_columns = sum(data['metadata'].get('shape', [0, 0])[1] for data in analysis_data_list)
        
        # Data quality statistics
        quality_scores = [data['metadata'].get('data_quality_score', 0) for data in analysis_data_list]
        avg_quality = np.mean(quality_scores) if quality_scores else 0
        
        # Anomaly statistics
        total_anomalies = sum(data['anomaly_report'].get('total_anomalies', 0) for data in analysis_data_list)
        
        # Clustering statistics
        clustering_completed = sum(1 for data in analysis_data_list 
                                 if data['clustering_results'].get('optimal_clusters', 0) > 0)
        
        # Transformation statistics
        total_transformations = sum(len(data['transformation_log']) for data in analysis_data_list)
        
        return {
            'total_files_processed': total_files,
            'total_rows': total_rows,
            'total_columns': total_columns,
            'average_quality_score': round(avg_quality, 2),
            'total_anomalies_detected': total_anomalies,
            'files_with_clustering': clustering_completed,
            'total_transformations': total_transformations,
            'processing_timestamp': datetime.now().isoformat()
        }
    
    def generate_column_type_summary(self, analysis_data_list: List[Dict]) -> Dict[str, Any]:
        """Generate column type summary statistics across all files."""
        if not analysis_data_list:
            return {}
        
        column_type_counts = {
            'numeric': 0,
            'categorical': 0,
            'datetime': 0,
            'unknown': 0
        }
        
        column_type_details = {
            'numeric': [],
            'categorical': [],
            'datetime': [],
            'unknown': []
        }
        
        # Collect column information from all files
        for data in analysis_data_list:
            file_name = data['file_name']
            metadata = data['metadata']
            
            # Count by type
            column_type_counts['numeric'] += len(metadata.get('numeric_columns', []))
            column_type_counts['categorical'] += len(metadata.get('categorical_columns', []))
            column_type_counts['datetime'] += len(metadata.get('datetime_columns', []))
            
            # Add details for each type
            for col in metadata.get('numeric_columns', []):
                column_type_details['numeric'].append({
                    'file': file_name,
                    'column': col,
                    'type': 'Numeric'
                })
            
            for col in metadata.get('categorical_columns', []):
                column_type_details['categorical'].append({
                    'file': file_name,
                    'column': col,
                    'type': 'Categorical'
                })
            
            for col in metadata.get('datetime_columns', []):
                column_type_details['datetime'].append({
                    'file': file_name,
                    'column': col,
                    'type': 'Datetime'
                })
        
        return {
            'counts': column_type_counts,
            'details': column_type_details
        }
    
    def prepare_metadata_sections(self, metadata_files: List[Path]) -> Dict[str, Any]:
        """Prepare metadata sections for each file based on JSON structure."""
        metadata_sections = {}
        
        for metadata_file in metadata_files:
            file_name = metadata_file.stem.replace('_llm_model', '')
            metadata_data = self.load_metadata_file(metadata_file)
            
            if not metadata_data:
                continue
            
            # Create sections based on JSON structure
            sections = {}
            
            # File Info Section
            if 'file_info' in metadata_data:
                sections['file_info'] = {
                    'title': 'File Information',
                    'data': metadata_data['file_info']
                }
            
            # Data Structure Section
            if 'data_structure' in metadata_data:
                sections['data_structure'] = {
                    'title': 'Data Structure',
                    'data': metadata_data['data_structure']
                }
            
            # Data Quality Section
            if 'data_quality' in metadata_data:
                sections['data_quality'] = {
                    'title': 'Data Quality',
                    'data': metadata_data['data_quality']
                }
            
            # Numeric Insights Section
            if 'numeric_insights' in metadata_data and metadata_data['numeric_insights']:
                sections['numeric_insights'] = {
                    'title': 'Numeric Column Insights',
                    'data': metadata_data['numeric_insights']
                }
            
            # Categorical Insights Section
            if 'categorical_insights' in metadata_data and metadata_data['categorical_insights']:
                sections['categorical_insights'] = {
                    'title': 'Categorical Column Insights',
                    'data': metadata_data['categorical_insights']
                }
            
            # Datetime Insights Section
            if 'datetime_insights' in metadata_data and metadata_data['datetime_insights']:
                sections['datetime_insights'] = {
                    'title': 'Datetime Column Insights',
                    'data': metadata_data['datetime_insights']
                }
            
            # Anomaly Indicators Section
            if 'anomaly_indicators' in metadata_data and metadata_data['anomaly_indicators']:
                sections['anomaly_indicators'] = {
                    'title': 'Anomaly Indicators',
                    'data': metadata_data['anomaly_indicators']
                }
            
            # Clustering Potential Section
            if 'clustering_potential' in metadata_data and metadata_data['clustering_potential']:
                sections['clustering_potential'] = {
                    'title': 'Clustering Potential',
                    'data': metadata_data['clustering_potential']
                }
            
            metadata_sections[file_name] = sections
        
        return metadata_sections
    
    def prepare_chart_data_for_tables(self, analysis_data_list: List[Dict]) -> Dict[str, Any]:
        """Prepare chart data in tabular format for interactive tables."""
        chart_data = {
            'quality_scores': [],
            'file_sizes': [],
            'anomaly_results': []
        }
        
        for data in analysis_data_list:
            file_name = data['file_name']
            metadata = data['metadata']
            anomaly_report = data['anomaly_report']
            
            # Data Quality Scores
            quality_score = metadata.get('data_quality_score', 0)
            chart_data['quality_scores'].append({
                'file_name': file_name,
                'quality_score': round(quality_score, 1),
                'rows': metadata.get('shape', [0, 0])[0],
                'columns': metadata.get('shape', [0, 0])[1]
            })
            
            # File Sizes
            file_size_kb = metadata.get('file_size_kb', 0)
            chart_data['file_sizes'].append({
                'file_name': file_name,
                'size_kb': round(file_size_kb, 1),
                'size_mb': round(file_size_kb / 1024, 2),
                'rows': metadata.get('shape', [0, 0])[0]
            })
            
            # Anomaly Results
            total_anomalies = anomaly_report.get('total_anomalies', 0)
            anomaly_percentage = anomaly_report.get('anomaly_percentage', 0)
            chart_data['anomaly_results'].append({
                'file_name': file_name,
                'anomaly_count': total_anomalies,
                'anomaly_percentage': round(anomaly_percentage, 2),
                'total_rows': metadata.get('shape', [0, 0])[0]
            })
        
        # Sort by quality score (descending)
        chart_data['quality_scores'].sort(key=lambda x: x['quality_score'], reverse=True)
        
        # Sort by file size (descending)
        chart_data['file_sizes'].sort(key=lambda x: x['size_kb'], reverse=True)
        
        # Sort by anomaly percentage (descending)
        chart_data['anomaly_results'].sort(key=lambda x: x['anomaly_percentage'], reverse=True)
        
        return chart_data
    
    def prepare_transformations_summary(self, analysis_data_list: List[Dict]) -> Dict[str, Any]:
        """Prepare transformations summary with concise descriptions."""
        transformations_summary = {
            'total_transformations': 0,
            'transformation_types': {},
            'file_transformations': []
        }
        
        for data in analysis_data_list:
            file_name = data['file_name']
            transformation_log = data.get('transformation_log', [])
            
            file_transforms = {
                'file_name': file_name,
                'count': len(transformation_log),
                'transformations': []
            }
            
            for transform in transformation_log:
                # Handle both string and dictionary formats
                if isinstance(transform, str):
                    transform_type = 'Data Processing'
                    transform_description = transform
                    timestamp = 'Unknown'
                else:
                    transform_type = transform.get('type', 'Unknown')
                    transform_description = transform.get('description', 'No description')
                    timestamp = transform.get('timestamp', 'Unknown')
                
                # Count transformation types
                if transform_type not in transformations_summary['transformation_types']:
                    transformations_summary['transformation_types'][transform_type] = 0
                transformations_summary['transformation_types'][transform_type] += 1
                
                # Add to file transformations
                file_transforms['transformations'].append({
                    'type': transform_type,
                    'description': transform_description,
                    'timestamp': timestamp
                })
            
            transformations_summary['total_transformations'] += len(transformation_log)
            transformations_summary['file_transformations'].append(file_transforms)
        
        # Sort transformation types by count (descending)
        transformations_summary['transformation_types'] = dict(
            sorted(transformations_summary['transformation_types'].items(), 
                   key=lambda x: x[1], reverse=True)
        )
        
        return transformations_summary
    
    def create_data_quality_chart(self, analysis_data_list: List[Dict]) -> str:
        """Create a data quality score chart."""
        try:
            fig, ax = plt.subplots(figsize=(10, 6))
            
            file_names = [data['file_name'] for data in analysis_data_list]
            quality_scores = [data['metadata'].get('data_quality_score', 0) for data in analysis_data_list]
            
            bars = ax.bar(range(len(file_names)), quality_scores, 
                         color=['#2E8B57' if score >= 80 else '#FFD700' if score >= 60 else '#DC143C' 
                               for score in quality_scores])
            
            ax.set_xlabel('Files')
            ax.set_ylabel('Data Quality Score')
            ax.set_title('Data Quality Scores by File')
            ax.set_xticks(range(len(file_names)))
            ax.set_xticklabels([name.replace('.csv', '') for name in file_names], rotation=45, ha='right')
            ax.set_ylim(0, 100)
            ax.grid(True, alpha=0.3)
            
            # Add value labels on bars
            for bar, score in zip(bars, quality_scores):
                height = bar.get_height()
                ax.text(bar.get_x() + bar.get_width()/2., height + 1,
                       f'{score:.1f}', ha='center', va='bottom')
            
            plt.tight_layout()
            
            # Convert to base64 string
            buffer = io.BytesIO()
            plt.savefig(buffer, format='png', dpi=150, bbox_inches='tight')
            buffer.seek(0)
            image_base64 = base64.b64encode(buffer.getvalue()).decode()
            plt.close()
            
            return image_base64
        except Exception as e:
            self.console.print(f"[red]Error creating data quality chart: {e}[/red]")
            return ""
    
    def create_file_size_chart(self, analysis_data_list: List[Dict]) -> str:
        """Create a file size distribution chart."""
        try:
            fig, ax = plt.subplots(figsize=(10, 6))
            
            file_names = [data['file_name'] for data in analysis_data_list]
            file_sizes = [data['metadata'].get('file_size', 0) / 1024 for data in analysis_data_list]  # Convert to KB
            
            bars = ax.bar(range(len(file_names)), file_sizes, color='#4169E1')
            
            ax.set_xlabel('Files')
            ax.set_ylabel('File Size (KB)')
            ax.set_title('File Size Distribution')
            ax.set_xticks(range(len(file_names)))
            ax.set_xticklabels([name.replace('.csv', '') for name in file_names], rotation=45, ha='right')
            ax.grid(True, alpha=0.3)
            
            # Add value labels on bars
            for bar, size in zip(bars, file_sizes):
                height = bar.get_height()
                ax.text(bar.get_x() + bar.get_width()/2., height + max(file_sizes)*0.01,
                       f'{size:.0f}KB', ha='center', va='bottom')
            
            plt.tight_layout()
            
            # Convert to base64 string
            buffer = io.BytesIO()
            plt.savefig(buffer, format='png', dpi=150, bbox_inches='tight')
            buffer.seek(0)
            image_base64 = base64.b64encode(buffer.getvalue()).decode()
            plt.close()
            
            return image_base64
        except Exception as e:
            self.console.print(f"[red]Error creating file size chart: {e}[/red]")
            return ""
    
    def create_anomaly_chart(self, analysis_data_list: List[Dict]) -> str:
        """Create an anomaly detection results chart."""
        try:
            fig, ax = plt.subplots(figsize=(10, 6))
            
            file_names = [data['file_name'] for data in analysis_data_list]
            anomaly_counts = [data['anomaly_report'].get('total_anomalies', 0) for data in analysis_data_list]
            anomaly_percentages = [data['anomaly_report'].get('anomaly_percentage', 0) for data in analysis_data_list]
            
            # Create dual y-axis chart
            ax2 = ax.twinx()
            
            bars1 = ax.bar([x - 0.2 for x in range(len(file_names))], anomaly_counts, 
                          width=0.4, label='Anomaly Count', color='#FF6B6B', alpha=0.7)
            bars2 = ax2.bar([x + 0.2 for x in range(len(file_names))], anomaly_percentages, 
                           width=0.4, label='Anomaly %', color='#4ECDC4', alpha=0.7)
            
            ax.set_xlabel('Files')
            ax.set_ylabel('Anomaly Count', color='#FF6B6B')
            ax2.set_ylabel('Anomaly Percentage', color='#4ECDC4')
            ax.set_title('Anomaly Detection Results')
            ax.set_xticks(range(len(file_names)))
            ax.set_xticklabels([name.replace('.csv', '') for name in file_names], rotation=45, ha='right')
            ax.grid(True, alpha=0.3)
            
            # Add legends
            ax.legend(loc='upper left')
            ax2.legend(loc='upper right')
            
            plt.tight_layout()
            
            # Convert to base64 string
            buffer = io.BytesIO()
            plt.savefig(buffer, format='png', dpi=150, bbox_inches='tight')
            buffer.seek(0)
            image_base64 = base64.b64encode(buffer.getvalue()).decode()
            plt.close()
            
            return image_base64
        except Exception as e:
            self.console.print(f"[red]Error creating anomaly chart: {e}[/red]")
            return ""
    
    def prepare_file_data(self, analysis_data_list: List[Dict]) -> List[Dict]:
        """Prepare file data for template rendering."""
        prepared_files = []
        
        for data in analysis_data_list:
            file_name = data['file_name']
            metadata = data['metadata']
            data_quality = data['data_quality']
            anomaly_report = data['anomaly_report']
            clustering_results = data['clustering_results']
            transformation_log = data['transformation_log']
            
            # Determine quality badge class
            quality_score = metadata.get('data_quality_score', 0)
            if quality_score >= 80:
                quality_class = "quality-excellent"
                quality_text = "Excellent"
            elif quality_score >= 60:
                quality_class = "quality-good"
                quality_text = "Good"
            else:
                quality_class = "quality-poor"
                quality_text = "Poor"
            
            # Prepare column information
            columns_info = []
            columns = metadata.get('columns', [])
            null_counts = metadata.get('null_counts', {})
            dtypes = metadata.get('dtypes', {})
            numeric_cols = metadata.get('numeric_columns', [])
            categorical_cols = metadata.get('categorical_columns', [])
            datetime_cols = metadata.get('datetime_columns', [])
            
            for col in columns:
                # Determine column type
                if col in numeric_cols:
                    col_type = "Numeric"
                elif col in categorical_cols:
                    col_type = "Categorical"
                elif col in datetime_cols:
                    col_type = "Datetime"
                else:
                    col_type = "Unknown"
                
                null_count = null_counts.get(col, 0)
                total_rows = metadata.get('shape', [0, 0])[0]
                null_percentage = (null_count / total_rows * 100) if total_rows > 0 else 0
                
                columns_info.append({
                    'name': col,
                    'type': col_type,
                    'null_count': null_count,
                    'null_percentage': round(null_percentage, 2)
                })
            
            # Prepare anomaly info
            anomaly_info = None
            if anomaly_report.get('total_anomalies', 0) > 0:
                anomaly_info = {
                    'total_anomalies': anomaly_report.get('total_anomalies', 0),
                    'anomaly_percentage': round(anomaly_report.get('anomaly_percentage', 0), 2)
                }
            
            # Prepare clustering info
            clustering_info = None
            if clustering_results.get('optimal_clusters', 0) > 0:
                clustering_info = {
                    'optimal_clusters': clustering_results.get('optimal_clusters', 0),
                    'cluster_analysis': clustering_results.get('cluster_analysis', {})
                }
            
            prepared_file = {
                'file_name': file_name,
                'metadata': {
                    'file_name': metadata.get('file_name', 'N/A'),
                    'file_size': metadata.get('file_size', 0),
                    'file_size_kb': round(metadata.get('file_size', 0) / 1024, 1),
                    'separator': metadata.get('separator', 'N/A'),
                    'shape': metadata.get('shape', [0, 0]),
                    'rows': metadata.get('shape', [0, 0])[0],
                    'columns': metadata.get('shape', [0, 0])[1],
                    'data_quality_score': round(metadata.get('data_quality_score', 0), 2),
                    'numeric_columns_count': len(metadata.get('numeric_columns', [])),
                    'categorical_columns_count': len(metadata.get('categorical_columns', [])),
                    'datetime_columns_count': len(metadata.get('datetime_columns', [])),
                    'duplicate_rows': metadata.get('duplicate_rows', 0),
                    'memory_usage': metadata.get('memory_usage', 0)
                },
                'quality_badge': {
                    'class': quality_class,
                    'text': quality_text
                },
                'data_quality': {
                    'analysis': data_quality.get('analysis', 'No analysis available'),
                    'recommendations': data_quality.get('recommendations', 'No recommendations available')
                },
                'anomaly_info': anomaly_info,
                'clustering_info': clustering_info,
                'transformation_log': transformation_log,
                'columns_info': columns_info
            }
            
            prepared_files.append(prepared_file)
        
        return prepared_files
    
    def generate_html_report(self, analysis_data_list: List[Dict], summary_stats: Dict[str, Any]) -> str:
        """Generate the complete HTML report using Jinja2 template."""
        
        # Generate charts
        quality_chart = self.create_data_quality_chart(analysis_data_list)
        size_chart = self.create_file_size_chart(analysis_data_list)
        anomaly_chart = self.create_anomaly_chart(analysis_data_list)
        
        # Prepare chart data for tables
        chart_data = self.prepare_chart_data_for_tables(analysis_data_list)
        
        # Generate column type summary
        column_type_summary = self.generate_column_type_summary(analysis_data_list)
        
        # Prepare transformations summary
        transformations_summary = self.prepare_transformations_summary(analysis_data_list)
        
        # Load and prepare metadata sections
        metadata_files = self.discover_metadata_files()
        metadata_sections = self.prepare_metadata_sections(metadata_files)
        
        # Prepare data for template
        template_data = {
            'timestamp': datetime.now().strftime('%Y-%m-%d %H:%M:%S'),
            'title': self.title,
            'description': self.description,
            'version': self.version,
            'summary_stats': summary_stats,
            'column_type_summary': column_type_summary,
            'transformations_summary': transformations_summary,
            'metadata_sections': metadata_sections,
            'chart_data': chart_data,
            'charts': {
                'quality_chart': quality_chart,
                'size_chart': size_chart,
                'anomaly_chart': anomaly_chart
            },
            'files': self.prepare_file_data(analysis_data_list)
        }
        
        # Load and render template
        template = self.jinja_env.get_template('etl_report_template.html')
        html_content = template.render(**template_data)
        
        return html_content
    
    def generate_report(self) -> None:
        """Generate the complete HTML report."""
        self.console.print(
            Panel(
                f"[bold blue]ETL Pipeline Reporter (Jinja2)[/bold blue]\n"
                f"Input Directory: {self.final_csv_dir}\n"
                f"Output File: {self.output_file}",
                title="Report Generation",
                border_style="blue",
            )
        )
        
        # Discover and load analysis files
        analysis_files = self.discover_analysis_files()
        if not analysis_files:
            self.console.print("[red]No analysis files found![/red]")
            return
        
        # Load all analysis data
        analysis_data_list = []
        for analysis_file in analysis_files:
            data = self.load_analysis_data(analysis_file)
            if data:
                analysis_data_list.append(data)
        
        if not analysis_data_list:
            self.console.print("[red]No valid analysis data found![/red]")
            return
        
        # Generate summary statistics
        summary_stats = self.generate_summary_statistics(analysis_data_list)
        
        # Generate HTML report
        html_content = self.generate_html_report(analysis_data_list, summary_stats)
        
        # Save the report
        with open(self.output_file, 'w', encoding='utf-8') as f:
            f.write(html_content)
        
        self.console.print(f"[green]✅ Report generated successfully: {self.output_file}[/green]")
        self.console.print(f"[blue]📊 Processed {len(analysis_data_list)} files[/blue]")
        self.console.print(f"[blue]📈 Total rows: {summary_stats.get('total_rows', 0):,}[/blue]")
        self.console.print(f"[blue]🎯 Average quality score: {summary_stats.get('average_quality_score', 0)}%[/blue]")

def main():
    """Main function to run the ETL reporter."""
    parser = argparse.ArgumentParser(description="Generate HTML reports for ETL pipeline results using Jinja2")
    parser.add_argument(
        "--input-dir",
        default="./final_csv",
        help="Directory containing ETL pipeline results (default: ./final_csv)"
    )
    parser.add_argument(
        "--output",
        default="etl_report_jinja.html",
        help="Output HTML file name (default: etl_report_jinja.html)"
    )
    parser.add_argument(
        "--title",
        default="ETL Pipeline Report",
        help="Report title (default: ETL Pipeline Report)"
    )
    parser.add_argument(
        "--description",
        default="Comprehensive analysis of ETL pipeline results",
        help="Report description (default: Comprehensive analysis of ETL pipeline results)"
    )
    parser.add_argument(
        "--version",
        default="1.0.0",
        help="Report version (default: 1.0.0)"
    )
    
    args = parser.parse_args()
    
    # Create reporter and generate report
    reporter = ETLReporter(Path(args.input_dir), args.output, args.title, args.description, args.version)
    reporter.generate_report()

if __name__ == "__main__":
    main()
