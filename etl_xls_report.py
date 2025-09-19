#!/usr/bin/env python3
"""
ETL Pipeline Excel Reporter
Generates comprehensive Excel reports for ETL pipeline results
Creates separate Excel files for each analysis JSON file with multiple sheets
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
import openpyxl
from openpyxl.styles import Font, PatternFill, Alignment, Border, Side
from openpyxl.utils.dataframe import dataframe_to_rows
from openpyxl.chart import BarChart, Reference, LineChart
from openpyxl.chart.axis import DateAxis
import warnings
warnings.filterwarnings('ignore')

class ETLExcelReporter:
    """Generate comprehensive Excel reports for ETL pipeline results."""
    
    def __init__(self, input_dir: Path, output_dir: Path = None):
        self.input_dir = Path(input_dir)
        self.output_dir = output_dir or self.input_dir / "excel_reports"
        self.console = Console()
        
        # Create output directory if it doesn't exist
        self.output_dir.mkdir(exist_ok=True)
        
        # Define styles
        self.header_font = Font(bold=True, color="FFFFFF")
        self.header_fill = PatternFill(start_color="366092", end_color="366092", fill_type="solid")
        self.subheader_font = Font(bold=True, color="000000")
        self.subheader_fill = PatternFill(start_color="D9E2F3", end_color="D9E2F3", fill_type="solid")
        self.border = Border(
            left=Side(style='thin'),
            right=Side(style='thin'),
            top=Side(style='thin'),
            bottom=Side(style='thin')
        )
        self.center_alignment = Alignment(horizontal='center', vertical='center')
        
    def discover_analysis_files(self) -> List[Path]:
        """Discover all analysis JSON files in the input directory."""
        analysis_files = list(self.input_dir.glob("analysis_*.json"))
        self.console.print(f"[green]Found {len(analysis_files)} analysis files[/green]")
        return analysis_files
    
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
                'processing_timestamp': data.get('processing_timestamp', ''),
                'sample_data': data.get('sample_data', {})
            }
        except Exception as e:
            self.console.print(f"[red]Error loading {analysis_file}: {e}[/red]")
            return {}
    
    def create_summary_sheet(self, wb: openpyxl.Workbook, data: Dict[str, Any]) -> None:
        """Create a summary sheet with key metrics."""
        ws = wb.active
        ws.title = "Summary"
        
        # Set column widths
        ws.column_dimensions['A'].width = 25
        ws.column_dimensions['B'].width = 30
        
        # Title
        ws['A1'] = f"ETL Analysis Report - {data['file_name']}"
        ws['A1'].font = Font(bold=True, size=16)
        ws.merge_cells('A1:B1')
        
        # Processing timestamp
        ws['A2'] = f"Generated: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}"
        ws['A2'].font = Font(italic=True)
        ws.merge_cells('A2:B2')
        
        # File Information
        row = 4
        ws[f'A{row}'] = "FILE INFORMATION"
        ws[f'A{row}'].font = self.header_font
        ws[f'A{row}'].fill = self.header_fill
        ws[f'A{row}'].alignment = self.center_alignment
        ws.merge_cells(f'A{row}:B{row}')
        
        metadata = data['metadata']
        file_size = int(metadata.get('file_size', 0))
        shape = metadata.get('shape', [0, 0])
        duplicate_rows = int(metadata.get('duplicate_rows', 0))
        memory_usage = int(metadata.get('memory_usage', 0))
        
        file_info = [
            ("File Name", metadata.get('file_name', 'N/A')),
            ("File Size", f"{file_size:,d} bytes ({file_size/1024:.1f} KB)"),
            ("Separator", metadata.get('separator', 'N/A')),
            ("Shape", f"{shape[0]:,d} rows × {shape[1]} columns"),
            ("Data Quality Score", f"{metadata.get('data_quality_score', 0):.2f}%"),
            ("Duplicate Rows", f"{duplicate_rows:,d}"),
            ("Memory Usage", f"{memory_usage:,d} bytes")
        ]
        
        for label, value in file_info:
            row += 1
            ws[f'A{row}'] = label
            ws[f'B{row}'] = value
            ws[f'A{row}'].font = self.subheader_font
            ws[f'A{row}'].fill = self.subheader_fill
        
        # Column Type Summary
        row += 2
        ws[f'A{row}'] = "COLUMN TYPE SUMMARY"
        ws[f'A{row}'].font = self.header_font
        ws[f'A{row}'].fill = self.header_fill
        ws[f'A{row}'].alignment = self.center_alignment
        ws.merge_cells(f'A{row}:B{row}')
        
        column_types = [
            ("Numeric Columns", len(metadata.get('numeric_columns', []))),
            ("Categorical Columns", len(metadata.get('categorical_columns', []))),
            ("Datetime Columns", len(metadata.get('datetime_columns', []))),
            ("Total Columns", len(metadata.get('columns', [])))
        ]
        
        for label, count in column_types:
            row += 1
            ws[f'A{row}'] = label
            ws[f'B{row}'] = count
            ws[f'A{row}'].font = self.subheader_font
            ws[f'A{row}'].fill = self.subheader_fill
        
        # Data Quality Summary
        row += 2
        ws[f'A{row}'] = "DATA QUALITY SUMMARY"
        ws[f'A{row}'].font = self.header_font
        ws[f'A{row}'].fill = self.header_fill
        ws[f'A{row}'].alignment = self.center_alignment
        ws.merge_cells(f'A{row}:B{row}')
        
        data_quality = data['data_quality']
        ws[f'A{row+1}'] = "Analysis"
        ws[f'A{row+1}'].font = self.subheader_font
        ws[f'A{row+1}'].fill = self.subheader_fill
        ws[f'B{row+1}'] = data_quality.get('analysis', 'No analysis available')[:500] + "..." if len(data_quality.get('analysis', '')) > 500 else data_quality.get('analysis', 'No analysis available')
        
        # Anomaly Summary
        row += 3
        ws[f'A{row}'] = "ANOMALY DETECTION SUMMARY"
        ws[f'A{row}'].font = self.header_font
        ws[f'A{row}'].fill = self.header_fill
        ws[f'A{row}'].alignment = self.center_alignment
        ws.merge_cells(f'A{row}:B{row}')
        
        anomaly_report = data['anomaly_report']
        anomaly_info = [
            ("Total Anomalies", anomaly_report.get('total_anomalies', 0)),
            ("Anomaly Percentage", f"{anomaly_report.get('anomaly_percentage', 0):.2f}%")
        ]
        
        for label, value in anomaly_info:
            row += 1
            ws[f'A{row}'] = label
            ws[f'B{row}'] = value
            ws[f'A{row}'].font = self.subheader_font
            ws[f'A{row}'].fill = self.subheader_fill
        
        # Clustering Summary
        row += 2
        ws[f'A{row}'] = "CLUSTERING SUMMARY"
        ws[f'A{row}'].font = self.header_font
        ws[f'A{row}'].fill = self.header_fill
        ws[f'A{row}'].alignment = self.center_alignment
        ws.merge_cells(f'A{row}:B{row}')
        
        clustering_results = data['clustering_results']
        ws[f'A{row+1}'] = "Optimal Clusters"
        ws[f'A{row+1}'].font = self.subheader_font
        ws[f'A{row+1}'].fill = self.subheader_fill
        ws[f'B{row+1}'] = clustering_results.get('optimal_clusters', 0)
        
        # Apply borders to all cells
        for row in ws.iter_rows():
            for cell in row:
                cell.border = self.border
    
    def create_metadata_sheet(self, wb: openpyxl.Workbook, data: Dict[str, Any]) -> None:
        """Create a detailed metadata sheet."""
        ws = wb.create_sheet("Metadata")
        
        # Set column widths
        ws.column_dimensions['A'].width = 20
        ws.column_dimensions['B'].width = 15
        ws.column_dimensions['C'].width = 20
        ws.column_dimensions['D'].width = 15
        ws.column_dimensions['E'].width = 20
        
        # Headers
        headers = ["Column Name", "Data Type", "Null Count", "Null %", "Sample Values"]
        for col, header in enumerate(headers, 1):
            cell = ws.cell(row=1, column=col, value=header)
            cell.font = self.header_font
            cell.fill = self.header_fill
            cell.alignment = self.center_alignment
            cell.border = self.border
        
        # Data
        metadata = data['metadata']
        columns = metadata.get('columns', [])
        null_counts = metadata.get('null_counts', {})
        dtypes = metadata.get('dtypes', {})
        sample_data = data.get('sample_data', {})
        total_rows = metadata.get('shape', [0, 0])[0]
        
        for row_idx, col_name in enumerate(columns, 2):
            null_count = null_counts.get(col_name, 0)
            null_percentage = (null_count / total_rows * 100) if total_rows > 0 else 0
            
            # Get sample values (first 3 non-null values)
            sample_values = []
            if col_name in sample_data:
                for i in range(min(3, len(sample_data[col_name]))):
                    value = sample_data[col_name].get(str(i), '')
                    if pd.notna(value) and value != '':
                        sample_values.append(str(value)[:50])  # Limit length
            
            sample_str = " | ".join(sample_values) if sample_values else "No samples"
            
            row_data = [
                col_name,
                dtypes.get(col_name, 'Unknown'),
                null_count,
                f"{null_percentage:.2f}%",
                sample_str
            ]
            
            for col_idx, value in enumerate(row_data, 1):
                cell = ws.cell(row=row_idx, column=col_idx, value=value)
                cell.border = self.border
                if col_idx == 1:  # Column name
                    cell.font = self.subheader_font
        
        # Apply borders to all cells
        for row in ws.iter_rows():
            for cell in row:
                if not cell.border:
                    cell.border = self.border
    
    def create_data_quality_sheet(self, wb: openpyxl.Workbook, data: Dict[str, Any]) -> None:
        """Create a data quality analysis sheet."""
        ws = wb.create_sheet("Data Quality")
        
        # Set column widths
        ws.column_dimensions['A'].width = 30
        ws.column_dimensions['B'].width = 70
        
        data_quality = data['data_quality']
        
        # Title
        ws['A1'] = "DATA QUALITY ANALYSIS"
        ws['A1'].font = Font(bold=True, size=14)
        ws.merge_cells('A1:B1')
        
        # Analysis
        ws['A3'] = "Analysis"
        ws['A3'].font = self.subheader_font
        ws['A3'].fill = self.subheader_fill
        ws['A3'].border = self.border
        
        analysis_text = data_quality.get('analysis', 'No analysis available')
        ws['B3'] = analysis_text
        ws['B3'].border = self.border
        ws.row_dimensions[3].height = max(100, len(analysis_text.split('\n')) * 15)
        
        # Recommendations
        ws['A4'] = "Recommendations"
        ws['A4'].font = self.subheader_font
        ws['A4'].fill = self.subheader_fill
        ws['A4'].border = self.border
        
        recommendations = data_quality.get('recommendations', 'No recommendations available')
        ws['B4'] = recommendations
        ws['B4'].border = self.border
        ws.row_dimensions[4].height = max(100, len(recommendations.split('\n')) * 15)
        
        # Transformations Needed
        transformations = data_quality.get('transformations_needed', [])
        if transformations:
            ws['A5'] = "Transformations Needed"
            ws['A5'].font = self.subheader_font
            ws['A5'].fill = self.subheader_fill
            ws['A5'].border = self.border
            
            transformations_text = "\n".join([f"• {t}" for t in transformations])
            ws['B5'] = transformations_text
            ws['B5'].border = self.border
            ws.row_dimensions[5].height = max(100, len(transformations) * 15)
        
        # Apply borders to all cells
        for row in ws.iter_rows():
            for cell in row:
                if not cell.border:
                    cell.border = self.border
    
    def create_anomaly_sheet(self, wb: openpyxl.Workbook, data: Dict[str, Any]) -> None:
        """Create an anomaly detection results sheet."""
        ws = wb.create_sheet("Anomaly Detection")
        
        # Set column widths
        ws.column_dimensions['A'].width = 20
        ws.column_dimensions['B'].width = 15
        ws.column_dimensions['C'].width = 20
        
        anomaly_report = data['anomaly_report']
        
        # Summary
        ws['A1'] = "ANOMALY DETECTION SUMMARY"
        ws['A1'].font = Font(bold=True, size=14)
        ws.merge_cells('A1:C1')
        
        summary_data = [
            ("Total Anomalies", anomaly_report.get('total_anomalies', 0)),
            ("Anomaly Percentage", f"{anomaly_report.get('anomaly_percentage', 0):.2f}%"),
            ("Total Rows", data['metadata'].get('shape', [0, 0])[0])
        ]
        
        for row_idx, (label, value) in enumerate(summary_data, 3):
            ws[f'A{row_idx}'] = label
            ws[f'A{row_idx}'].font = self.subheader_font
            ws[f'A{row_idx}'].fill = self.subheader_fill
            ws[f'A{row_idx}'].border = self.border
            
            ws[f'B{row_idx}'] = value
            ws[f'B{row_idx}'].border = self.border
        
        # Anomaly Indices
        anomaly_indices = anomaly_report.get('anomaly_indices', [])
        if anomaly_indices:
            ws['A7'] = "ANOMALY INDICES"
            ws['A7'].font = Font(bold=True, size=12)
            ws.merge_cells('A7:C7')
            
            # Headers
            headers = ["Index", "Row Number", "Status"]
            for col, header in enumerate(headers, 1):
                cell = ws.cell(row=8, column=col, value=header)
                cell.font = self.header_font
                cell.fill = self.header_fill
                cell.alignment = self.center_alignment
                cell.border = self.border
            
            # Data (limit to first 1000 anomalies for performance)
            for idx, anomaly_idx in enumerate(anomaly_indices[:1000], 9):
                ws.cell(row=idx, column=1, value=idx-8).border = self.border
                ws.cell(row=idx, column=2, value=anomaly_idx).border = self.border
                ws.cell(row=idx, column=3, value="Anomaly").border = self.border
            
            if len(anomaly_indices) > 1000:
                ws[f'A{1009}'] = f"... and {len(anomaly_indices) - 1000} more anomalies"
                ws[f'A{1009}'].font = Font(italic=True)
                ws.merge_cells(f'A{1009}:C{1009}')
        
        # Apply borders to all cells
        for row in ws.iter_rows():
            for cell in row:
                if not cell.border:
                    cell.border = self.border
    
    def create_clustering_sheet(self, wb: openpyxl.Workbook, data: Dict[str, Any]) -> None:
        """Create a clustering analysis sheet."""
        ws = wb.create_sheet("Clustering Analysis")
        
        # Set column widths
        ws.column_dimensions['A'].width = 25
        ws.column_dimensions['B'].width = 50
        
        clustering_results = data['clustering_results']
        
        # Title
        ws['A1'] = "CLUSTERING ANALYSIS"
        ws['A1'].font = Font(bold=True, size=14)
        ws.merge_cells('A1:B1')
        
        # Summary
        summary_data = [
            ("Optimal Clusters", clustering_results.get('optimal_clusters', 0)),
            ("Silhouette Score", clustering_results.get('silhouette_score', 'N/A')),
            ("Inertia", clustering_results.get('inertia', 'N/A'))
        ]
        
        for row_idx, (label, value) in enumerate(summary_data, 3):
            ws[f'A{row_idx}'] = label
            ws[f'A{row_idx}'].font = self.subheader_font
            ws[f'A{row_idx}'].fill = self.subheader_fill
            ws[f'A{row_idx}'].border = self.border
            
            ws[f'B{row_idx}'] = value
            ws[f'B{row_idx}'].border = self.border
        
        # Cluster Analysis
        cluster_analysis = clustering_results.get('cluster_analysis', {})
        if cluster_analysis:
            ws['A7'] = "CLUSTER ANALYSIS DETAILS"
            ws['A7'].font = Font(bold=True, size=12)
            ws.merge_cells('A7:B7')
            
            row = 8
            for key, value in cluster_analysis.items():
                ws[f'A{row}'] = str(key).replace('_', ' ').title()
                ws[f'A{row}'].font = self.subheader_font
                ws[f'A{row}'].fill = self.subheader_fill
                ws[f'A{row}'].border = self.border
                
                ws[f'B{row}'] = str(value)
                ws[f'B{row}'].border = self.border
                row += 1
        
        # Apply borders to all cells
        for row in ws.iter_rows():
            for cell in row:
                if not cell.border:
                    cell.border = self.border
    
    def create_transformations_sheet(self, wb: openpyxl.Workbook, data: Dict[str, Any]) -> None:
        """Create a transformations log sheet."""
        ws = wb.create_sheet("Transformations")
        
        # Set column widths
        ws.column_dimensions['A'].width = 15
        ws.column_dimensions['B'].width = 20
        ws.column_dimensions['C'].width = 60
        
        transformation_log = data['transformation_log']
        
        # Title
        ws['A1'] = "TRANSFORMATION LOG"
        ws['A1'].font = Font(bold=True, size=14)
        ws.merge_cells('A1:C1')
        
        if not transformation_log:
            ws['A3'] = "No transformations recorded"
            ws['A3'].font = Font(italic=True)
            return
        
        # Headers
        headers = ["Index", "Type", "Description"]
        for col, header in enumerate(headers, 1):
            cell = ws.cell(row=3, column=col, value=header)
            cell.font = self.header_font
            cell.fill = self.header_fill
            cell.alignment = self.center_alignment
            cell.border = self.border
        
        # Data
        for idx, transform in enumerate(transformation_log, 4):
            if isinstance(transform, str):
                transform_type = 'Data Processing'
                description = transform
                timestamp = 'Unknown'
            else:
                transform_type = transform.get('type', 'Unknown')
                description = transform.get('description', 'No description')
                timestamp = transform.get('timestamp', 'Unknown')
            
            ws.cell(row=idx, column=1, value=idx-3).border = self.border
            ws.cell(row=idx, column=2, value=transform_type).border = self.border
            ws.cell(row=idx, column=3, value=description).border = self.border
        
        # Apply borders to all cells
        for row in ws.iter_rows():
            for cell in row:
                if not cell.border:
                    cell.border = self.border
    
    def create_sample_data_sheet(self, wb: openpyxl.Workbook, data: Dict[str, Any]) -> None:
        """Create a sample data sheet."""
        ws = wb.create_sheet("Sample Data")
        
        sample_data = data.get('sample_data', {})
        if not sample_data:
            ws['A1'] = "No sample data available"
            ws['A1'].font = Font(italic=True)
            return
        
        # Convert sample data to DataFrame
        try:
            df = pd.DataFrame(sample_data)
            
            # Headers
            for col_idx, col_name in enumerate(df.columns, 1):
                cell = ws.cell(row=1, column=col_idx, value=col_name)
                cell.font = self.header_font
                cell.fill = self.header_fill
                cell.alignment = self.center_alignment
                cell.border = self.border
                ws.column_dimensions[cell.column_letter].width = 20
            
            # Data
            for row_idx, (_, row_data) in enumerate(df.iterrows(), 2):
                for col_idx, value in enumerate(row_data, 1):
                    cell = ws.cell(row=row_idx, column=col_idx, value=value)
                    cell.border = self.border
            
            # Apply borders to all cells
            for row in ws.iter_rows():
                for cell in row:
                    if not cell.border:
                        cell.border = self.border
                        
        except Exception as e:
            ws['A1'] = f"Error processing sample data: {str(e)}"
            ws['A1'].font = Font(color="FF0000")
    
    def generate_excel_report(self, analysis_file: Path) -> None:
        """Generate Excel report for a single analysis file."""
        data = self.load_analysis_data(analysis_file)
        if not data:
            return
        
        # Create workbook
        wb = openpyxl.Workbook()
        
        # Create sheets
        self.create_summary_sheet(wb, data)
        self.create_metadata_sheet(wb, data)
        self.create_data_quality_sheet(wb, data)
        self.create_anomaly_sheet(wb, data)
        self.create_clustering_sheet(wb, data)
        self.create_transformations_sheet(wb, data)
        self.create_sample_data_sheet(wb, data)
        
        # Save workbook
        output_file = self.output_dir / f"{data['file_name']}_analysis.xlsx"
        wb.save(output_file)
        
        self.console.print(f"[green]✅ Excel report generated: {output_file}[/green]")
    
    def generate_all_reports(self) -> None:
        """Generate Excel reports for all analysis files."""
        self.console.print(
            Panel(
                f"[bold blue]ETL Excel Reporter[/bold blue]\n"
                f"Input Directory: {self.input_dir}\n"
                f"Output Directory: {self.output_dir}",
                title="Excel Report Generation",
                border_style="blue",
            )
        )
        
        # Discover and process analysis files
        analysis_files = self.discover_analysis_files()
        if not analysis_files:
            self.console.print("[red]No analysis files found![/red]")
            return
        
        # Generate reports
        for analysis_file in analysis_files:
            self.console.print(f"[blue]Processing: {analysis_file.name}[/blue]")
            self.generate_excel_report(analysis_file)
        
        self.console.print(f"[green]🎉 All Excel reports generated successfully![/green]")
        self.console.print(f"[blue]📁 Output directory: {self.output_dir}[/blue]")

def main():
    """Main function to run the ETL Excel reporter."""
    parser = argparse.ArgumentParser(description="Generate Excel reports for ETL pipeline results")
    parser.add_argument(
        "--input-dir",
        default="./resfdata",
        help="Directory containing analysis JSON files (default: ./resfdata)"
    )
    parser.add_argument(
        "--output-dir",
        help="Output directory for Excel files (default: input_dir/excel_reports)"
    )
    
    args = parser.parse_args()
    
    # Create reporter and generate reports
    reporter = ETLExcelReporter(Path(args.input_dir), Path(args.output_dir) if args.output_dir else None)
    reporter.generate_all_reports()

if __name__ == "__main__":
    main()
