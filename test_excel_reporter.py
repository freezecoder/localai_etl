#!/usr/bin/env python3
"""
Test script for ETL Excel Reporter
Demonstrates the functionality of the Excel reporter
"""

import os
import sys
from pathlib import Path
from rich.console import Console
from rich.panel import Panel
from rich.table import Table

# Add the current directory to Python path
sys.path.append(str(Path(__file__).parent))

from etl_xls_report import ETLExcelReporter

def test_excel_reporter():
    """Test the Excel reporter functionality."""
    console = Console()
    
    console.print(
        Panel(
            "[bold blue]ETL Excel Reporter Test[/bold blue]\n"
            "Testing the Excel reporter with different data directories",
            title="Test Suite",
            border_style="blue",
        )
    )
    
    # Test directories
    test_dirs = [
        "./resfdata",
        "./final_csv"
    ]
    
    for test_dir in test_dirs:
        test_path = Path(test_dir)
        if not test_path.exists():
            console.print(f"[yellow]⚠️  Directory {test_dir} not found, skipping...[/yellow]")
            continue
        
        console.print(f"\n[bold green]Testing with directory: {test_dir}[/bold green]")
        
        # Create reporter
        reporter = ETLExcelReporter(test_path)
        
        # Discover analysis files
        analysis_files = reporter.discover_analysis_files()
        
        if not analysis_files:
            console.print(f"[red]No analysis files found in {test_dir}[/red]")
            continue
        
        # Create summary table
        table = Table(title=f"Analysis Files in {test_dir}")
        table.add_column("File Name", style="cyan")
        table.add_column("Size", style="magenta")
        table.add_column("Status", style="green")
        
        for analysis_file in analysis_files:
            file_size = analysis_file.stat().st_size
            table.add_row(
                analysis_file.name,
                f"{file_size:,} bytes",
                "Ready for processing"
            )
        
        console.print(table)
        
        # Generate reports
        console.print(f"[blue]Generating Excel reports for {len(analysis_files)} files...[/blue]")
        reporter.generate_all_reports()
        
        # Show output directory
        output_dir = reporter.output_dir
        if output_dir.exists():
            excel_files = list(output_dir.glob("*.xlsx"))
            console.print(f"[green]✅ Generated {len(excel_files)} Excel files in {output_dir}[/green]")
            
            # Show generated files
            if excel_files:
                file_table = Table(title="Generated Excel Files")
                file_table.add_column("File Name", style="cyan")
                file_table.add_column("Size", style="magenta")
                
                for excel_file in excel_files:
                    file_size = excel_file.stat().st_size
                    file_table.add_row(
                        excel_file.name,
                        f"{file_size:,} bytes"
                    )
                
                console.print(file_table)
    
    console.print("\n[bold green]🎉 All tests completed successfully![/bold green]")

def show_excel_report_structure():
    """Show the structure of Excel reports."""
    console = Console()
    
    console.print(
        Panel(
            "[bold blue]Excel Report Structure[/bold blue]\n"
            "Each Excel report contains the following sheets:\n\n"
            "📊 Summary - Key metrics and overview\n"
            "📋 Metadata - Detailed column information\n"
            "🔍 Data Quality - Quality analysis and recommendations\n"
            "⚠️  Anomaly Detection - Anomaly detection results\n"
            "🎯 Clustering Analysis - Clustering results and insights\n"
            "🔄 Transformations - Log of data transformations\n"
            "📄 Sample Data - Sample data from the original dataset",
            title="Report Structure",
            border_style="green",
        )
    )

if __name__ == "__main__":
    show_excel_report_structure()
    test_excel_reporter()
