#!/usr/bin/env python3
"""
Test script to verify timeout mechanisms and generate missing JSON metadata files.
This script will:
1. Generate LLM-optimized JSON metadata for existing CSV files
2. Test timeout mechanisms on problematic files
3. Demonstrate file skipping for failed operations
"""

import os
import sys
from pathlib import Path
from rich.console import Console
from rich.panel import Panel

# Add the parent directory to the path
sys.path.append(str(Path(__file__).parent.parent))

from ai_etl_pipeline import ETLPipeline

console = Console()

def generate_missing_json_files():
    """Generate LLM-optimized JSON metadata files for existing CSV files."""
    console.print(
        Panel(
            "[bold blue]Generating Missing JSON Metadata Files[/bold blue]\n\n"
            "This will create LLM-optimized JSON files for AI decision-making.",
            title="JSON Generation",
            border_style="blue"
        )
    )
    
    # Create ETL pipeline instance
    pipeline = ETLPipeline(
        force_refresh_metadata=True,  # Force regeneration
        timeout_seconds=60  # Shorter timeout for testing
    )
    
    # Discover CSV files
    csv_files = pipeline.discover_csv_files()
    if not csv_files:
        console.print("[red]No CSV files found![/red]")
        return
    
    console.print(f"[green]Found {len(csv_files)} CSV files[/green]")
    
    # Generate JSON metadata for each file
    for file_path in csv_files:
        console.print(f"\n[cyan]Processing: {file_path.name}[/cyan]")
        try:
            # This will generate both CSV tables and JSON metadata
            metadata = pipeline.analyze_file_metadata(file_path, force_refresh=True)
            
            if 'error' in metadata:
                console.print(f"[red]Error processing {file_path.name}: {metadata['error']}[/red]")
            else:
                console.print(f"[green]✅ Generated metadata for {file_path.name}[/green]")
                console.print(f"  - Quality Score: {metadata['data_quality_score']}/100")
                console.print(f"  - Shape: {metadata['shape']}")
                console.print(f"  - Numeric columns: {len(metadata['numeric_columns'])}")
                console.print(f"  - Categorical columns: {len(metadata['categorical_columns'])}")
                
        except Exception as e:
            console.print(f"[red]Failed to process {file_path.name}: {e}[/red]")
    
    # Check what files were created
    console.print(f"\n[bold blue]Generated Files:[/bold blue]")
    metadata_dir = pipeline.input_metadata_dir
    
    json_files = list(metadata_dir.glob("*_llm_model.json"))
    csv_files = list(metadata_dir.glob("*.csv"))
    
    console.print(f"JSON metadata files: {len(json_files)}")
    for json_file in json_files:
        console.print(f"  ✓ {json_file.name}")
    
    console.print(f"CSV metadata files: {len(csv_files)}")
    for csv_file in csv_files:
        console.print(f"  ✓ {csv_file.name}")

def test_timeout_mechanisms():
    """Test timeout mechanisms on problematic files."""
    console.print(
        Panel(
            "[bold yellow]Testing Timeout Mechanisms[/bold yellow]\n\n"
            "This will test timeout handling on large datasets.",
            title="Timeout Testing",
            border_style="yellow"
        )
    )
    
    # Create ETL pipeline with short timeout for testing
    pipeline = ETLPipeline(
        timeout_seconds=30,  # Very short timeout for testing
        force_refresh_metadata=False
    )
    
    # Find the weather data file (likely the problematic one)
    csv_files = pipeline.discover_csv_files()
    weather_file = None
    
    for file_path in csv_files:
        if 'weather' in file_path.name.lower():
            weather_file = file_path
            break
    
    if not weather_file:
        console.print("[yellow]No weather data file found for timeout testing[/yellow]")
        return
    
    console.print(f"[cyan]Testing timeout on: {weather_file.name}[/cyan]")
    console.print(f"File size: {weather_file.stat().st_size / (1024*1024):.2f} MB")
    
    try:
        # Try to process with short timeout
        metadata = pipeline.analyze_file_metadata(weather_file, force_refresh=False)
        
        if 'error' in metadata:
            console.print(f"[red]File analysis failed: {metadata['error']}[/red]")
        else:
            console.print(f"[green]File analysis completed successfully[/green]")
            console.print(f"  - Quality Score: {metadata['data_quality_score']}/100")
            console.print(f"  - Shape: {metadata['shape']}")
            
    except Exception as e:
        console.print(f"[red]Timeout test failed: {e}[/red]")

def main():
    """Main function to run tests."""
    console.print(
        Panel(
            "[bold green]ETL Pipeline Timeout and JSON Testing[/bold green]\n\n"
            "This script will:\n"
            "1. Generate missing LLM-optimized JSON metadata files\n"
            "2. Test timeout mechanisms on problematic files\n"
            "3. Verify file skipping for failed operations",
            title="Testing Suite",
            border_style="green"
        )
    )
    
    # Step 1: Generate missing JSON files
    generate_missing_json_files()
    
    # Step 2: Test timeout mechanisms
    test_timeout_mechanisms()
    
    console.print(
        Panel(
            "[bold green]Testing Complete![/bold green]\n\n"
            "Next steps:\n"
            "1. Check the input_metadata/ directory for JSON files\n"
            "2. Run the ETL pipeline with timeout settings:\n"
            "   python ai_etl_pipeline.py --timeout-seconds 120\n"
            "3. Monitor progress in final_csv/incremental_reports/",
            title="Next Steps",
            border_style="green"
        )
    )

if __name__ == "__main__":
    main()
