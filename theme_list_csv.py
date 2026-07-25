import requests
import csv
import json
import os
import sys
import time
from typing import Dict, List, Any, Optional
from datetime import datetime
from run_worldbank_pipeline import get_output_directory, get_run_date, progress_file

import http_client

# Page size for the projects endpoint. The old value of 20 meant ~140 requests
# for the same data this fetches in ~6.
BATCH_SIZE = 500
REQUEST_DELAY = 0.2  # small courtesy delay between pages


def _checkpoint_path() -> str:
    """Run-dated checkpoint, so it always matches the dated CSV it feeds."""
    return progress_file("theme_data_checkpoint")


def load_checkpoint() -> int:
    """Load the last saved checkpoint if it exists"""
    path = _checkpoint_path()
    if os.path.exists(path):
        try:
            with open(path, 'r') as f:
                checkpoint = json.load(f)
                return checkpoint.get('next_offset', 0)
        except Exception as e:
            print(f"Error loading checkpoint: {e}")
    return 0

def save_checkpoint(next_offset: int) -> None:
    """Save current progress to checkpoint file"""
    try:
        with open(_checkpoint_path(), 'w') as f:
            json.dump({
                'next_offset': next_offset,
                'timestamp': datetime.now().isoformat()
            }, f)
        print(f"Progress saved: next offset: {next_offset}")
    except Exception as e:
        print(f"Error saving checkpoint: {e}")

def flatten_theme_structure(theme_list: List[Dict]) -> List[Dict]:
    """
    Flatten the hierarchical theme structure into a list of records
    Each record will contain the complete theme hierarchy path
    """
    flattened_themes = []
    
    if not theme_list:
        return []
        
    for theme1 in theme_list:
        theme1_name = theme1.get('name', 'N/A')
        theme1_code = theme1.get('code', 'N/A')
        
        theme2_list = theme1.get('theme2', [])
        if not theme2_list:
            flattened_themes.append({
                'theme1_name': theme1_name,
                'theme1_code': theme1_code,
                'theme2_name': '',
                'theme2_code': '',
                'theme3_name': '',
                'theme3_code': '',
                'percent': ''
            })
            continue
            
        # Handle when theme2 is a dict instead of list
        if isinstance(theme2_list, dict):
            theme2_list = [theme2_list]
            
        for theme2 in theme2_list:
            theme2_name = theme2.get('name', 'N/A')
            theme2_code = theme2.get('code', 'N/A')
            theme2_percent = theme2.get('percent', '')
            
            theme3_list = theme2.get('theme3', [])
            if not theme3_list:
                flattened_themes.append({
                    'theme1_name': theme1_name,
                    'theme1_code': theme1_code,
                    'theme2_name': theme2_name,
                    'theme2_code': theme2_code,
                    'theme3_name': '',
                    'theme3_code': '',
                    'percent': theme2_percent
                })
                continue
                
            # Handle when theme3 is a dict instead of list
            if isinstance(theme3_list, dict):
                theme3_list = [theme3_list]
                
            for theme3 in theme3_list:
                theme3_name = theme3.get('name', 'N/A')
                theme3_code = theme3.get('code', 'N/A')
                theme3_percent = theme3.get('percent', theme2_percent)
                
                flattened_themes.append({
                    'theme1_name': theme1_name,
                    'theme1_code': theme1_code,
                    'theme2_name': theme2_name,
                    'theme2_code': theme2_code,
                    'theme3_name': theme3_name,
                    'theme3_code': theme3_code,
                    'percent': theme3_percent
                })
                
    return flattened_themes

def process_and_write_theme_data(status_filters: List[str] = ['Pipeline', 'Active'],
                              batch_size: int = BATCH_SIZE,
                              max_retries: int = 3,
                              retry_delay: int = 5,
                              output_file: str = None) -> int:
    """
    Fetch project details with theme_list from World Bank API and write to CSV simultaneously.
    Implements checkpoint saving and retries for robustness.
    """
    # Generate filename with date if none provided
    if output_file is None:
        output_dir = get_output_directory()
        output_file = os.path.join(output_dir, f"worldbank_themes_{get_run_date()}.csv")
        
    print(f"Fetching project details with theme information and writing to {output_file}...")
    base_url = "https://search.worldbank.org/api/v3/projects"
    params = {
        'format': 'json',
        'rows': batch_size,
        'fct': 'projectfinancialtype_exact,status_exact,regionname_exact',
        'fl': 'id,regionname,countryname,project_name,countryshortname,status,theme_list',
        'apilang': 'en',
        'status_exact': '^'.join(status_filters)
    }
    
    # Load checkpoint if exists
    offset = load_checkpoint()
    print(f"Resuming from offset {offset}")
    
    # Initialize CSV writer
    fieldnames = [
        'Project ID', 'Project Name', 'Country', 'Region', 'Status',
        'Theme1 Name', 'Theme1 Code',
        'Theme2 Name', 'Theme2 Code',
        'Theme3 Name', 'Theme3 Code',
        'Percentage'
    ]
    
    # Check if file exists to determine if we need to write header
    file_exists = os.path.isfile(output_file)
    
    csvfile = open(output_file, 'a' if file_exists else 'w', newline='', encoding='utf-8')
    writer = csv.DictWriter(csvfile, fieldnames=fieldnames)
    
    if not file_exists:
        writer.writeheader()
    
    total_rows_written = 0
    projects_processed = 0
    
    try:
        total_results = float('inf')  # Will be updated with actual count
        
        while offset < total_results:
            params['os'] = offset
            success = False
            retry_count = 0
            projects = {}

            while not success and retry_count < max_retries:
                try:
                    print(f"Fetching batch at offset {offset}...")
                    # http_client already retries transient 5xx/429 and network
                    # errors with backoff; this outer loop is a final safety net.
                    data = http_client.get_json(
                        base_url, params=params, context=f"themes offset={offset}"
                    )
                    projects = data.get('projects', {})
                    success = True

                    # Update total results count
                    if 'total' in data:
                        total_results = int(data['total'])
                        print(f"Total projects to process: {total_results}")

                except Exception as e:
                    retry_count += 1
                    print(f"Error on attempt {retry_count}/{max_retries}: {e}")
                    if retry_count < max_retries:
                        print(f"Retrying in {retry_delay} seconds...")
                        time.sleep(retry_delay)
                    else:
                        print("Max retries reached. Saving progress and exiting.")
                        save_checkpoint(offset)
                        csvfile.close()
                        return 1

            if not projects:
                print("No more projects found or empty response.")
                break
            
            # Process this batch of projects and write directly to CSV
            batch_rows_written = 0
            for proj_id, project_data in projects.items():
                if not isinstance(project_data, dict):
                    continue
                    
                project_status = project_data.get('status')
                if project_status not in status_filters:
                    continue
                
                # Process theme data    
                theme_list = project_data.get('theme_list', [])
                themes = flatten_theme_structure(theme_list)
                
                # Create basic project info
                project_info = {
                    'Project ID': proj_id,
                    'Project Name': project_data.get('project_name', 'N/A'),
                    'Country': project_data.get('countryname', 'N/A'),
                    'Region': project_data.get('regionname', 'N/A'),
                    'Status': project_status,
                }
                
                # If no themes, write a single row with empty theme fields
                if not themes:
                    row = project_info.copy()
                    row.update({
                        'Theme1 Name': '',
                        'Theme1 Code': '',
                        'Theme2 Name': '',
                        'Theme2 Code': '',
                        'Theme3 Name': '',
                        'Theme3 Code': '',
                        'Percentage': ''
                    })
                    writer.writerow(row)
                    batch_rows_written += 1
                else:
                    # Write a row for each theme
                    for theme in themes:
                        row = project_info.copy()
                        row.update({
                            'Theme1 Name': theme['theme1_name'],
                            'Theme1 Code': theme['theme1_code'],
                            'Theme2 Name': theme['theme2_name'],
                            'Theme2 Code': theme['theme2_code'],
                            'Theme3 Name': theme['theme3_name'],
                            'Theme3 Code': theme['theme3_code'],
                            'Percentage': theme['percent']
                        })
                        writer.writerow(row)
                        batch_rows_written += 1
                        
                projects_processed += 1
                
                # Flush to disk periodically
                if projects_processed % 10 == 0:
                    csvfile.flush()
            
            print(f"Wrote {batch_rows_written} rows for {len(projects)} projects in this batch")
            total_rows_written += batch_rows_written

            # Advance by the requested page size rather than the number of
            # entries returned, which can include non-project extras.
            offset += batch_size
            save_checkpoint(offset)

            # Small courtesy delay between pages
            time.sleep(REQUEST_DELAY)

    except Exception as e:
        print(f"Unexpected error: {e}")
        save_checkpoint(offset)
        return 1
    finally:
        csvfile.close()

    print(f"Process completed. Wrote {total_rows_written} rows for {projects_processed} projects to {output_file}")
    if total_results and total_results != float('inf'):
        pct = min(offset, total_results) / total_results * 100
        print(f"Progress: {min(offset, total_results)}/{total_results} projects processed ({pct:.1f}%)")
    return 0

if __name__ == "__main__":
    print("Starting World Bank theme data extraction...")
    start_time = time.time()

    # Process data and write directly to CSV
    exit_code = process_and_write_theme_data(['Active', 'Pipeline'])

    elapsed_time = time.time() - start_time
    print(f"Script completed in {elapsed_time:.2f} seconds")
    sys.exit(exit_code)