import os
import time
import subprocess
import sys
from datetime import datetime

def run_script(script_name):
    """Run a script and return its exit code"""
    print(f"\n{'='*80}")
    print(f"Running {script_name}...")
    print(f"{'='*80}\n")
    
    start_time = time.time()
    
    # Use the same Python interpreter that's running this script
    # This ensures consistent environment access
    result = subprocess.run([sys.executable, script_name], check=False)
    
    elapsed = time.time() - start_time
    
    print(f"\n{'='*80}")
    print(f"Finished {script_name} in {elapsed:.2f} seconds ({elapsed/60:.2f} minutes)")
    print(f"Exit code: {result.returncode}")
    print(f"{'='*80}\n")
    
    return result.returncode

def get_output_directory():
    """
    Create and return the path to the dated output directory.
    The directory will be named with the current date in DDMMYYYY format.
    """
    current_date = datetime.now().strftime("%d%m%Y")
    output_dir = current_date
    
    # Create the directory if it doesn't exist
    if not os.path.exists(output_dir):
        os.makedirs(output_dir)
        print(f"Created output directory: {output_dir}")
        
    return output_dir

def main():
    """Run the entire pipeline"""
    print(f"{'='*80}")
    print(f"Creating output directory...")
    get_output_directory()
    overall_start = time.time()
    
    # Step 1: Fetch all data
    fetch_result = run_script('unified_fetch.py')
    if fetch_result != 0:
        print("Error: Data fetching failed. Stopping pipeline.")
        return
    
    # Step 2: Process metadata in parallel
    metadata_result = run_script('project_metadata_csv.py')

    # Step 3: Process themes in parallel
    theme_result = run_script('theme_list_csv.py')

    # Step 4: Process procurement plans in parallel
    pp_result = run_script('pp_pdf_extract.py')
    
    # Summary
    overall_elapsed = time.time() - overall_start
    print("\n\n")
    print(f"{'='*80}")
    print(f"PIPELINE COMPLETE")
    print(f"{'='*80}")
    print(f"Total time: {overall_elapsed:.2f} seconds ({overall_elapsed/60:.2f} minutes)")
    print(f"{'='*80}")

if __name__ == "__main__":
    main()