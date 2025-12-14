import json
import os
import time
from project_list_active_pipeline import fetch_worldbank_projects
from document_list_latest_document import fetch_project_documents
import concurrent.futures

# Constants
OUTPUT_DIR = "data_cache"
PROJECTS_FILE = os.path.join(OUTPUT_DIR, "all_projects.json")
DOCUMENTS_FILE = os.path.join(OUTPUT_DIR, "all_documents.json")
MAX_WORKERS = 20  # Adjust based on your system

def setup():
    """Create output directory if it doesn't exist"""
    os.makedirs(OUTPUT_DIR, exist_ok=True)

def fetch_and_save_projects():
    """Fetch all projects and save to file"""
    print("Fetching all projects...")
    start_time = time.time()
    projects = fetch_worldbank_projects(['Pipeline', 'Active'])
    
    with open(PROJECTS_FILE, 'w') as f:
        json.dump(projects, f)
    
    print(f"Saved {len(projects)} projects to {PROJECTS_FILE}")
    print(f"Time taken: {time.time() - start_time:.2f} seconds")
    return projects

def fetch_documents_for_project(project):
    """Fetch documents for a single project"""
    try:
        project_docs = fetch_project_documents(project)
        return project['id'], project_docs
    except Exception as e:
        print(f"Error fetching documents for project {project['id']}: {e}")
        return project['id'], None

def fetch_and_save_documents(projects):
    """Fetch all documents in parallel and save to file"""
    print("Fetching all documents...")
    start_time = time.time()
    
    all_documents = {}
    
    with concurrent.futures.ThreadPoolExecutor(max_workers=MAX_WORKERS) as executor:
        future_to_project = {executor.submit(fetch_documents_for_project, project): project for project in projects}
        
        total = len(future_to_project)
        completed = 0
        
        for future in concurrent.futures.as_completed(future_to_project):
            project_id, project_docs = future.result()
            completed += 1
            
            if project_docs:
                all_documents[project_id] = project_docs
                
            if completed % 100 == 0:
                print(f"Progress: {completed}/{total} projects processed")
    
    with open(DOCUMENTS_FILE, 'w') as f:
        json.dump(all_documents, f)
    
    print(f"Saved documents for {len(all_documents)} projects to {DOCUMENTS_FILE}")
    print(f"Time taken: {time.time() - start_time:.2f} seconds")
    return all_documents

def main():
    setup()
    start_time = time.time()
    
    # Step 1: Fetch all projects
    projects = fetch_and_save_projects()
    
    # Step 2: Fetch all documents
    all_documents = fetch_and_save_documents(projects)
    
    print(f"Total time: {time.time() - start_time:.2f} seconds")

if __name__ == "__main__":
    main()