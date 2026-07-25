import json
import os
import sys
import time
from project_list_active_pipeline import fetch_worldbank_projects
from document_list_latest_document import fetch_project_documents
import concurrent.futures

# Constants
OUTPUT_DIR = "data_cache"
PROJECTS_FILE = os.path.join(OUTPUT_DIR, "all_projects.json")
DOCUMENTS_FILE = os.path.join(OUTPUT_DIR, "all_documents.json")
MAX_WORKERS = 16  # network-bound work, so well above the CPU count
RETRY_ROUNDS = 3  # extra passes over projects that failed to fetch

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
    """Fetch documents for a single project. Returns (id, docs_or_None)."""
    try:
        project_docs = fetch_project_documents(project)
        return project['id'], project_docs
    except Exception as e:
        print(f"Error fetching documents for project {project['id']}: {e}")
        return project['id'], None


def _fetch_round(projects, all_documents):
    """
    Fetch one pass over `projects`, filling `all_documents`.
    Returns the list of projects that failed and should be retried.
    """
    failed = []
    total = len(projects)
    completed = 0

    with concurrent.futures.ThreadPoolExecutor(max_workers=MAX_WORKERS) as executor:
        future_to_project = {
            executor.submit(fetch_documents_for_project, project): project
            for project in projects
        }

        for future in concurrent.futures.as_completed(future_to_project):
            project = future_to_project[future]
            try:
                project_id, project_docs = future.result()
            except Exception as e:
                print(f"Unexpected failure for project {project['id']}: {e}")
                failed.append(project)
                continue

            completed += 1
            if project_docs is None:
                # Distinguish a real failure from a project with no documents,
                # so transient errors get retried instead of silently dropped.
                failed.append(project)
            else:
                all_documents[project_id] = project_docs

            if completed % 200 == 0:
                print(f"Progress: {completed}/{total} projects processed")

    return failed


def fetch_and_save_documents(projects):
    """Fetch all documents in parallel and save to file"""
    print("Fetching all documents...")
    start_time = time.time()

    all_documents = {}
    pending = list(projects)

    for attempt in range(1, RETRY_ROUNDS + 1):
        if not pending:
            break
        if attempt > 1:
            print(f"Retry round {attempt - 1}: re-fetching {len(pending)} failed projects...")
            time.sleep(5 * (attempt - 1))
        pending = _fetch_round(pending, all_documents)

    if pending:
        # Never fail silently: say exactly which projects are missing.
        failed_ids = [p['id'] for p in pending]
        print(f"WARNING: {len(failed_ids)} projects could not be fetched after "
              f"{RETRY_ROUNDS} rounds: {', '.join(failed_ids[:20])}"
              + (" ..." if len(failed_ids) > 20 else ""))
        with open(os.path.join(OUTPUT_DIR, "failed_projects.json"), 'w') as f:
            json.dump(failed_ids, f, indent=2)

    with open(DOCUMENTS_FILE, 'w') as f:
        json.dump(all_documents, f)

    print(f"Saved documents for {len(all_documents)} projects to {DOCUMENTS_FILE}")
    print(f"Time taken: {time.time() - start_time:.2f} seconds")
    return all_documents

def main():
    setup()
    start_time = time.time()

    # Step 1: Fetch all projects.
    # A truncated project list would silently shrink every downstream CSV, so
    # abort the run (non-zero exit stops the pipeline) rather than continue.
    try:
        projects = fetch_and_save_projects()
    except Exception as e:
        print(f"FATAL: could not fetch the project list: {e}")
        return 1

    if not projects:
        print("FATAL: project list came back empty - refusing to continue.")
        return 1

    # Step 2: Fetch all documents
    fetch_and_save_documents(projects)

    print(f"Total time: {time.time() - start_time:.2f} seconds")
    return 0

if __name__ == "__main__":
    sys.exit(main())