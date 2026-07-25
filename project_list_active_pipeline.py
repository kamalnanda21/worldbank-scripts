import requests
from typing import Dict, List

import http_client

BASE_URL = "https://search.worldbank.org/api/v3/projects"
ROWS = 500  # page size; larger pages mean far fewer requests


def _collect(projects: Dict, status_filters: List[str], out: List[Dict[str, str]]) -> None:
    """Append matching projects from one API page to `out`."""
    for proj_id, project_data in projects.items():
        # The API mixes a 'facets' entry in alongside the project records.
        if not isinstance(project_data, dict):
            continue
        project_status = project_data.get('status')
        project_name = project_data.get('project_name', 'N/A')
        if project_status in status_filters:
            out.append({
                'id': proj_id,
                'name': project_name,
                'status': project_status
            })


def _paginate(params: Dict, status_filters: List[str]) -> List[Dict[str, str]]:
    """
    Page through the projects endpoint, collecting matching projects.

    Raises http_client.FetchError if a page cannot be retrieved after retries,
    so an API outage aborts the run instead of silently returning a partial
    project list.
    """
    all_projects: List[Dict[str, str]] = []
    offset = 0
    total_results = None

    while True:
        params = dict(params, os=offset)
        data = http_client.get_json(
            BASE_URL, params=params, context=f"projects offset={offset}"
        )

        projects = data.get('projects', {})
        if not projects:
            break

        _collect(projects, status_filters, all_projects)

        if total_results is None:
            total_results = int(data.get('total', '0') or 0)

        # Advance by the requested page size, never by len(projects): the
        # response may carry extra non-project entries which would skew it.
        offset += int(params['rows'])
        if not total_results or offset >= total_results:
            break

    return all_projects


def fetch_worldbank_projects(status_filters: List[str] = ['Pipeline', 'Active']) -> List[Dict[str, str]]:
    """
    Fetch project details from World Bank API with specified status filters.

    Filtering is pushed to the server via status_exact, so only the ~2.8k
    matching projects are paged through instead of the full ~28k catalogue.
    Results are still checked against status_filters locally, so the returned
    records are identical to the previous client-side-filter behaviour.
    """
    print("fetching project details...")

    base_params = {
        'format': 'json',
        'rows': ROWS,
        'fl': 'id,project_name,status',
        'apilang': 'en',
    }

    # Preferred path: let the API do the filtering.
    server_filtered = dict(base_params, status_exact='^'.join(status_filters))
    all_projects = _paginate(server_filtered, status_filters)

    # Safety net: if the server-side filter ever stops working (API change),
    # fall back to paging everything and filtering locally rather than
    # returning an empty list.
    if not all_projects:
        print("status_exact filter returned nothing - falling back to full scan...")
        all_projects = _paginate(base_params, status_filters)

    print(f"\nfetched successfully... ({len(all_projects)} projects)")
    return all_projects

def get_batches(data: List[Dict[str, str]], batch_size: int) -> List[List[Dict[str, str]]]:
    """
    Splits a list of data into batches of given batch_size.
    """
    return [data[i:i + batch_size] for i in range(0, len(data), batch_size)]

if __name__ == "__main__":
    print("Fetching all projects with Active or Pipeline Status...")
    projects = fetch_worldbank_projects(['Active', 'Pipeline'])
    print(f"Found {len(projects)} projects")
    
    # Existing logic: print first 5 projects.
    for project in projects[:5]:
        print(f"ID: {project['id']}, Name: {project['name']}, Status: {project['status']}")
    
    # --- New Batch Processing Section ---
    # Without changing any existing logic, we now split the full list of projects into batches.
    BATCH_SIZE = 500  # Example batch size; adjust as needed.
    batches = get_batches(projects, BATCH_SIZE)
    
    for idx, batch in enumerate(batches, start=1):
        print(f"\nProcessing batch {idx} containing {len(batch)} projects:")
        for project in batch:
            # Here you could add additional processing per batch.
            # For demonstration, we'll print out each project's basic info.
            print(f"ID: {project['id']}, Name: {project['name']}, Status: {project['status']}")