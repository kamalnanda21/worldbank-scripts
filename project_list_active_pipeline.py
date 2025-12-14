import requests
from typing import Dict, List

def fetch_worldbank_projects(status_filters: List[str] = ['Pipeline', 'Active']) -> List[Dict[str, str]]:
    """
    Fetch project details from World Bank API with specified status filters.
    """
    print("fetching project details...")
    base_url = "https://search.worldbank.org/api/v3/projects"
    params = {
        'format': 'json',
        'rows': 500,
        'fl': 'id,project_name,status',
        'apilang': 'en'
    }
    
    all_projects = []
    offset = 0
    
    while True:
        params['os'] = offset
        try:
            response = requests.get(base_url, params=params)
            response.raise_for_status()
            data = response.json()
            projects = data.get('projects', {})
            
            if not projects:
                break
            
            for proj_id, project_data in projects.items():
                if isinstance(project_data, dict):
                    project_status = project_data.get('status')
                    project_name = project_data.get('project_name', 'N/A')
                    if project_status in status_filters:
                        all_projects.append({
                            'id': proj_id,
                            'name': project_name,
                            'status': project_status
                        })
            
            offset += len(projects)
            total_results = int(data.get('total', '0'))
            if offset >= total_results:
                break
                
        except requests.exceptions.RequestException as e:
            print(f"Error fetching projects: {e}")
            break
        except Exception as e:
            print(f"Unexpected error: {e}")
            break

    print(f"\nfetched successfully...")      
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