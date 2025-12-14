import requests
from typing import Dict
from itertools import groupby
from operator import itemgetter
from project_list_active_pipeline import fetch_worldbank_projects

def fetch_project_documents(project: Dict[str, str]) -> Dict[str, str]:
    """
    Fetch document IDs and additional fields for a specific project ID.
    """
    base_url = "https://search.worldbank.org/api/v2/wds"
    params = {
        'format': 'json',
        'includepublicdocs': 1,
        'fl': 'docna,lang,docty,repnb,docdt,doc_authr,available_in,display_title,pdfurl',
        'rows': 500,
        'proid': project['id'],
        'apilang': 'en',
        'fct': 'countryname'
    }
    
    all_documents = []
    offset = 0
    
    while True:
        params['os'] = offset
        try:
            response = requests.get(base_url, params=params)
            response.raise_for_status()
            data = response.json()
            
            documents = data.get('documents', {})
            if not documents:
                break
            
            for doc_id, doc_data in documents.items():
                if isinstance(doc_data, dict) and (doc_data.get('docty') == 'Procurement Plan' or doc_data.get('docty') == 'Project Information Document' or doc_data.get('docty') == 'Project Appraisal Document'):
                    doc_info = {
                        'id': doc_id,
                        'display_title': ' '.join(doc_data.get('display_title', '')
                                                .strip()
                                                .replace('\n', ' ')
                                                .replace('\r', ' ')
                                                .replace('- ', '-')
                                                .replace(' -', '-')
                                                .split()),  # Split and join to handle multiple spaces
                        'pdfurl': doc_data.get('pdfurl', ''),
                        'docty':doc_data.get('docty'),
                        'docdt': doc_data.get('docdt', '')
                    }
                    all_documents.append(doc_info)
            
            offset += len(documents)
            total_results = int(data.get('total', '0'))
            if offset >= total_results:
                break
                
        except requests.exceptions.RequestException as e:
            print(f"Error fetching documents for project {project['id']}: {e}")
            break

    # Sort documents by docty and date
    sorted_docs = sorted(all_documents, key=lambda x: (x['docty'], x['docdt']), reverse=True)
    latest_docs = []

    # Keep only the latest document for each docty
    for docty, group in groupby(sorted_docs, key=lambda x: x['docty']):
        latest_docs.append(next(group))  # Take the first (latest) document from each group

    return {
        "id": project['id'],
        "name": project['name'],
        "status": project['status'],
        "documents": latest_docs
    }

if __name__ == "__main__":
    # Example usage
    print("Fetching all documents with Procurement Plan and Project Information Document Status...")
    
    # Get projects first
    projects = fetch_worldbank_projects(['Pipeline', 'Active'])
    print(f"\nFound {len(projects)} total projects")
    print("Processing first 5 projects for documents...")
    
    # Process first 5 projects
    for i, project in enumerate(projects[:50], 1):
        project_docs = fetch_project_documents(project)
        
        print(f"\nProject {i}/50:")
        print(f"ID: {project_docs['id']}")
        print(f"Name: {project_docs['name']}")
        print(f"Status: {project_docs['status']}")
        print(f"Number of documents found: {len(project_docs['documents'])}")
        
        # Print document details
        if project_docs['documents']:
            print("\nDocument details:")
            for doc in project_docs['documents']:
                print(f"- {doc['docty']}: {doc['display_title']}")
                print(f"  Date: {doc['docdt']}")
                print(f"  URL: {doc['pdfurl']}")
                print()