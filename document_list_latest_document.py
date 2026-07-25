import requests
from typing import Dict, List
from itertools import groupby
from operator import itemgetter
from datetime import datetime
from project_list_active_pipeline import fetch_worldbank_projects

import http_client

ROWS = 500  # page size for the documents endpoint

# Document types we care about, in the order the rest of the pipeline expects.
WANTED_DOC_TYPES = (
    'Procurement Plan',
    'Project Information Document',
    'Project Appraisal Document',
)

_DATE_FORMATS = (
    '%Y-%m-%dT%H:%M:%S',
    '%Y-%m-%d',
    '%m/%d/%Y',
    '%d-%b-%Y',
)


def parse_date(date_str: str) -> datetime:
    """
    Parse a document date to a naive datetime for comparison.

    The API returns ISO-8601 stamps such as '2025-02-05T00:00:00Z'. The old
    '%Y-%m-%d'-only parse failed on every one of those and returned
    datetime.min, which silently disabled all "keep the latest document"
    comparisons. Returns datetime.min only when the value is genuinely
    unparseable.
    """
    if not date_str:
        return datetime.min

    text = str(date_str).strip()
    if not text:
        return datetime.min

    # Python's fromisoformat handles 'Z' only from 3.11; normalise for safety.
    iso_text = text[:-1] + '+00:00' if text.endswith('Z') else text
    try:
        parsed = datetime.fromisoformat(iso_text)
        # Drop tzinfo so naive and aware values stay comparable.
        return parsed.replace(tzinfo=None)
    except ValueError:
        pass

    for fmt in _DATE_FORMATS:
        try:
            return datetime.strptime(text, fmt).replace(tzinfo=None)
        except ValueError:
            continue

    return datetime.min

def fetch_project_documents(project: Dict[str, str], existing_docs: List[Dict] = None) -> Dict[str, str]:
    """
    Fetch document IDs and additional fields for a specific project ID.
    Compares with existing documents to only keep the latest versions.
    
    Args:
        project: Dictionary containing project details
        existing_docs: List of existing documents for comparison (optional)
    """
    base_url = "https://search.worldbank.org/api/v2/wds"
    params = {
        'format': 'json',
        'includepublicdocs': 1,
        'fl': 'docna,lang,docty,repnb,docdt,doc_authr,available_in,display_title,pdfurl',
        'rows': ROWS,
        'proid': project['id'],
        'apilang': 'en',
        'fct': 'countryname'
    }

    offset = 0
    total_results = None

    # Create a dictionary of existing documents with their dates
    existing_doc_dates = {}
    if existing_docs:
        for doc in existing_docs:
            doc_type = doc['docty']
            doc_date = parse_date(doc['docdt'])
            if doc_type not in existing_doc_dates or doc_date > parse_date(existing_doc_dates[doc_type]['docdt']):
                existing_doc_dates[doc_type] = doc

    while True:
        page_params = dict(params, os=offset)
        # Let a failure propagate: the caller records the project as failed and
        # retries it, instead of quietly keeping a half-fetched document list.
        data = http_client.get_json(
            base_url,
            params=page_params,
            context=f"documents for {project['id']} offset={offset}",
        )

        documents = data.get('documents', {})
        if not documents:
            break

        for doc_id, doc_data in documents.items():
            # The response embeds a 'facets' entry alongside the documents;
            # skipping non-dict values keeps it out of the results.
            if not isinstance(doc_data, dict):
                continue
            if doc_data.get('docty') not in WANTED_DOC_TYPES:
                continue

            doc_info = {
                'id': doc_id,
                'display_title': ' '.join(doc_data.get('display_title', '')
                                        .strip()
                                        .replace('\n', ' ')
                                        .replace('\r', ' ')
                                        .replace('- ', '-')
                                        .replace(' -', '-')
                                        .split()),
                'pdfurl': doc_data.get('pdfurl', ''),
                'docty': doc_data.get('docty'),
                'docdt': doc_data.get('docdt', '')
            }

            # Keep only the most recent document of each type.
            doc_type = doc_info['docty']
            new_date = parse_date(doc_info['docdt'])

            if doc_type in existing_doc_dates:
                existing_date = parse_date(existing_doc_dates[doc_type]['docdt'])
                if new_date > existing_date:
                    # Replace existing document with new one
                    existing_doc_dates[doc_type] = doc_info
            else:
                # Add new document type
                existing_doc_dates[doc_type] = doc_info

        if total_results is None:
            total_results = int(data.get('total', '0') or 0)

        # Advance by the page size. 'documents' also contains a 'facets' entry,
        # so len(documents) overshoots by one per page and skips records.
        offset += ROWS
        if not total_results or offset >= total_results:
            break

    # Get the latest documents (either existing or new)
    latest_docs = list(existing_doc_dates.values())
    
    # Sort by document type and date for consistency
    latest_docs.sort(key=lambda x: (x['docty'], x['docdt']), reverse=True)

    return {
        "id": project['id'],
        "name": project['name'],
        "status": project['status'],
        "documents": latest_docs
    }

def get_batches(data: List[Dict[str, str]], batch_size: int) -> List[List[Dict[str, str]]]:
    """
    Splits a list of data into batches of given batch_size.
    """
    return [data[i:i + batch_size] for i in range(0, len(data), batch_size)]

if __name__ == "__main__":
    print("Fetching all documents with Procurement Plan and Project Information Document Status...")
    
    # Get projects first (using the existing function)
    projects = fetch_worldbank_projects(['Pipeline', 'Active'])
    print(f"\nFound {len(projects)} total projects")
    
    # --- New Batch Processing Section ---
    # Without affecting any core logic, we split the projects into batches.
    # Here, we choose a batch size of 50 (similar to processing first 50 projects),
    # but you can adjust the batch size as needed.
    BATCH_SIZE = 50
    batches = get_batches(projects, BATCH_SIZE)
    
    # Process projects and maintain document history
    project_document_history = {}
    
    # Loop through each batch
    for batch_index, batch in enumerate(batches, start=1):
        print(f"\nProcessing batch {batch_index} with {len(batch)} projects:")
        for i, project in enumerate(batch, 1):
            # Get existing documents for this project if any
            existing_docs = project_document_history.get(project['id'], {}).get('documents', [])
            
            # Fetch new documents, comparing with existing ones
            project_docs = fetch_project_documents(project, existing_docs)
            
            # Update document history
            project_document_history[project['id']] = project_docs
            
            print(f"\nProject {i} in batch {batch_index}:")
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
        # If you wish to process only the first batch (to mimic previous behavior on first 50 projects),
        # uncomment the next line.
        # break