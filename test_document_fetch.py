import json
from datetime import datetime, timedelta
from document_list_latest_document import fetch_project_documents

# Modify the create_test_project function to test different projects
def create_test_project():
    return {
        'id': 'P178722',  # Try different project IDs
        'name': 'South Asia Regional Energy Integration: Nepal Upper Arun Hydroelectric Project SOP1',
        'status': 'Pipeline'
    }

def test_document_updates():
    """Test the document update functionality"""
    
    # Test Case 1: Initial fetch with no existing documents
    print("\nTest Case 1: Initial fetch")
    print("-" * 50)
    
    project = create_test_project()
    result = fetch_project_documents(project)
    
    print(f"Initial documents found: {len(result['documents'])}")
    for doc in result['documents']:
        print(f"Document Type: {doc['docty']}")
        print(f"Date: {doc['docdt']}")
        print(f"Title: {doc['display_title']}\n")
    
    # Save initial documents for comparison
    initial_docs = result['documents']
    
    # Test Case 2: Fetch with existing documents
    print("\nTest Case 2: Fetch with existing documents")
    print("-" * 50)
    
    result_with_existing = fetch_project_documents(project, initial_docs)
    
    print(f"Documents after second fetch: {len(result_with_existing['documents'])}")
    for doc in result_with_existing['documents']:
        print(f"Document Type: {doc['docty']}")
        print(f"Date: {doc['docdt']}")
        print(f"Title: {doc['display_title']}\n")
    
    # Compare documents
    print("\nDocument Comparison:")
    print("-" * 50)
    print(f"Initial document count: {len(initial_docs)}")
    print(f"Updated document count: {len(result_with_existing['documents'])}")
    
    # Check for any changes
    changed_docs = []
    for new_doc in result_with_existing['documents']:
        matching_old_doc = next((doc for doc in initial_docs if doc['docty'] == new_doc['docty']), None)
        if matching_old_doc and matching_old_doc['docdt'] != new_doc['docdt']:
            changed_docs.append({
                'type': new_doc['docty'],
                'old_date': matching_old_doc['docdt'],
                'new_date': new_doc['docdt']
            })
    
    if changed_docs:
        print("\nDocuments that were updated:")
        for change in changed_docs:
            print(f"Document Type: {change['type']}")
            print(f"Old Date: {change['old_date']}")
            print(f"New Date: {change['new_date']}\n")
    else:
        print("\nNo documents were updated")

if __name__ == "__main__":
    print("Starting document update tests...")
    test_document_updates()