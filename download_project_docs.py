import os
import requests
import pdfplumber
import json
import pandas as pd
from io import BytesIO
from typing import Dict, List
from langdetect import detect
import urllib3
from document_list_latest_document import fetch_project_documents
from project_list_active_pipeline import fetch_worldbank_projects

# Disable SSL warnings
urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)

# Progress tracking file
PROGRESS_FILE = "download_progress.json"

GOOGLE_TRANSLATE_URL = "https://translate.googleapis.com/translate_a/single"

def load_progress():
    if os.path.exists(PROGRESS_FILE):
        with open(PROGRESS_FILE, 'r') as f:
            return json.load(f)
    return {"processed_projects": []}

def save_progress(progress):
    with open(PROGRESS_FILE, 'w') as f:
        json.dump(progress, f)

def sanitize_string(text: str) -> str:
    """
    Sanitize text by removing newlines, extra spaces, and converting to lowercase.
    """
    return " ".join(text.lower().strip().replace("\n", " ").split()) if isinstance(text, str) else ""

def translate_text(text: str) -> str:
    """
    Manually call Google Translate API using requests to bypass SSL issues.
    """
    text = sanitize_string(text)
    if not text:
        return ""  # Avoid translation errors for empty text
    
    try:
        detected_lang = detect(text)
        if detected_lang != 'en':
            params = {
                "client": "gtx",
                "sl": detected_lang,
                "tl": "en",
                "dt": "t",
                "q": text
            }
            response = requests.get(GOOGLE_TRANSLATE_URL, params=params, verify=False)
            response.raise_for_status()
            translated_text = response.json()[0][0][0]
            return translated_text
    except Exception as e:
        print(f"Translation error: {e} - Using original text.")
    return text  # Return original if translation fails

def has_pending_implementation(pdf_url: str) -> bool:
    """
    Check if the Procurement Plan PDF contains 'Pending Implementation' in the Consulting Firms table,
    even if the process status is in a different language.
    """
    try:
        response = requests.get(pdf_url, verify=False)  # Disable SSL verification
        response.raise_for_status()
        
        with pdfplumber.open(BytesIO(response.content)) as pdf:
            for page in pdf.pages:
                tables = page.extract_tables()
                if not tables:
                    print("Warning: No tables extracted from PDF.")
                    continue
                
                for table in tables:
                    if not table or len(table) < 2:
                        print("Warning: Skipping invalid or empty table.")
                        continue
                    
                    df = pd.DataFrame(table)
                    df = df.map(lambda x: sanitize_string(str(x)) if pd.notnull(x) else "")
                    
                    headers = df.iloc[0].dropna().tolist()
                    if any("consulting firms" in str(header).lower() for header in headers):
                        for index, row in df.iterrows():
                            for col in row:
                                if isinstance(col, str) and col.strip():  # Skip empty values
                                    detected_lang = detect(col)
                                    translated_text = col if detected_lang == 'en' else translate_text(col)
                                    
                                    if any(kw in translated_text.lower() for kw in [
                                        "pending implementation", "implementation pending",
                                        "pendingimplementation", "implementationpending"
                                    ]):
                                        return True
        return False
    except Exception as e:
        print(f"Error processing PDF: {e}")
        return False

def download_project_documents(project_docs: Dict[str, any], base_dir: str):
    """
    Download Procurement Plan PDFs only if they contain 'Pending Implementation'.
    Other document types (Project Information Document, Project Appraisal Document) are downloaded normally.
    """
    project_id = project_docs['id']
    project_dir = os.path.join(base_dir, project_id)
    os.makedirs(project_dir, exist_ok=True)
    
    for doc in project_docs['documents']:
        doc_type = doc.get('docty', 'Unknown_Type')
        pdf_url = doc.get('pdfurl', '')
        if not pdf_url:
            continue
        
        doc_date = doc.get('docdt', 'unknown_date').split('T')[0]
        filename = f"{project_id}_{doc_type.replace(' ', '_')}_{doc_date}.pdf"
        filepath = os.path.join(project_dir, filename)
        
        if os.path.exists(filepath):
            print(f"Already downloaded: {filename}")
            continue
        
        if doc_type == "Procurement Plan":
            if not has_pending_implementation(pdf_url):
                print(f"Skipping {doc_type} for {project_id}: No Pending Implementation found.")
                continue
        
        print(f"Downloading {doc_type}: {filename}")
        response = requests.get(pdf_url, stream=True, verify=False)  # Disable SSL verification
        response.raise_for_status()
        
        with open(filepath, 'wb') as file:
            for chunk in response.iter_content(chunk_size=8192):
                file.write(chunk)
        print(f"Successfully downloaded: {filename}")

def batch_download_documents(base_dir: str):
    """
    Download documents only if they contain 'Pending Implementation' for Procurement Plans,
    and normally download other document types.
    """
    os.makedirs(base_dir, exist_ok=True)
    progress = load_progress()
    
    print("Fetching projects...")
    projects = fetch_worldbank_projects(['Pipeline', 'Active'])
    print(f"Processing {len(projects)} projects...")
    
    for project in projects:
        project_id = project['id']
        if project_id in progress["processed_projects"]:
            print(f"Skipping already processed project: {project_id}")
            continue
        
        project_docs = fetch_project_documents(project)
        if project_docs.get('documents'):
            download_project_documents(project_docs, base_dir)
        
        progress["processed_projects"].append(project_id)
        save_progress(progress)

if __name__ == "__main__":
    base_directory = r"C:\\Users\\WC544QK\\OneDrive - EY\\Desktop\\worldbank\\downloaded_docs"
    batch_download_documents(base_directory)
    print("\nDownload process completed!")