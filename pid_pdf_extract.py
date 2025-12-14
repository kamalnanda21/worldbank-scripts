from document_list_latest_document import fetch_project_documents, fetch_worldbank_projects
import PyPDF2
import urllib.request
import io
import re
from typing import List, Dict

def is_waste_line(line: str) -> bool:
    """
    Determine if a line is considered waste (e.g., header/footer, project title,
    page numbering, dates, or note lines) that should be excluded.
    """
    # Skip lines with "The World Bank"
    if "The World Bank" in line:
        return True
    # Skip lines that contain page numbering info (expanded pattern)
    # Matches both "Page 9 of 9" and "Page 9;" patterns
    if re.search(r'\bPage\s+\d+\b', line):
        return True
    # Skip lines that look like a date
    if re.search(r'(January|February|March|April|May|June|July|August|September|October|November|December)\s+\d{1,2},\s+\d{4}', line):
        return True
    # Skip lines that contain a project ID (expanded to handle variations)
    if re.search(r'\(P\d+\)|\bP\d+\b', line):
        return True
    # Skip lines containing specific project headers or references
    if re.search(r'JUST\s+in\s+[A-Za-z]+|Project\s+Information\s+Document', line):
        return True
    # Skip lines containing program/project names with phase/area descriptions
    if re.search(r'(Program|Project|Area|Phased)\s', line) and len(line.split()) > 3:
        return True
    # Skip empty lines or lines containing only "Implementing Agencies:"
    if not line.strip() or line.strip() == "Implementing Agencies:":
        return True
    # Skip note lines
    if line.startswith("Note to Task Team:") or line.startswith("Note :"):
        return True
    if "Delete this note" in line:
        return True
    return False

def clean_agency_lines(lines: List[str]) -> List[str]:
    """
    Remove waste lines from the list of lines.
    """
    clean_lines = [line for line in lines if not is_waste_line(line)]
    
    # Further post-process each line to remove any remaining header information
    processed_lines = [post_process_agency_line(line) for line in clean_lines]
    
    # Remove any empty lines that might have resulted from post-processing
    return [line for line in processed_lines if line.strip()]

def post_process_agency_line(line: str) -> str:
    """
    Post-process an agency line to remove any remaining headers or unwanted text.
    """
    # Remove "Page X;" pattern and anything before it
    if re.search(r'\bPage\s+\d+\b', line):
        # Find the last occurrence of "Page X" and take everything after it
        page_matches = list(re.finditer(r'\bPage\s+\d+[;,]?\s*', line))
        if page_matches:
            last_match = page_matches[-1]
            line = line[last_match.end():].strip()
    
    # Remove project references like "PROJECT (PXXXXXX);"
    line = re.sub(r'[A-Za-z\s-]+\s+\(P\d+\)[;,]?\s*', '', line)
    
    # Remove specific patterns like "JUST in Armenia;"
    line = re.sub(r'JUST\s+in\s+[A-Za-z]+[;,]?\s*', '', line)
    
    # Remove "Implementing Agencies:" and anything before it
    if "Implementing Agencies:" in line:
        line = line.split("Implementing Agencies:")[-1].strip()
    
    # Remove program/project names often appearing at the top of the agencies section
    program_match = re.search(r'^([A-Za-z\s-]+?(Program|Project|Area|Initiative)[A-Za-z\s-]*?)\s', line)
    if program_match and len(program_match.group(1).split()) > 2:
        line = line[program_match.end():].strip()
    
    return line.strip()

def extract_implementing_agencies(pdf_content: bytes) -> List[str]:
    """
    Extract the Implementing Agencies section from the PDF content.
    Combines all pages, finds the last occurrence of 'Implementing Agencies',
    and returns the subsequent lines until a stop marker is found.
    Then cleans out header/footer waste lines.
    """
    agencies = []
    try:
        pdf_file = io.BytesIO(pdf_content)
        pdf_reader = PyPDF2.PdfReader(pdf_file)
        full_text = ""
        for page in pdf_reader.pages:
            page_text = page.extract_text()
            if page_text:
                full_text += page_text + "\n"
        
        # Find the last occurrence of "Implementing Agencies"
        idx = full_text.rfind("Implementing Agencies")
        if idx == -1:
            return agencies  # Return empty list if not found
        
        block_text = full_text[idx + len("Implementing Agencies"):]
        
        # Define potential stop markers that indicate the end of the agencies block.
        stop_markers = ["FOR MORE INFORMATION CONTACT", "CONTACT POINT", "APPROVAL"]
        for marker in stop_markers:
            marker_idx = block_text.find(marker)
            if marker_idx != -1:
                block_text = block_text[:marker_idx]
                break

        # Skip the first few lines if they contain project information
        # This helps remove project title, project ID, and page numbers that 
        # often appear right after "Implementing Agencies"
        lines = block_text.split('\n')
        clean_lines = []
        
        # Skip lines until we find a line that looks like an actual implementing agency
        skipping = True
        for line in lines:
            stripped_line = line.strip()
            if not stripped_line:
                continue
                
            # Check if the line contains project ID or page number - these are waste lines
            if (re.search(r'\(P\d+\)', stripped_line) or 
                re.search(r'\bPage\s+\d+\b', stripped_line) or
                stripped_line == ":" or
                "Program" in stripped_line and len(stripped_line.split()) > 3):
                continue
                
            # If we've found a line that looks like a ministry or organization, stop skipping
            if (("Ministry" in stripped_line or 
                 "Agency" in stripped_line or 
                 "Department" in stripped_line or
                 "Authority" in stripped_line or
                 "Commission" in stripped_line) and
                not re.search(r'\(P\d+\)', stripped_line)):
                skipping = False
                
            if not skipping:
                clean_lines.append(stripped_line)
        
        # Clean lines to remove waste header/footer lines and notes
        agencies = clean_agency_lines(clean_lines)
        
        # If no ministries were found using the above approach, fall back to the original method
        if not agencies:
            lines = [line.strip() for line in block_text.split('\n') if line.strip() != '']
            agencies = clean_agency_lines(lines)
            
        return agencies
    except Exception as e:
        print(f"Error extracting implementing agencies: {e}")
        return agencies

def print_implementing_agencies(agencies: List[str]) -> None:
    """
    Helper function to print the Implementing Agencies information.
    """
    print("\nImplementing Agencies:")
    for line in agencies:
        print(line)
    print("-" * 80)

def get_pid_implementing_agencies() -> List[Dict]:
    """
    Get Implementing Agencies information from all Project Information Documents
    and print them as they are found.
    """
    projects = fetch_worldbank_projects(['Pipeline', 'Active'])
    print(f"Found {len(projects)} total projects")
    pid_agencies = []
    
    for i, project in enumerate(projects, 1):
        print(f"\nProcessing project {i}/{len(projects)}: {project['id']}")
        project_docs = fetch_project_documents(project)
        pid_docs = [doc for doc in project_docs['documents'] 
                    if doc['docty'] == 'Project Information Document']
        
        if pid_docs:
            for pid in pid_docs:
                print(f"Processing PID: {pid['display_title']}")
                try:
                    # response = urllib.request.urlopen(pid['pdfurl'])
                    # pdf_content = response.read()
                    headers = {'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36'}
                    req = urllib.request.Request(pid['pdfurl'], headers=headers)
                    response = urllib.request.urlopen(req)
                    pdf_content = response.read()
                    agencies = extract_implementing_agencies(pdf_content)
                    if agencies:
                        print("\nFound Implementing Agencies:")
                        print_implementing_agencies(agencies)
                        agency_info = {
                            'project_id': project['id'],
                            'project_name': project['name'],
                            'document_title': pid['display_title'],
                            'document_date': pid['docdt'],
                            'implementing_agencies': agencies
                        }
                        pid_agencies.append(agency_info)
                    else:
                        print("No Implementing Agencies information found in the document")
                except Exception as e:
                    print(f"Error processing document: {e}")
        else:
            print("No PID found for this project")
    
    print(f"\nTotal Implementing Agencies found: {len(pid_agencies)}")
    return pid_agencies

if __name__ == "__main__":
    print("Extracting Implementing Agencies information from Project Information Documents...")
    agencies_info = get_pid_implementing_agencies()