import fitz  # PyMuPDF for text extraction
 
def extract_pdo_section(pdf_path):
    # Open the PDF
    doc = fitz.open(pdf_path)
   
    # Extract text from all pages
    full_text = "\n".join([page.get_text("text") for page in doc])
   
    # Find the second occurrence of "Proposed Development Objective(s)"
    search_term = "Proposed Development Objective(s)"
    start_pos = -1
    count = 0
 
    for _ in range(2):  # Find the second occurrence
        start_pos = full_text.find(search_term, start_pos + 1)
        if start_pos == -1:
            print("Second occurrence of 'Proposed Development Objective(s)' not found.")
            return None
 
    # Find the position of "CONTACT POINT"
    end_pos = full_text.find("D. ", start_pos)
    if end_pos == -1:
        print("'D. Project Description' not found.")
        return None
 
    # Extract text between the second "Proposed Development Objective(s)" and "CONTACT POINT"
    extracted_text = full_text[start_pos:end_pos]
   
    return extracted_text
 
 
def extract_contact_section(pdf_path):
    doc = fitz.open(pdf_path)
    full_text = "\n".join([page.get_text("text") for page in doc])

    search_term = "CONTACT POINT"
    start_pos = full_text.find(search_term)
    if start_pos == -1:
        print("CONTACT POINT not found.")
        return None

    end_pos = full_text.find("Approved By", start_pos)
    if end_pos == -1:
        print("'Approved By' not found.")
        return None

    extracted_text = full_text[start_pos:end_pos]
    return extracted_text
 
if __name__ == "__main__":
    pdf_path = "C:\\Users\\WC544QK\\OneDrive - EY\\Desktop\\worldbank\\project_information_document.pdf"
    output_txt = "extracted_sections.txt"
 
    extracted_text = extract_pdo_section(pdf_path)
    print(extracted_text)
    extracted_contact_text = extract_contact_section(pdf_path)
    print(extracted_contact_text)