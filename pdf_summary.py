from tkinter import Image
import fitz  # PyMuPDF for text extraction
import pytesseract
from pdf2image import convert_from_path
import google.generativeai as genai
import requests
from io import BytesIO

class PDFSummarizer:
    def __init__(self, api_key):
        self.api_key = api_key
        genai.configure(api_key=self.api_key)
        self.summaries = {}

    def extract_text_from_url(self, pdf_url):
        """Extracts text directly from a PDF URL without saving it locally."""
        try:
            print(f"Processing PDF: {pdf_url}")
            response = requests.get(pdf_url)
            response.raise_for_status()
            
            # Use BytesIO to create a file-like object in memory
            pdf_stream = BytesIO(response.content)
            
            # Open the PDF from the in-memory stream
            doc = fitz.open(stream=pdf_stream, filetype="pdf")
            text = ""
            for page in doc:
                text += page.get_text("text") + "\n"

            if not text.strip():
                print("No text found. Using OCR...")
                # For OCR, we need to convert pages to images
                images = []
                for page_num in range(len(doc)):
                    page = doc.load_page(page_num)
                    pix = page.get_pixmap()
                    img = Image.frombytes("RGB", [pix.width, pix.height], pix.samples)
                    images.append(img)
                
                for img in images:
                    text += pytesseract.image_to_string(img) + "\n"
            
            doc.close()
            return text.strip()
        except Exception as e:
            print(f"Error extracting text from {pdf_url}: {e}")
            return ""

    def summarize_text(self, document_text):
        """Summarizes the extracted document text using Gemini."""
        if not document_text:
            return "No text found to summarize."

        try:
            # Using a model with better free tier limits
            model = genai.GenerativeModel(model_name="models/gemini-1.5-flash-8b")
            
            prompt = (
                "You are a summarization bot. Read the following document and provide a clear summary:\n\n"
                f"{document_text[:3000]}\n\n"
                "Summarize the key points in concise bullet points or paragraphs."
            )
            response = model.generate_content(prompt)
            return response.text
        except Exception as e:
            return f"Error during summarization: {e}"

    def summarize(self, pp_url=None, pid_url=None, pad_url=None):
        """Summarize one or more documents from their URLs."""
        # Process each URL if provided
        if pp_url:
            print("Processing Procurement Plan...")
            document_text = self.extract_text_from_url(pp_url)
            self.summaries['Procurement Plan'] = self.summarize_text(document_text)
            
        if pid_url:
            print("Processing Project Information Document...")
            document_text = self.extract_text_from_url(pid_url)
            self.summaries['Project Information Document'] = self.summarize_text(document_text)
            
        if pad_url:
            print("Processing Project Appraisal Document...")
            document_text = self.extract_text_from_url(pad_url)
            self.summaries['Project Appraisal Document'] = self.summarize_text(document_text)
        
        return self.get_summaries()
    
    def get_summaries(self):
        """Returns all generated summaries."""
        if not self.summaries:
            return "No documents were provided to summarize."
        
        result = ""
        for doc_type, summary in self.summaries.items():
            result += f"\n\n--- {doc_type} Summary ---\n\n{summary}"
            
        return result.strip()

if __name__ == "__main__":
    # Example usage with URLs
    api_key = "AIzaSyDL8P5z5BLGaW_pDv0-63gjwBwZs_AhhHo"  # kamal's API key 
    #(you can also use this API key - AIzaSyDsrM_Bv0htt6cagzy3qZA4K2fcgPPHHjQ)
    
    # Example URL
    # pid_url = "http://documents.worldbank.org/curated/en/099121323020019454/pdf/P181463081a5a3030a9c70eb662c72dda2.pdf"
    pp_url = "http://documents.worldbank.org/curated/en/099091124080028723/pdf/P18146316961050141b79f12bb8f67798e2.pdf"
    # pad_url = "http://documents.worldbank.org/curated/en/099111224161533219/pdf/BOSIB1933fc28c0071b84713b1e8fe21ed4.pdf"
    
    # Create the summarizer
    summarizer = PDFSummarizer(api_key=api_key)
    
    # You can pass any combination of URLs
    summary = summarizer.summarize(
        pp_url=pp_url,
        # pid_url=pid_url,
        # pad_url=pad_url
    )
    
    print(summary)