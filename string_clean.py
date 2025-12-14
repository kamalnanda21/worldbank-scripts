import wordninja

def fix_distorted_text(text):
    # Remove spaces to simulate how words get squished/distorted
    text_no_spaces = text.replace(" ", "")

    # Use wordninja to smartly split the merged text into real English words
    words = wordninja.split(text_no_spaces)

    # Join with proper spaces
    return ' '.join(words)

def clean_description(text: str) -> str:
    """
    Remove everything before the last slash and apply common corrections.
    Handles different slash formats (with or without spaces).
    
    Args:
        text: The input text to clean
        
    Returns:
        The cleaned description text after the last slash
    """
    # Handle empty or None values
    if not text or not isinstance(text, str):
        return ""
    
    # Normalize spaces around slashes to handle variations like ' / ' or '/ ' or ' /'
    # This preserves the slash but makes detection more consistent
    text = text.replace(' / ', '/').replace('/ ', '/').replace(' /', '/')
    
    # Find the position of the last '/' character
    last_slash_index = text.rfind('/')
    if last_slash_index != -1:
        text = text[last_slash_index + 1:].strip()
    
    return text

# Example
distorted = "pre paration of the commercial t ransaction manual (ctm)"
slash_string = "DORJILUNG/CPD/16(14)/2024 / Hiring of Consultant for Designing of Abutments for 2 Nos. of Bailey Bridges.s"
slash_fixed = clean_description(slash_string)
print(slash_fixed)
# fixed = fix_distorted_text(distorted)
# print(fixed)