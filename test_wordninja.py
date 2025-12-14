import sys
import os

print("Python executable:", sys.executable)
print("Python path:", sys.path)

try:
    import wordninja
    print("Wordninja imported successfully!")
    print("Location:", wordninja.__file__)
    
    # Test wordninja
    test = "pendingimplementation"
    result = wordninja.split(test)
    print(f"Test split: {test} -> {' '.join(result)}")
except ImportError as e:
    print("Failed to import wordninja:", e)