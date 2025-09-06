#!/usr/bin/env python3
"""
Script to process all images in user_a directory through the pipeline
"""

import os
import sys
from pathlib import Path

# Add the current directory to sys.path
sys.path.insert(0, os.path.abspath('.'))

from pipeline import process_document

def main():
    user_id = "user_a"
    images_dir = Path(f"data/{user_id}/images")
    
    if not images_dir.exists():
        print(f"Images directory {images_dir} does not exist")
        return
    
    # Get all image files
    image_extensions = {'.jpg', '.jpeg', '.png', '.gif', '.bmp', '.tiff'}
    image_files = [f for f in images_dir.iterdir() 
                   if f.is_file() and f.suffix.lower() in image_extensions]
    
    print(f"Found {len(image_files)} images in {images_dir}")
    
    for i, image_file in enumerate(image_files, 1):
        print(f"\nProcessing {i}/{len(image_files)}: {image_file.name}")
        try:
            success = process_document(str(image_file), user_id)
            if success:
                print(f"  ✓ Successfully processed {image_file.name}")
            else:
                print(f"  ✗ Failed to process {image_file.name}")
        except Exception as e:
            print(f"  ✗ Error processing {image_file.name}: {e}")

if __name__ == "__main__":
    main()
