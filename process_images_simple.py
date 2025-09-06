#!/usr/bin/env python3
"""
Script to process images using a simple pipeline strategy to avoid distributed queue issues
"""

import os
import sys
import logging
from pathlib import Path

# Add the current directory to sys.path
sys.path.insert(0, os.path.abspath('.'))

from config import Config
from pipeline import RAGPipeline

# Set up logging
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')
logger = logging.getLogger(__name__)

def main():
    # Load config
    config = Config.from_env()
    
    # Initialize pipeline with basic strategy (no distributed workers)
    logger.info("Initializing RAG pipeline with basic strategy...")
    pipeline = RAGPipeline(
        config,
        use_stateless=False,  # Use simpler stateful pipeline
        use_distributed=False,  # No distributed workers
        pipeline_strategy="basic"
    )
    
    # Process user_a images
    user_id = "user_a"
    images_dir = Path(f"data/{user_id}/images")
    
    if not images_dir.exists():
        logger.error(f"Images directory {images_dir} does not exist")
        return
    
    # Get all image files
    image_extensions = {'.jpg', '.jpeg', '.png', '.gif', '.bmp', '.tiff'}
    image_files = [f for f in images_dir.iterdir() 
                   if f.is_file() and f.suffix.lower() in image_extensions]
    
    logger.info(f"Found {len(image_files)} images in {images_dir}")
    
    # Process each image using the simple pipeline method
    success_count = 0
    for i, image_file in enumerate(image_files, 1):
        logger.info(f"Processing {i}/{len(image_files)}: {image_file.name}")
        try:
            # Use the pipeline's process_file method
            pipeline.process_file(user_id, str(image_file))
            logger.info(f"  ✓ Successfully processed {image_file.name}")
            success_count += 1
        except Exception as e:
            logger.error(f"  ✗ Error processing {image_file.name}: {e}")
    
    logger.info(f"Processing complete: {success_count}/{len(image_files)} images processed successfully")

if __name__ == "__main__":
    main()
