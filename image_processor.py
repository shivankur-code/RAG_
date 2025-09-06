"""
Image processing components for the RAG system.
"""

import os
import logging
from typing import Dict, Any
from datetime import datetime
from PIL import Image
from ollama_client import OllamaClient


logger = logging.getLogger(__name__)


class ImageProcessor:
    """Process image files"""
    
    def __init__(self, ollama_client: OllamaClient, vision_model: str):
        self.ollama_client = ollama_client
        self.vision_model = vision_model
    
    def process_file(self, filepath: str) -> Dict[str, Any]:
        """Process an image file"""
        try:
            # Validate image
            with Image.open(filepath) as img:
                width, height = img.size
                format_type = img.format
            
            # Generate description using Ollama
            description = self.ollama_client.describe_image(self.vision_model, filepath)
            
            return {
                "description": description,
                "chunks": [{
                    "content": description,
                    "start_char": 0,
                    "end_char": len(description)
                }],
                "metadata": {
                    "width": width,
                    "height": height,
                    "format": format_type,
                    "file_size": os.path.getsize(filepath),
                    "processed_at": datetime.utcnow().isoformat()
                }
            }
        except Exception as e:
            logger.error(f"Error processing image file {filepath}: {e}")
            raise
