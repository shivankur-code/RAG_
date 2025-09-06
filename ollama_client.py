"""
Ollama client for text generation and image description.
"""

import logging
import requests
import base64
from utils import retry_with_backoff


logger = logging.getLogger(__name__)


class OllamaClient:
    """Client for Ollama API"""
    
    def __init__(self, base_url: str):
        self.base_url = base_url
    
    @retry_with_backoff
    def generate_text(self, model: str, prompt: str) -> str:
        """Generate text using Ollama"""
        try:
            response = requests.post(
                f"{self.base_url}/api/generate",
                json={
                    "model": model,
                    "prompt": prompt,
                    "stream": False
                },
                timeout=60
            )
            response.raise_for_status()
            return response.json().get("response", "")
        except Exception as e:
            logger.error(f"Ollama text generation failed: {e}")
            raise
    
    @retry_with_backoff
    def describe_image(self, model: str, image_path: str) -> str:
        """Describe image using Ollama vision model"""
        try:
            with open(image_path, "rb") as f:
                image_data = base64.b64encode(f.read()).decode()
            
            response = requests.post(
                f"{self.base_url}/api/generate",
                json={
                    "model": model,
                    "prompt": "Describe this image in detail, including objects, people, text, colors, and any other relevant information:",
                    "images": [image_data],
                    "stream": False
                },
                timeout=120
            )
            response.raise_for_status()
            return response.json().get("response", "")
        except Exception as e:
            logger.error(f"Ollama image description failed: {e}")
            raise
    
    def check_health(self) -> bool:
        """Check if Ollama is running"""
        try:
            response = requests.get(f"{self.base_url}/api/tags", timeout=5)
            return response.status_code == 200
        except Exception:
            return False
