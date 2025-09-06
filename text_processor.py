"""
Text processing components for the RAG system.
"""

import logging
from typing import List, Dict, Any
from datetime import datetime
import nltk
from nltk.tokenize import sent_tokenize


logger = logging.getLogger(__name__)

# Download required NLTK data
try:
    nltk.data.find('tokenizers/punkt')
except LookupError:
    nltk.download('punkt')


class TextProcessor:
    """Process text files"""
    
    def __init__(self, chunk_size: int = 512, overlap: int = 50):
        self.chunk_size = chunk_size
        self.overlap = overlap
    
    def clean_text(self, text: str) -> str:
        """Clean and normalize text"""
        # Remove excessive whitespace
        text = ' '.join(text.split())
        # Remove non-printable characters
        text = ''.join(char for char in text if char.isprintable() or char.isspace())
        return text.strip()
    
    def chunk_text(self, text: str) -> List[Dict[str, Any]]:
        """Split text into overlapping chunks"""
        sentences = sent_tokenize(text)
        chunks = []
        current_chunk = ""
        current_start = 0
        sentence_start = 0
        
        for sentence in sentences:
            if len(current_chunk) + len(sentence) <= self.chunk_size:
                if current_chunk:
                    current_chunk += " "
                current_chunk += sentence
            else:
                if current_chunk:
                    chunks.append({
                        "content": current_chunk,
                        "start_char": current_start,
                        "end_char": current_start + len(current_chunk)
                    })
                
                # Start new chunk with overlap
                current_chunk = sentence
                current_start = sentence_start
            
            sentence_start += len(sentence) + 1
        
        # Add final chunk
        if current_chunk:
            chunks.append({
                "content": current_chunk,
                "start_char": current_start,
                "end_char": current_start + len(current_chunk)
            })
        
        return chunks
    
    def process_file(self, filepath: str) -> Dict[str, Any]:
        """Process a text file"""
        try:
            with open(filepath, 'r', encoding='utf-8', errors='ignore') as f:
                content = f.read()
            
            cleaned_content = self.clean_text(content)
            chunks = self.chunk_text(cleaned_content)
            
            return {
                "original_content": content,
                "cleaned_content": cleaned_content,
                "chunks": chunks,
                "metadata": {
                    "file_size": len(content),
                    "num_chunks": len(chunks),
                    "processed_at": datetime.utcnow().isoformat()
                }
            }
        except Exception as e:
            logger.error(f"Error processing text file {filepath}: {e}")
            raise
