"""
Configuration module for the RAG system.
"""

import os
from dataclasses import dataclass


@dataclass
class Config:
    """System configuration"""
    base_dir: str = "./data"
    db_path: str = "./rag_system.db"
    embedding_model: str = "all-MiniLM-L6-v2"
    text_chunk_size: int = 512
    text_overlap: int = 50
    ollama_base_url: str = "http://localhost:11434"
    ollama_text_model: str = "llama2"
    ollama_vision_model: str = "llava"
    max_workers: int = 4
    log_level: str = "INFO"
    max_retries: int = 3
    retry_delay: float = 1.0
    
    @classmethod
    def from_env(cls) -> 'Config':
        """Load configuration from environment variables"""
        return cls(
            base_dir=os.getenv('RAG_BASE_DIR', cls.base_dir),
            db_path=os.getenv('RAG_DB_PATH', cls.db_path),
            embedding_model=os.getenv('RAG_EMBEDDING_MODEL', cls.embedding_model),
            text_chunk_size=int(os.getenv('RAG_TEXT_CHUNK_SIZE', cls.text_chunk_size)),
            text_overlap=int(os.getenv('RAG_TEXT_OVERLAP', cls.text_overlap)),
            ollama_base_url=os.getenv('OLLAMA_BASE_URL', cls.ollama_base_url),
            ollama_text_model=os.getenv('OLLAMA_TEXT_MODEL', cls.ollama_text_model),
            ollama_vision_model=os.getenv('OLLAMA_VISION_MODEL', cls.ollama_vision_model),
            max_workers=int(os.getenv('RAG_MAX_WORKERS', cls.max_workers)),
            log_level=os.getenv('RAG_LOG_LEVEL', cls.log_level),
            max_retries=int(os.getenv('RAG_MAX_RETRIES', cls.max_retries)),
            retry_delay=float(os.getenv('RAG_RETRY_DELAY', cls.retry_delay)),
        )
