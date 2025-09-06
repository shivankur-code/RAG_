"""
Utility functions for the RAG system.
"""

import hashlib
import logging
import time
from typing import Callable, Any


def generate_id(*args) -> str:
    """Generate unique ID from arguments"""
    content = "|".join(str(arg) for arg in args)
    return hashlib.sha256(content.encode()).hexdigest()


def get_file_hash(filepath: str) -> str:
    """Get SHA256 hash of file"""
    hash_sha256 = hashlib.sha256()
    try:
        with open(filepath, "rb") as f:
            for chunk in iter(lambda: f.read(4096), b""):
                hash_sha256.update(chunk)
        return hash_sha256.hexdigest()
    except Exception as e:
        logger = logging.getLogger(__name__)
        logger.error(f"Error hashing file {filepath}: {e}")
        return ""


def retry_with_backoff(func: Callable, max_retries: int = 3, delay: float = 1.0) -> Callable:
    """Retry decorator with exponential backoff"""
    def wrapper(*args, **kwargs) -> Any:
        logger = logging.getLogger(__name__)
        for attempt in range(max_retries):
            try:
                return func(*args, **kwargs)
            except Exception as e:
                if attempt == max_retries - 1:
                    raise e
                wait_time = delay * (2 ** attempt)
                logger.warning(f"Attempt {attempt + 1} failed: {e}. Retrying in {wait_time}s...")
                time.sleep(wait_time)
    return wrapper


def setup_logging(log_level: str = "INFO") -> logging.Logger:
    """Setup structured logging with extensive debug information"""
    
    # Create custom formatter with more debug information
    formatter = logging.Formatter(
        '%(asctime)s - %(name)s - %(levelname)s - %(filename)s:%(lineno)d - %(funcName)s() - %(message)s',
        datefmt='%Y-%m-%d %H:%M:%S'
    )
    
    # Create file handler with debug information
    file_handler = logging.FileHandler('rag_system.log', mode='a', encoding='utf-8')
    file_handler.setFormatter(formatter)
    
    # Create console handler with same formatting
    console_handler = logging.StreamHandler()
    console_handler.setFormatter(formatter)
    
    # Configure root logger
    root_logger = logging.getLogger()
    root_logger.setLevel(getattr(logging, log_level))
    
    # Clear existing handlers to avoid duplicates
    for handler in root_logger.handlers[:]:
        root_logger.removeHandler(handler)
    
    # Add our handlers
    root_logger.addHandler(file_handler)
    root_logger.addHandler(console_handler)
    
    # Set specific loggers to DEBUG level when requested
    if log_level == "DEBUG":
        debug_loggers = [
            'pipeline', 'models', 'file_watcher', 'text_processor', 
            'image_processor', 'embedding_service', 'vector_store',
            'ollama_client', 'api', 'terminal', 'utils'
        ]
        for logger_name in debug_loggers:
            logging.getLogger(logger_name).setLevel(logging.DEBUG)
    
    logger = logging.getLogger(__name__)
    logger.info(f"Logging configured at {log_level} level")
    logger.debug(f"Debug logging enabled for extensive troubleshooting")
    
    return logger
