"""
RAG System - A production-ready system for chat with drive files.
"""

from config import Config
from pipeline import RAGPipeline
from api import create_app
from terminal import TerminalInterface

__version__ = "1.0.0"
__all__ = ["Config", "RAGPipeline", "create_app", "TerminalInterface"]
