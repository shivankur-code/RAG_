#!/usr/bin/env python3
"""
Test the RAG system search functionality for user_a
"""

import os
import sys
sys.path.insert(0, os.path.abspath('.'))

from config import Config
from embedding_service import EmbeddingService  
from vector_store import VectorStore

def main():
    # Load config
    config = Config.from_env()
    
    # Initialize services
    embedding_service = EmbeddingService(config.embedding_model)
    vector_store = VectorStore(embedding_service.dimension, config.base_dir + "/vectors")
    
    # Test search
    user_id = "user_a"
    query = "skateboard"
    
    print(f"Searching for '{query}' in user_a data...")
    
    # Get query embedding
    query_embedding = embedding_service.embed_single_text(query)
    
    # Search
    results = vector_store.search(user_id, query_embedding, top_k=5)
    
    print(f"Found {len(results)} results:")
    for i, result in enumerate(results, 1):
        print(f"\n{i}. Similarity: {result['similarity_score']:.3f}")
        print(f"   Content: {result.get('content', 'N/A')[:200]}...")

if __name__ == "__main__":
    main()
