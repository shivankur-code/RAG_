"""
Vector store for managing embeddings with FAISS.
"""

import os
import pickle
import logging
from pathlib import Path
from typing import List, Dict
import numpy as np
import faiss


logger = logging.getLogger(__name__)


class VectorStore:
    """FAISS-based vector storage per user"""
    
    def __init__(self, dimension: int, base_dir: str):
        self.dimension = dimension
        self.base_dir = Path(base_dir)
        self.base_dir.mkdir(exist_ok=True)
        self.indexes = {}  # user_id -> faiss index
        self.metadata = {}  # user_id -> list of chunk metadata
        logger.info(f"VectorStore initialized with dimension {dimension} at {base_dir}")
        
    def _get_index_path(self, user_id: str) -> str:
        return str(self.base_dir / f"{user_id}.faiss")
    
    def _get_metadata_path(self, user_id: str) -> str:
        return str(self.base_dir / f"{user_id}_metadata.pkl")
    
    def load_user_index(self, user_id: str):
        """Load user's index from disk"""
        index_path = self._get_index_path(user_id)
        metadata_path = self._get_metadata_path(user_id)
        
        if os.path.exists(index_path):
            logger.info(f"Loading existing index for user {user_id}")
            self.indexes[user_id] = faiss.read_index(index_path)
            if os.path.exists(metadata_path):
                with open(metadata_path, 'rb') as f:
                    self.metadata[user_id] = pickle.load(f)
            else:
                self.metadata[user_id] = []
        else:
            logger.info(f"Creating new index for user {user_id}")
            self.indexes[user_id] = faiss.IndexFlatIP(self.dimension)
            self.metadata[user_id] = []
    
    def save_user_index(self, user_id: str):
        """Save user's index to disk"""
        if user_id not in self.indexes:
            return
            
        index_path = self._get_index_path(user_id)
        metadata_path = self._get_metadata_path(user_id)
        
        faiss.write_index(self.indexes[user_id], index_path)
        with open(metadata_path, 'wb') as f:
            pickle.dump(self.metadata[user_id], f)
        
        logger.debug(f"Saved index for user {user_id}")
    
    def add_embeddings(self, user_id: str, embeddings: np.ndarray, chunk_metadata: List[Dict]):
        """Add embeddings for a user"""
        if user_id not in self.indexes:
            self.load_user_index(user_id)
        
        # Normalize embeddings for cosine similarity
        faiss.normalize_L2(embeddings)
        
        self.indexes[user_id].add(embeddings)
        self.metadata[user_id].extend(chunk_metadata)
        self.save_user_index(user_id)
        
        logger.info(f"Added {len(embeddings)} embeddings for user {user_id}")
    
    def search(self, user_id: str, query_embedding: np.ndarray, top_k: int) -> List[Dict]:
        """Search for similar embeddings"""
        if user_id not in self.indexes:
            self.load_user_index(user_id)
        
        if self.indexes[user_id].ntotal == 0:
            logger.warning(f"No embeddings found for user {user_id}")
            return []
        
        # Normalize query embedding
        query_embedding = query_embedding.reshape(1, -1)
        faiss.normalize_L2(query_embedding)
        
        scores, indices = self.indexes[user_id].search(
            query_embedding, 
            min(top_k, self.indexes[user_id].ntotal)
        )
        
        results = []
        for score, idx in zip(scores[0], indices[0]):
            if idx >= 0 and idx < len(self.metadata[user_id]):
                result = self.metadata[user_id][idx].copy()
                result['similarity_score'] = float(score)
                results.append(result)
        
        logger.debug(f"Found {len(results)} results for user {user_id}")
        return results
    
    def get_user_stats(self, user_id: str) -> Dict:
        """Get statistics for a user's index"""
        if user_id not in self.indexes:
            self.load_user_index(user_id)
        
        return {
            "total_embeddings": self.indexes[user_id].ntotal,
            "total_chunks": len(self.metadata[user_id]),
            "dimension": self.dimension
        }
