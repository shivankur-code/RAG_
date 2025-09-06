"""
Enhanced vector store for managing embeddings with FAISS.
Maintains compatibility with existing interface while adding robust failure handling.
"""

import os
import pickle
import logging
import json
import shutil
import hashlib
import time
from pathlib import Path
from typing import List, Dict, Any, Optional
from datetime import datetime
from collections import OrderedDict
import numpy as np
import faiss
from contextlib import contextmanager

logger = logging.getLogger(__name__)


class VectorStoreException(Exception):
    """Base exception for vector store operations"""
    pass


class AlignmentError(VectorStoreException):
    """Raised when embedding-metadata alignment is broken"""
    pass


class VectorStore:
    """
    Enhanced FAISS-based vector storage per user with robust failure handling.
    
    This class maintains backward compatibility with the original VectorStore interface
    while adding enhanced error handling, validation, caching, and recovery features.
    """
    
    def __init__(self, dimension: int, base_dir: str, 
                 enable_validation: bool = True,
                 enable_backups: bool = True,
                 max_cache_size: int = 50,
                 max_file_size: int = 100 * 1024 * 1024):  # 100MB
        """
        Initialize enhanced vector store.
        
        Args:
            dimension: Embedding vector dimension
            base_dir: Base directory for storage
            enable_validation: Enable file validation and quarantine
            enable_backups: Enable automatic backups
            max_cache_size: Maximum number of user indexes to keep in memory
            max_file_size: Maximum file size for validation (bytes)
        """
        self.dimension = dimension
        self.base_dir = Path(base_dir)
        self.base_dir.mkdir(exist_ok=True)
        
        # Configuration
        self.enable_validation = enable_validation
        self.enable_backups = enable_backups
        self.max_cache_size = max_cache_size
        self.max_file_size = max_file_size
        
        # Storage
        self.indexes = OrderedDict()  # user_id -> faiss index (LRU cache)
        self.metadata = OrderedDict()  # user_id -> list of chunk metadata (LRU cache)
        
        # Create subdirectories
        (self.base_dir / "indexes").mkdir(exist_ok=True)
        (self.base_dir / "metadata").mkdir(exist_ok=True)
        if self.enable_backups:
            (self.base_dir / "backups").mkdir(exist_ok=True)
        if self.enable_validation:
            (self.base_dir / "quarantine").mkdir(exist_ok=True)
        
        # Initialize quarantine manager if validation is enabled
        self.quarantine_log = {}
        if self.enable_validation:
            self._load_quarantine_log()
        
        # Statistics
        self.stats = {
            'cache_hits': 0,
            'cache_misses': 0,
            'operations_count': 0,
            'errors_count': 0,
            'files_quarantined': 0
        }
        
        logger.info(f"Enhanced VectorStore initialized with dimension {dimension} at {base_dir}")
    
    def _load_quarantine_log(self):
        """Load quarantine log from disk"""
        quarantine_log_path = self.base_dir / "quarantine" / "quarantine_log.json"
        if quarantine_log_path.exists():
            try:
                with open(quarantine_log_path, 'r') as f:
                    self.quarantine_log = json.load(f)
            except Exception as e:
                logger.warning(f"Failed to load quarantine log: {e}")
                self.quarantine_log = {}
    
    def _save_quarantine_log(self):
        """Save quarantine log to disk"""
        if not self.enable_validation:
            return
            
        quarantine_log_path = self.base_dir / "quarantine" / "quarantine_log.json"
        try:
            with open(quarantine_log_path, 'w') as f:
                json.dump(self.quarantine_log, f, indent=2)
        except Exception as e:
            logger.error(f"Failed to save quarantine log: {e}")
    
    def _get_index_path(self, user_id: str) -> Path:
        """Get path for user's FAISS index"""
        return self.base_dir / "indexes" / f"{user_id}.faiss"
    
    def _get_metadata_path(self, user_id: str) -> Path:
        """Get path for user's metadata"""
        return self.base_dir / "metadata" / f"{user_id}_metadata.pkl"
    
    def _get_backup_paths(self, user_id: str) -> tuple:
        """Get backup paths for user's data"""
        if not self.enable_backups:
            return None, None
            
        timestamp = datetime.utcnow().strftime("%Y%m%d_%H%M%S")
        backup_dir = self.base_dir / "backups"
        return (
            backup_dir / f"{user_id}_{timestamp}_index.faiss",
            backup_dir / f"{user_id}_{timestamp}_metadata.pkl"
        )
    
    def _manage_cache(self, user_id: str):
        """Manage LRU cache size"""
        # Move accessed user to end (most recent)
        if user_id in self.indexes:
            self.indexes.move_to_end(user_id)
            self.metadata.move_to_end(user_id)
        
        # Evict oldest entries if cache is full
        while len(self.indexes) > self.max_cache_size:
            oldest_user = next(iter(self.indexes))
            self._evict_user_from_cache(oldest_user)
    
    def _evict_user_from_cache(self, user_id: str):
        """Evict user data from cache"""
        if user_id in self.indexes:
            try:
                self.save_user_index(user_id)
            except Exception as e:
                logger.error(f"Failed to save user data during eviction for {user_id}: {e}")
            
            del self.indexes[user_id]
            del self.metadata[user_id]
            logger.debug(f"Evicted user {user_id} from cache")
    
    def _create_backup(self, user_id: str) -> bool:
        """Create backup of user's current data"""
        if not self.enable_backups:
            return True
            
        try:
            index_path = self._get_index_path(user_id)
            metadata_path = self._get_metadata_path(user_id)
            
            if not (index_path.exists() and metadata_path.exists()):
                return True  # Nothing to backup
            
            backup_index_path, backup_metadata_path = self._get_backup_paths(user_id)
            
            shutil.copy2(index_path, backup_index_path)
            shutil.copy2(metadata_path, backup_metadata_path)
            
            logger.debug(f"Created backup for user {user_id}")
            return True
            
        except Exception as e:
            logger.error(f"Failed to create backup for user {user_id}: {e}")
            return False
    
    def _restore_from_backup(self, user_id: str) -> bool:
        """Attempt to restore user data from most recent backup"""
        if not self.enable_backups:
            return False
            
        try:
            backup_dir = self.base_dir / "backups"
            if not backup_dir.exists():
                return False
            
            # Find most recent backup for user
            backup_files = list(backup_dir.glob(f"{user_id}_*_index.faiss"))
            if not backup_files:
                return False
            
            # Sort by timestamp (newest first)
            backup_files.sort(reverse=True)
            
            latest_backup = backup_files[0]
            metadata_backup = backup_dir / latest_backup.name.replace("_index.faiss", "_metadata.pkl")
            
            if not metadata_backup.exists():
                return False
            
            # Restore files
            index_path = self._get_index_path(user_id)
            metadata_path = self._get_metadata_path(user_id)
            
            shutil.copy2(latest_backup, index_path)
            shutil.copy2(metadata_backup, metadata_path)
            
            logger.info(f"Restored user {user_id} from backup: {latest_backup}")
            return True
            
        except Exception as e:
            logger.error(f"Failed to restore user {user_id} from backup: {e}")
            return False
    
    def _validate_alignment(self, user_id: str) -> bool:
        """Validate embedding-metadata alignment"""
        if user_id not in self.indexes:
            return True
            
        index_count = self.indexes[user_id].ntotal
        metadata_count = len(self.metadata[user_id])
        
        if index_count != metadata_count:
            logger.error(f"Alignment error for user {user_id}: {index_count} embeddings vs {metadata_count} metadata")
            return False
        
        return True
    
    def validate_file(self, file_path: str) -> Dict[str, Any]:
        """
        Validate file before processing.
        
        Args:
            file_path: Path to file to validate
            
        Returns:
            Dict with validation results
        """
        if not self.enable_validation:
            return {'is_valid': True, 'errors': [], 'warnings': []}
        
        validation_result = {
            'is_valid': True,
            'errors': [],
            'warnings': [],
            'file_hash': None
        }
        
        try:
            # Check if file exists
            if not os.path.exists(file_path):
                validation_result['is_valid'] = False
                validation_result['errors'].append("File does not exist")
                return validation_result
            
            # Size check
            file_size = os.path.getsize(file_path)
            if file_size == 0:
                validation_result['is_valid'] = False
                validation_result['errors'].append("File is empty")
                return validation_result
                
            if file_size > self.max_file_size:
                validation_result['is_valid'] = False
                validation_result['errors'].append(f"File too large: {file_size} bytes")
                return validation_result
            
            # Calculate file hash
            validation_result['file_hash'] = self._calculate_file_hash(file_path)
            
            # Check if already quarantined
            if file_path in self.quarantine_log:
                validation_result['is_valid'] = False
                validation_result['errors'].append("File is quarantined")
                return validation_result
            
        except Exception as e:
            validation_result['is_valid'] = False
            validation_result['errors'].append(f"Validation error: {str(e)}")
        
        return validation_result
    
    def _calculate_file_hash(self, file_path: str) -> str:
        """Calculate SHA256 hash of file"""
        sha256_hash = hashlib.sha256()
        with open(file_path, "rb") as f:
            for byte_block in iter(lambda: f.read(4096), b""):
                sha256_hash.update(byte_block)
        return sha256_hash.hexdigest()
    
    def quarantine_file(self, file_path: str, reason: str) -> Optional[str]:
        """
        Move problematic file to quarantine.
        
        Args:
            file_path: Path to file to quarantine
            reason: Reason for quarantine
            
        Returns:
            Path to quarantined file, or None if quarantine disabled
        """
        if not self.enable_validation:
            return None
            
        try:
            timestamp = datetime.utcnow().strftime("%Y%m%d_%H%M%S")
            quarantine_filename = f"{timestamp}_{os.path.basename(file_path)}"
            quarantine_path = self.base_dir / "quarantine" / quarantine_filename
            
            shutil.move(file_path, quarantine_path)
            
            self.quarantine_log[file_path] = {
                'quarantined_at': datetime.utcnow().isoformat(),
                'reason': reason,
                'quarantine_path': str(quarantine_path),
                'original_size': os.path.getsize(quarantine_path)
            }
            
            self._save_quarantine_log()
            self.stats['files_quarantined'] += 1
            
            logger.warning(f"File quarantined: {file_path} -> {quarantine_path}, reason: {reason}")
            return str(quarantine_path)
            
        except Exception as e:
            logger.error(f"Failed to quarantine file {file_path}: {e}")
            raise VectorStoreException(f"Quarantine operation failed: {e}")
    
    def load_user_index(self, user_id: str):
        """Load user's index from disk with enhanced error handling"""
        if user_id in self.indexes:
            self.stats['cache_hits'] += 1
            self._manage_cache(user_id)
            return
        
        try:
            index_path = self._get_index_path(user_id)
            metadata_path = self._get_metadata_path(user_id)
            
            if index_path.exists():
                logger.debug(f"Loading existing index for user {user_id}")
                
                # Load FAISS index
                index = faiss.read_index(str(index_path))
                
                # Load metadata
                metadata = []
                if metadata_path.exists():
                    with open(metadata_path, 'rb') as f:
                        metadata = pickle.load(f)
                
                # Validate alignment
                if index.ntotal != len(metadata):
                    logger.error(f"Alignment error for user {user_id}: {index.ntotal} embeddings vs {len(metadata)} metadata")
                    
                    # Attempt to restore from backup
                    if self._restore_from_backup(user_id):
                        return self.load_user_index(user_id)  # Retry after restore
                    else:
                        # Create new empty index if restore fails
                        logger.warning(f"Creating new index for user {user_id} due to alignment error")
                        index = faiss.IndexFlatIP(self.dimension)
                        metadata = []
                
                self.indexes[user_id] = index
                self.metadata[user_id] = metadata
                self.stats['cache_misses'] += 1
                
            else:
                logger.debug(f"Creating new index for user {user_id}")
                self.indexes[user_id] = faiss.IndexFlatIP(self.dimension)
                self.metadata[user_id] = []
                self.stats['cache_misses'] += 1
            
            self._manage_cache(user_id)
            
        except Exception as e:
            self.stats['errors_count'] += 1
            logger.error(f"Failed to load user index for {user_id}: {e}")
            
            # Attempt recovery from backup
            if self._restore_from_backup(user_id):
                try:
                    return self.load_user_index(user_id)  # Retry after restore
                except Exception:
                    pass  # Fall through to create new index
            
            # Create new empty index as last resort
            logger.warning(f"Creating new empty index for user {user_id} after load failure")
            self.indexes[user_id] = faiss.IndexFlatIP(self.dimension)
            self.metadata[user_id] = []
            self._manage_cache(user_id)
    
    def save_user_index(self, user_id: str):
        """Save user's index to disk with backup and atomic operations"""
        if user_id not in self.indexes:
            return
        
        try:
            # Validate alignment before saving
            if not self._validate_alignment(user_id):
                raise AlignmentError(f"Cannot save misaligned data for user {user_id}")
            
            # Create backup of existing data
            if self.enable_backups:
                self._create_backup(user_id)
            
            # Ensure directories exist
            index_path = self._get_index_path(user_id)
            metadata_path = self._get_metadata_path(user_id)
            index_path.parent.mkdir(parents=True, exist_ok=True)
            metadata_path.parent.mkdir(parents=True, exist_ok=True)
            
            # Atomic write using temporary files
            temp_index_path = index_path.with_suffix('.tmp')
            temp_metadata_path = metadata_path.with_suffix('.tmp')
            
            # Write to temporary files
            faiss.write_index(self.indexes[user_id], str(temp_index_path))
            with open(temp_metadata_path, 'wb') as f:
                pickle.dump(self.metadata[user_id], f)
            
            # Atomic rename
            temp_index_path.rename(index_path)
            temp_metadata_path.rename(metadata_path)
            
            logger.debug(f"Saved index for user {user_id}")
            
        except Exception as e:
            self.stats['errors_count'] += 1
            logger.error(f"Failed to save user index for {user_id}: {e}")
            
            # Clean up temporary files on failure
            for temp_path in [index_path.with_suffix('.tmp'), metadata_path.with_suffix('.tmp')]:
                if temp_path.exists():
                    try:
                        temp_path.unlink()
                    except Exception:
                        pass
            
            raise VectorStoreException(f"Failed to save user index for {user_id}: {e}")
    
    def add_embeddings(self, user_id: str, embeddings: np.ndarray, chunk_metadata: List[Dict]):
        """Add embeddings for a user with enhanced validation and error handling"""
        try:
            # Input validation
            if len(embeddings) != len(chunk_metadata):
                raise ValueError(f"Embedding count ({len(embeddings)}) != metadata count ({len(chunk_metadata)})")
            
            if embeddings.shape[1] != self.dimension:
                raise ValueError(f"Embedding dimension mismatch: {embeddings.shape[1]} != {self.dimension}")
            
            # Load user index if not in cache
            self.load_user_index(user_id)
            
            # Normalize embeddings for cosine similarity
            embeddings_normalized = embeddings.copy()
            faiss.normalize_L2(embeddings_normalized)
            
            # Add to index and metadata atomically
            self.indexes[user_id].add(embeddings_normalized)
            self.metadata[user_id].extend(chunk_metadata)
            
            # Validate alignment after addition
            if not self._validate_alignment(user_id):
                # Rollback on alignment error
                self.indexes[user_id] = faiss.IndexFlatIP(self.dimension)
                self.metadata[user_id] = self.metadata[user_id][:-len(chunk_metadata)]
                raise AlignmentError(f"Alignment error after adding embeddings for user {user_id}")
            
            # Save to disk
            self.save_user_index(user_id)
            
            self.stats['operations_count'] += 1
            logger.info(f"Added {len(embeddings)} embeddings for user {user_id}")
            
        except Exception as e:
            self.stats['errors_count'] += 1
            logger.error(f"Failed to add embeddings for user {user_id}: {e}")
            raise
    
    def search(self, user_id: str, query_embedding: np.ndarray, top_k: int) -> List[Dict]:
        """Search for similar embeddings with enhanced error handling"""
        try:
            self.load_user_index(user_id)
            
            if self.indexes[user_id].ntotal == 0:
                logger.warning(f"No embeddings found for user {user_id}")
                return []
            
            # Validate query embedding
            if query_embedding.shape[-1] != self.dimension:
                raise ValueError(f"Query dimension mismatch: {query_embedding.shape[-1]} != {self.dimension}")
            
            # Normalize query embedding
            query_normalized = query_embedding.reshape(1, -1).copy()
            faiss.normalize_L2(query_normalized)
            
            # Perform search
            scores, indices = self.indexes[user_id].search(
                query_normalized, 
                min(top_k, self.indexes[user_id].ntotal)
            )
            
            # Build results with validation
            results = []
            for score, idx in zip(scores[0], indices[0]):
                if idx >= 0 and idx < len(self.metadata[user_id]):
                    result = self.metadata[user_id][idx].copy()
                    result['similarity_score'] = float(score)
                    results.append(result)
                else:
                    logger.warning(f"Invalid index {idx} for user {user_id}")
            
            self.stats['operations_count'] += 1
            logger.debug(f"Found {len(results)} results for user {user_id}")
            return results
            
        except Exception as e:
            self.stats['errors_count'] += 1
            logger.error(f"Search failed for user {user_id}: {e}")
            raise
    
    def get_user_stats(self, user_id: str) -> Dict:
        """Get statistics for a user's index"""
        try:
            self.load_user_index(user_id)
            
            return {
                "total_embeddings": self.indexes[user_id].ntotal,
                "total_chunks": len(self.metadata[user_id]),
                "dimension": self.dimension,
                "alignment_valid": self._validate_alignment(user_id)
            }
        except Exception as e:
            logger.error(f"Failed to get stats for user {user_id}: {e}")
            return {
                "total_embeddings": 0,
                "total_chunks": 0,
                "dimension": self.dimension,
                "alignment_valid": False,
                "error": str(e)
            }
    
    def health_check(self, user_id: str) -> Dict[str, Any]:
        """Comprehensive health check for user data"""
        health_report = {
            'user_id': user_id,
            'status': 'healthy',
            'issues': [],
            'stats': {},
            'last_checked': datetime.utcnow().isoformat()
        }
        
        try:
            # Load user data
            self.load_user_index(user_id)
            
            # Check alignment
            if not self._validate_alignment(user_id):
                health_report['status'] = 'misaligned'
                health_report['issues'].append("Index-metadata alignment error")
            
            # Test search operation if data exists
            if self.indexes[user_id].ntotal > 0:
                try:
                    dummy_query = np.random.rand(1, self.dimension).astype(np.float32)
                    self.search(user_id, dummy_query, 1)
                except Exception as e:
                    health_report['status'] = 'corrupted'
                    health_report['issues'].append(f"Search test failed: {str(e)}")
            
            # Collect stats
            health_report['stats'] = self.get_user_stats(user_id)
            
        except Exception as e:
            health_report['status'] = 'error'
            health_report['issues'].append(f"Health check failed: {str(e)}")
        
        return health_report
    
    def get_global_stats(self) -> Dict[str, Any]:
        """Get global statistics for the vector store"""
        total_cache_operations = self.stats['cache_hits'] + self.stats['cache_misses']
        
        return {
            'cache_size': len(self.indexes),
            'max_cache_size': self.max_cache_size,
            'cache_hit_rate': self.stats['cache_hits'] / max(total_cache_operations, 1),
            'total_operations': self.stats['operations_count'],
            'total_errors': self.stats['errors_count'],
            'error_rate': self.stats['errors_count'] / max(self.stats['operations_count'], 1),
            'files_quarantined': self.stats['files_quarantined'],
            'validation_enabled': self.enable_validation,
            'backups_enabled': self.enable_backups
        }
    
    def cleanup_old_backups(self, days_to_keep: int = 7):
        """Clean up old backup files"""
        if not self.enable_backups:
            return
            
        backup_dir = self.base_dir / "backups"
        if not backup_dir.exists():
            return
        
        cutoff_time = time.time() - (days_to_keep * 24 * 60 * 60)
        cleaned_count = 0
        
        for backup_file in backup_dir.iterdir():
            if backup_file.stat().st_mtime < cutoff_time:
                try:
                    backup_file.unlink()
                    cleaned_count += 1
                except Exception as e:
                    logger.warning(f"Failed to delete old backup {backup_file}: {e}")
        
        if cleaned_count > 0:
            logger.info(f"Cleaned up {cleaned_count} old backup files")
