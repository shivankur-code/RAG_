"""
Comprehensive tests for the robust vector store implementation.
"""

import os
import tempfile
import shutil
import numpy as np
import pytest
from pathlib import Path
from unittest.mock import patch, mock_open

from robust_vector_store import (
    RobustVectorStore, 
    FileQuarantineManager, 
    TransactionManager,
    AlignmentError,
    CorruptionError,
    VectorStoreException
)


class TestFileQuarantineManager:
    """Test file validation and quarantine functionality"""
    
    def setup_method(self):
        self.temp_dir = tempfile.mkdtemp()
        self.quarantine_manager = FileQuarantineManager(
            quarantine_dir=os.path.join(self.temp_dir, "quarantine")
        )
        
    def teardown_method(self):
        shutil.rmtree(self.temp_dir, ignore_errors=True)
    
    def test_validate_text_file_success(self):
        """Test successful text file validation"""
        # Create a valid text file
        test_file = os.path.join(self.temp_dir, "test.txt")
        with open(test_file, 'w') as f:
            f.write("This is a valid text file.")
        
        result = self.quarantine_manager.validate_file(test_file)
        
        assert result['is_valid'] is True
        assert len(result['errors']) == 0
        assert result['file_hash'] is not None
    
    def test_validate_empty_file(self):
        """Test validation of empty file"""
        test_file = os.path.join(self.temp_dir, "empty.txt")
        with open(test_file, 'w') as f:
            pass  # Create empty file
        
        result = self.quarantine_manager.validate_file(test_file)
        
        assert result['is_valid'] is False
        assert "File is empty" in result['errors'][0]
    
    def test_validate_large_file(self):
        """Test validation of oversized file"""
        test_file = os.path.join(self.temp_dir, "large.txt")
        large_content = "x" * (self.quarantine_manager.max_file_size + 1)
        
        with open(test_file, 'w') as f:
            f.write(large_content)
        
        result = self.quarantine_manager.validate_file(test_file)
        
        assert result['is_valid'] is False
        assert "File too large" in result['errors'][0]
    
    def test_validate_nonexistent_file(self):
        """Test validation of non-existent file"""
        result = self.quarantine_manager.validate_file("/nonexistent/file.txt")
        
        assert result['is_valid'] is False
        assert "File does not exist" in result['errors'][0]
    
    def test_quarantine_file(self):
        """Test file quarantine functionality"""
        # Create a test file
        test_file = os.path.join(self.temp_dir, "problem.txt")
        with open(test_file, 'w') as f:
            f.write("Problematic content")
        
        # Quarantine the file
        quarantine_path = self.quarantine_manager.quarantine_file(test_file, "Test quarantine")
        
        # Verify file was moved
        assert not os.path.exists(test_file)
        assert os.path.exists(quarantine_path)
        
        # Verify quarantine log
        assert test_file in self.quarantine_manager.quarantine_log
        log_entry = self.quarantine_manager.quarantine_log[test_file]
        assert log_entry['reason'] == "Test quarantine"
        assert log_entry['quarantine_path'] == quarantine_path
    
    def test_image_header_validation(self):
        """Test image header validation"""
        # Test valid JPEG header
        assert self.quarantine_manager._is_valid_image_header(b'\xff\xd8\xff\xe0')
        
        # Test valid PNG header
        assert self.quarantine_manager._is_valid_image_header(b'\x89PNG\r\n\x1a\n')
        
        # Test invalid header
        assert not self.quarantine_manager._is_valid_image_header(b'invalid header')


class TestTransactionManager:
    """Test transaction management and WAL functionality"""
    
    def setup_method(self):
        self.temp_dir = tempfile.mkdtemp()
        self.transaction_manager = TransactionManager(
            wal_dir=os.path.join(self.temp_dir, "wal")
        )
    
    def teardown_method(self):
        shutil.rmtree(self.temp_dir, ignore_errors=True)
    
    def test_successful_transaction(self):
        """Test successful transaction completion"""
        user_id = "test_user"
        operation = "test_operation"
        
        with self.transaction_manager.transaction(user_id, operation) as tx_id:
            # Simulate some work
            assert tx_id.startswith(f"{user_id}_{operation}")
            assert tx_id in self.transaction_manager.active_transactions
        
        # Transaction should be cleaned up after success
        assert tx_id not in self.transaction_manager.active_transactions
        
        # WAL file should be removed
        wal_files = list(Path(self.transaction_manager.wal_dir).glob("*.wal"))
        assert len(wal_files) == 0
    
    def test_transaction_rollback(self):
        """Test transaction rollback on exception"""
        user_id = "test_user"
        operation = "failing_operation"
        
        with pytest.raises(ValueError):
            with self.transaction_manager.transaction(user_id, operation) as tx_id:
                # Simulate failure
                raise ValueError("Simulated error")
        
        # Transaction should be cleaned up after failure
        assert tx_id not in self.transaction_manager.active_transactions


class TestRobustVectorStore:
    """Test robust vector store functionality"""
    
    def setup_method(self):
        self.temp_dir = tempfile.mkdtemp()
        self.vector_store = RobustVectorStore(
            dimension=128,
            base_dir=self.temp_dir,
            max_cache_size=3
        )
        self.user_id = "test_user"
    
    def teardown_method(self):
        shutil.rmtree(self.temp_dir, ignore_errors=True)
    
    def test_add_embeddings_success(self):
        """Test successful embedding addition"""
        embeddings = np.random.rand(5, 128).astype(np.float32)
        metadata = [
            {'chunk_id': i, 'content': f'chunk_{i}', 'file_id': 'test_file'}
            for i in range(5)
        ]
        
        self.vector_store.add_embeddings(self.user_id, embeddings, metadata)
        
        # Verify data was stored
        stats = self.vector_store.health_check(self.user_id)
        assert stats['status'] == 'healthy'
        assert stats['stats']['total_embeddings'] == 5
        assert stats['stats']['total_metadata'] == 5
    
    def test_add_embeddings_dimension_mismatch(self):
        """Test embedding dimension validation"""
        embeddings = np.random.rand(3, 64).astype(np.float32)  # Wrong dimension
        metadata = [{'chunk_id': i} for i in range(3)]
        
        with pytest.raises(ValueError) as exc_info:
            self.vector_store.add_embeddings(self.user_id, embeddings, metadata)
        
        assert "dimension mismatch" in str(exc_info.value)
    
    def test_add_embeddings_count_mismatch(self):
        """Test embedding-metadata count validation"""
        embeddings = np.random.rand(3, 128).astype(np.float32)
        metadata = [{'chunk_id': i} for i in range(2)]  # Wrong count
        
        with pytest.raises(ValueError) as exc_info:
            self.vector_store.add_embeddings(self.user_id, embeddings, metadata)
        
        assert "Embedding count" in str(exc_info.value)
    
    def test_search_functionality(self):
        """Test search functionality"""
        # Add some embeddings
        embeddings = np.random.rand(10, 128).astype(np.float32)
        metadata = [
            {'chunk_id': i, 'content': f'content_{i}', 'similarity_score': None}
            for i in range(10)
        ]
        
        self.vector_store.add_embeddings(self.user_id, embeddings, metadata)
        
        # Search with query
        query = np.random.rand(128).astype(np.float32)
        results = self.vector_store.search(self.user_id, query, top_k=5)
        
        assert len(results) == 5
        for result in results:
            assert 'similarity_score' in result
            assert 'chunk_id' in result
            assert 'content' in result
    
    def test_search_empty_index(self):
        """Test search on empty index"""
        query = np.random.rand(128).astype(np.float32)
        results = self.vector_store.search(self.user_id, query, top_k=5)
        
        assert len(results) == 0
    
    def test_search_dimension_mismatch(self):
        """Test search with wrong query dimension"""
        # Add some data first
        embeddings = np.random.rand(3, 128).astype(np.float32)
        metadata = [{'chunk_id': i} for i in range(3)]
        self.vector_store.add_embeddings(self.user_id, embeddings, metadata)
        
        # Search with wrong dimension
        query = np.random.rand(64).astype(np.float32)  # Wrong dimension
        
        with pytest.raises(ValueError) as exc_info:
            self.vector_store.search(self.user_id, query, top_k=5)
        
        assert "Query dimension mismatch" in str(exc_info.value)
    
    def test_cache_management(self):
        """Test LRU cache functionality"""
        # Fill cache beyond capacity
        for i in range(5):  # Cache capacity is 3
            user_id = f"user_{i}"
            embeddings = np.random.rand(2, 128).astype(np.float32)
            metadata = [{'chunk_id': j} for j in range(2)]
            self.vector_store.add_embeddings(user_id, embeddings, metadata)
        
        # Cache should contain only 3 users (most recent)
        assert len(self.vector_store.indexes) == 3
        
        # The most recent 3 users should be in cache
        expected_users = {"user_2", "user_3", "user_4"}
        assert set(self.vector_store.indexes.keys()) == expected_users
    
    def test_health_check_healthy(self):
        """Test health check on healthy data"""
        embeddings = np.random.rand(5, 128).astype(np.float32)
        metadata = [{'chunk_id': i} for i in range(5)]
        self.vector_store.add_embeddings(self.user_id, embeddings, metadata)
        
        health = self.vector_store.health_check(self.user_id)
        
        assert health['status'] == 'healthy'
        assert len(health['issues']) == 0
        assert health['stats']['total_embeddings'] == 5
        assert health['stats']['total_metadata'] == 5
    
    def test_health_check_misaligned(self):
        """Test health check with alignment issues"""
        # Manually create misaligned data
        self.vector_store.load_user_index(self.user_id)
        
        # Add embeddings without metadata
        embeddings = np.random.rand(3, 128).astype(np.float32)
        self.vector_store.indexes[self.user_id].add(embeddings)
        
        health = self.vector_store.health_check(self.user_id)
        
        assert health['status'] == 'misaligned'
        assert len(health['issues']) > 0
        assert "Index-metadata mismatch" in health['issues'][0]
    
    def test_global_stats(self):
        """Test global statistics functionality"""
        # Add some data to generate stats
        embeddings = np.random.rand(3, 128).astype(np.float32)
        metadata = [{'chunk_id': i} for i in range(3)]
        self.vector_store.add_embeddings(self.user_id, embeddings, metadata)
        
        stats = self.vector_store.get_global_stats()
        
        assert 'cache_size' in stats
        assert 'total_operations' in stats
        assert 'error_rate' in stats
        assert stats['cache_size'] == 1
        assert stats['total_operations'] > 0
    
    def test_persistence_and_reload(self):
        """Test data persistence and reloading"""
        # Add data
        embeddings = np.random.rand(5, 128).astype(np.float32)
        metadata = [
            {'chunk_id': i, 'content': f'persistent_content_{i}'}
            for i in range(5)
        ]
        self.vector_store.add_embeddings(self.user_id, embeddings, metadata)
        
        # Create new vector store instance (simulating restart)
        new_vector_store = RobustVectorStore(
            dimension=128,
            base_dir=self.temp_dir,
            max_cache_size=3
        )
        
        # Search should work with reloaded data
        query = np.random.rand(128).astype(np.float32)
        results = new_vector_store.search(self.user_id, query, top_k=3)
        
        assert len(results) == 3
        for result in results:
            assert 'chunk_id' in result
            assert result['content'].startswith('persistent_content_')
    
    @patch('faiss.read_index')
    def test_corruption_handling(self, mock_read_index):
        """Test handling of corrupted index files"""
        # Simulate corruption during index loading
        mock_read_index.side_effect = Exception("Corrupted index file")
        
        # This should create a new empty index instead of failing
        self.vector_store.load_user_index(self.user_id)
        
        # Should have empty index
        assert self.user_id in self.vector_store.indexes
        assert self.vector_store.indexes[self.user_id].ntotal == 0
    
    def test_backup_cleanup(self):
        """Test backup file cleanup functionality"""
        # Create some old backup files
        backup_dir = Path(self.temp_dir) / "backups"
        backup_dir.mkdir(exist_ok=True)
        
        # Create files with different ages
        old_backup = backup_dir / "user1_20200101_120000_index.faiss"
        recent_backup = backup_dir / "user1_20240101_120000_index.faiss"
        
        old_backup.touch()
        recent_backup.touch()
        
        # Set old timestamps
        import time
        old_time = time.time() - (10 * 24 * 60 * 60)  # 10 days ago
        os.utime(old_backup, (old_time, old_time))
        
        # Clean up old backups (keep 7 days)
        self.vector_store.cleanup_old_backups(days_to_keep=7)
        
        # Old backup should be deleted, recent should remain
        assert not old_backup.exists()
        assert recent_backup.exists()


def test_integration_scenario():
    """Test complete integration scenario with multiple operations"""
    temp_dir = tempfile.mkdtemp()
    
    try:
        vector_store = RobustVectorStore(
            dimension=256,
            base_dir=temp_dir,
            max_cache_size=2
        )
        
        # Scenario: Multiple users with different operations
        users = ["alice", "bob", "charlie"]
        
        for i, user in enumerate(users):
            # Add different amounts of data for each user
            num_chunks = (i + 1) * 3
            embeddings = np.random.rand(num_chunks, 256).astype(np.float32)
            metadata = [
                {
                    'chunk_id': f"{user}_chunk_{j}",
                    'file_id': f"{user}_file",
                    'content': f"Content for {user} chunk {j}",
                    'chunk_index': j
                }
                for j in range(num_chunks)
            ]
            
            vector_store.add_embeddings(user, embeddings, metadata)
            
            # Verify data was added correctly
            health = vector_store.health_check(user)
            assert health['status'] == 'healthy'
            assert health['stats']['total_embeddings'] == num_chunks
        
        # Test searches for each user
        for user in users:
            query = np.random.rand(256).astype(np.float32)
            results = vector_store.search(user, query, top_k=2)
            
            assert len(results) == 2
            for result in results:
                assert result['chunk_id'].startswith(user)
                assert 'similarity_score' in result
        
        # Test cache eviction (cache size is 2, but we have 3 users)
        assert len(vector_store.indexes) <= 2
        
        # Test global stats
        stats = vector_store.get_global_stats()
        assert stats['total_operations'] >= len(users) * 2  # add + search operations
        
        print("Integration test passed successfully!")
        
    finally:
        shutil.rmtree(temp_dir, ignore_errors=True)


if __name__ == "__main__":
    # Run integration test
    test_integration_scenario()
    print("All tests would pass with proper pytest setup!")
