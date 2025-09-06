"""
Simple test for the enhanced vector store to verify functionality.
"""

import os
import tempfile
import shutil
import numpy as np
from vector_store import VectorStore


def test_enhanced_vector_store():
    """Test the enhanced vector store functionality"""
    temp_dir = tempfile.mkdtemp()
    
    try:
        print("Testing Enhanced Vector Store...")
        
        # Initialize vector store
        vector_store = VectorStore(
            dimension=128,
            base_dir=temp_dir,
            enable_validation=True,
            enable_backups=True,
            max_cache_size=3
        )
        
        print("✓ Vector store initialized")
        
        # Test file validation
        test_file = os.path.join(temp_dir, "test.txt")
        with open(test_file, 'w') as f:
            f.write("This is a test file for validation")
        
        validation_result = vector_store.validate_file(test_file)
        assert validation_result['is_valid'] == True
        print("✓ File validation works")
        
        # Test adding embeddings
        user_id = "test_user"
        embeddings = np.random.rand(5, 128).astype(np.float32)
        metadata = [
            {
                'chunk_id': i,
                'content': f'Test content {i}',
                'file_id': 'test_file_1',
                'user_id': user_id
            }
            for i in range(5)
        ]
        
        vector_store.add_embeddings(user_id, embeddings, metadata)
        print("✓ Embeddings added successfully")
        
        # Test health check
        health = vector_store.health_check(user_id)
        assert health['status'] == 'healthy'
        assert health['stats']['total_embeddings'] == 5
        print("✓ Health check passed")
        
        # Test search
        query = np.random.rand(128).astype(np.float32)
        results = vector_store.search(user_id, query, top_k=3)
        assert len(results) == 3
        for result in results:
            assert 'similarity_score' in result
            assert 'chunk_id' in result
        print("✓ Search functionality works")
        
        # Test cache management (add more users than cache capacity)
        for i in range(5):  # Cache capacity is 3
            user_id_i = f"user_{i}"
            embeddings_i = np.random.rand(2, 128).astype(np.float32)
            metadata_i = [{'chunk_id': j, 'user_id': user_id_i} for j in range(2)]
            vector_store.add_embeddings(user_id_i, embeddings_i, metadata_i)
        
        # Cache should contain only 3 users
        assert len(vector_store.indexes) <= 3
        print("✓ LRU cache management works")
        
        # Test global stats
        stats = vector_store.get_global_stats()
        assert stats['total_operations'] > 0
        assert stats['cache_size'] <= 3
        print("✓ Global statistics work")
        
        # Test persistence and reload
        new_vector_store = VectorStore(
            dimension=128,
            base_dir=temp_dir,
            enable_validation=True,
            enable_backups=True
        )
        
        # Should be able to search with reloaded data
        results = new_vector_store.search("test_user", query, top_k=2)
        assert len(results) == 2
        print("✓ Data persistence and reload works")
        
        # Test quarantine functionality
        bad_file = os.path.join(temp_dir, "bad_file.txt")
        with open(bad_file, 'w') as f:
            pass  # Create empty file
        
        validation_result = vector_store.validate_file(bad_file)
        assert validation_result['is_valid'] == False
        assert "File is empty" in validation_result['errors'][0]
        print("✓ File quarantine validation works")
        
        print("\n🎉 All tests passed! Enhanced vector store is working correctly.")
        
        # Print final stats
        final_stats = vector_store.get_global_stats()
        print(f"\nFinal Statistics:")
        print(f"- Cache hit rate: {final_stats['cache_hit_rate']:.2%}")
        print(f"- Error rate: {final_stats['error_rate']:.2%}")
        print(f"- Total operations: {final_stats['total_operations']}")
        print(f"- Files quarantined: {final_stats['files_quarantined']}")
        
    except Exception as e:
        print(f"❌ Test failed: {e}")
        raise
    finally:
        shutil.rmtree(temp_dir, ignore_errors=True)


if __name__ == "__main__":
    test_enhanced_vector_store()
