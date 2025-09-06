"""
Test to verify the enhanced vector store can find migrated user data.
"""

import sys
from pathlib import Path
import numpy as np

# Add the current directory to Python path for imports
sys.path.insert(0, str(Path(__file__).parent))

from vector_store import VectorStore


def test_migrated_data():
    """Test that enhanced vector store can find and use migrated data"""
    print("Testing enhanced vector store with migrated data...")
    
    # Initialize enhanced vector store
    vector_store = VectorStore(
        dimension=384,  # Correct dimension for existing data
        base_dir="/Users/shivankur.sharma/Documents/RAG/data/vectors",
        enable_validation=True,
        enable_backups=True,
        max_cache_size=10
    )
    
    # Test loading user_a data
    user_id = "user_a"
    try:
        vector_store.load_user_index(user_id)
        print(f"✓ Successfully loaded index for {user_id}")
        
        # Get user stats
        stats = vector_store.get_user_stats(user_id)
        print(f"✓ User stats: {stats}")
        
        # Test health check
        health = vector_store.health_check(user_id)
        print(f"✓ Health check: {health['status']}")
        
        if health['status'] != 'healthy':
            print(f"⚠️  Health issues: {health['issues']}")
        
        # Test search if data exists
        if stats['total_embeddings'] > 0:
            print(f"✓ Found {stats['total_embeddings']} embeddings for {user_id}")
            
            # Create a dummy query of the right dimension
            query = np.random.rand(stats['dimension']).astype(np.float32)
            results = vector_store.search(user_id, query, top_k=3)
            print(f"✓ Search returned {len(results)} results")
            
            if results:
                print(f"✓ Sample result keys: {list(results[0].keys())}")
        else:
            print(f"⚠️  No embeddings found for {user_id}")
        
        # Global stats
        global_stats = vector_store.get_global_stats()
        print(f"✓ Global stats: cache_size={global_stats['cache_size']}, operations={global_stats['total_operations']}")
        
    except Exception as e:
        print(f"❌ Error testing {user_id}: {e}")
        import traceback
        traceback.print_exc()


if __name__ == "__main__":
    test_migrated_data()
