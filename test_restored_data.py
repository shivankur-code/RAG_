"""
Quick test to verify the vector store can now find user_a data.
"""

import sys
from pathlib import Path
import numpy as np

# Add the current directory to Python path for imports
sys.path.insert(0, str(Path(__file__).parent))

from vector_store import VectorStore


def test_user_a_data():
    """Test that vector store can find user_a data"""
    print("Testing vector store with restored user_a data...")
    
    # Initialize vector store (using the simplified version)
    vector_store = VectorStore(
        dimension=384,  # Correct dimension for existing data
        base_dir="/Users/shivankur.sharma/Documents/RAG/data/vectors"
    )
    
    # Test loading user_a data
    user_id = "user_a"
    try:
        vector_store.load_user_index(user_id)
        print(f"✓ Successfully loaded index for {user_id}")
        
        # Get user stats
        stats = vector_store.get_user_stats(user_id)
        print(f"✓ User stats: {stats}")
        
        # Test search if data exists
        if stats['total_embeddings'] > 0:
            print(f"✓ Found {stats['total_embeddings']} embeddings for {user_id}")
            
            # Create a dummy query
            query = np.random.rand(384).astype(np.float32)
            results = vector_store.search(user_id, query, top_k=3)
            print(f"✓ Search returned {len(results)} results")
            
            if results:
                print(f"✓ Sample result keys: {list(results[0].keys())}")
                print(f"✓ Sample content preview: {results[0].get('content', 'N/A')[:50]}...")
        else:
            print(f"⚠️  No embeddings found for {user_id}")
        
    except Exception as e:
        print(f"❌ Error testing {user_id}: {e}")
        import traceback
        traceback.print_exc()


if __name__ == "__main__":
    test_user_a_data()
