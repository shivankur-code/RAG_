"""
Check the actual dimension of existing vector store data.
"""

import sys
from pathlib import Path
import faiss

# Add the current directory to Python path for imports
sys.path.insert(0, str(Path(__file__).parent))


def check_existing_data_dimension():
    """Check the dimension of existing FAISS index"""
    index_path = "/Users/shivankur.sharma/Documents/RAG/data/vectors/indexes/user_a.faiss"
    
    try:
        index = faiss.read_index(index_path)
        print(f"✓ Successfully loaded index from {index_path}")
        print(f"✓ Index dimension: {index.d}")
        print(f"✓ Total vectors: {index.ntotal}")
        print(f"✓ Index type: {type(index)}")
        
        return index.d
        
    except Exception as e:
        print(f"❌ Error reading index: {e}")
        import traceback
        traceback.print_exc()
        return None


if __name__ == "__main__":
    dimension = check_existing_data_dimension()
    if dimension:
        print(f"\n🎯 Use dimension={dimension} for the vector store initialization")
    else:
        print("\n❌ Could not determine dimension")
