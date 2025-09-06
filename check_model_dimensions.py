"""
Check the dimension of the default embedding model.
"""

from sentence_transformers import SentenceTransformer
import logging

logging.basicConfig(level=logging.INFO)


def check_model_dimensions():
    """Check dimensions of different embedding models"""
    models_to_check = [
        "all-MiniLM-L6-v2",    # Default model
        "all-MiniLM-L12-v2",   
        "all-mpnet-base-v2",   # Higher quality model
    ]
    
    for model_name in models_to_check:
        try:
            print(f"\nLoading {model_name}...")
            model = SentenceTransformer(model_name)
            dimension = model.get_sentence_embedding_dimension()
            print(f"✓ {model_name}: dimension={dimension}")
            
            # If this matches our existing data, we found the model
            if dimension == 384:
                print(f"🎯 MATCH! The existing data was likely created with {model_name}")
                
        except Exception as e:
            print(f"❌ Error with {model_name}: {e}")


if __name__ == "__main__":
    check_model_dimensions()
