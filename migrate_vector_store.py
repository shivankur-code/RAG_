"""
Migration script to move existing vector store data to enhanced structure.
"""

import os
import shutil
import logging
from pathlib import Path

logger = logging.getLogger(__name__)


def migrate_vector_store_data(base_dir: str):
    """
    Migrate existing vector store data from flat structure to enhanced structure.
    
    Old structure:
    - data/vectors/user_a.faiss
    - data/vectors/user_a_metadata.pkl
    
    New structure:
    - data/vectors/indexes/user_a.faiss
    - data/vectors/metadata/user_a_metadata.pkl
    """
    vectors_dir = Path(base_dir) / "vectors"
    if not vectors_dir.exists():
        logger.info("No vectors directory found, skipping migration")
        return
    
    # Create new subdirectories
    indexes_dir = vectors_dir / "indexes"
    metadata_dir = vectors_dir / "metadata"
    indexes_dir.mkdir(exist_ok=True)
    metadata_dir.mkdir(exist_ok=True)
    
    migrated_count = 0
    
    # Find all .faiss files in the root vectors directory
    for faiss_file in vectors_dir.glob("*.faiss"):
        user_id = faiss_file.stem  # filename without extension
        metadata_file = vectors_dir / f"{user_id}_metadata.pkl"
        
        try:
            # Move index file to indexes subdirectory
            new_index_path = indexes_dir / faiss_file.name
            if not new_index_path.exists():
                shutil.move(str(faiss_file), str(new_index_path))
                logger.info(f"Moved {faiss_file.name} to indexes/")
                migrated_count += 1
            
            # Move metadata file to metadata subdirectory
            if metadata_file.exists():
                new_metadata_path = metadata_dir / metadata_file.name
                if not new_metadata_path.exists():
                    shutil.move(str(metadata_file), str(new_metadata_path))
                    logger.info(f"Moved {metadata_file.name} to metadata/")
        
        except Exception as e:
            logger.error(f"Failed to migrate {user_id}: {e}")
    
    if migrated_count > 0:
        logger.info(f"Successfully migrated {migrated_count} user vector stores")
    else:
        logger.info("No vector store files needed migration")


if __name__ == "__main__":
    # Test migration
    import sys
    if len(sys.argv) > 1:
        base_dir = sys.argv[1]
    else:
        base_dir = "/Users/shivankur.sharma/Documents/RAG/data"
    
    logging.basicConfig(level=logging.INFO)
    migrate_vector_store_data(base_dir)
