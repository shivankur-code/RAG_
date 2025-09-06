"""
Manual script to process existing user_a images.
"""

import sys
from pathlib import Path
import logging

# Add the current directory to Python path for imports
sys.path.insert(0, str(Path(__file__).parent))

from config import Config
from pipeline import RAGPipeline

# Setup logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)


def process_existing_images():
    """Process existing images in user_a directory"""
    print("Processing existing user_a images...")
    
    # Initialize the pipeline
    config = Config()
    pipeline = RAGPipeline(config)
    
    # Find all images in user_a directory
    user_a_dir = Path(config.base_dir) / "user_a" / "images"
    
    if not user_a_dir.exists():
        print(f"❌ User directory not found: {user_a_dir}")
        return
    
    image_files = list(user_a_dir.glob("*.jpg")) + list(user_a_dir.glob("*.jpeg")) + list(user_a_dir.glob("*.png"))
    
    print(f"Found {len(image_files)} image files in {user_a_dir}")
    
    if not image_files:
        print("No image files found to process")
        return
    
    # Process each image
    processed_count = 0
    for image_file in image_files:
        try:
            print(f"Processing: {image_file.name}")
            
            # Use the pipeline's process_file method
            pipeline.process_file("user_a", str(image_file))
            processed_count += 1
            
            print(f"✓ Successfully processed: {image_file.name}")
            
        except Exception as e:
            print(f"❌ Error processing {image_file.name}: {e}")
            import traceback
            traceback.print_exc()
    
    print(f"\\nProcessing complete: {processed_count}/{len(image_files)} files processed successfully")
    
    # Check final stats
    try:
        stats = pipeline.get_user_stats("user_a")
        print(f"\\nFinal user_a stats:")
        print(f"- Total files: {stats.get('total_files', 0)}")
        print(f"- Total embeddings: {stats.get('total_embeddings', 0)}")
        print(f"- Cache hit rate: {stats.get('cache_hit_rate', 0):.2%}")
    except Exception as e:
        print(f"Error getting final stats: {e}")


if __name__ == "__main__":
    process_existing_images()
