"""
Simple test to process a single image and see what happens.
"""

import sys
from pathlib import Path
import logging

# Add the current directory to Python path for imports
sys.path.insert(0, str(Path(__file__).parent))

# Setup logging first
logging.basicConfig(
    level=logging.DEBUG,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)

try:
    from config import Config
    from pipeline import RAGPipeline
    
    print("Initializing pipeline...")
    config = Config()
    pipeline = RAGPipeline(config)
    
    # Get the first image
    user_a_images = Path(config.base_dir) / "user_a" / "images"
    images = list(user_a_images.glob("*.jpg"))
    
    if images:
        test_image = images[0]
        print(f"Processing test image: {test_image}")
        
        try:
            pipeline.process_file("user_a", str(test_image))
            print("✓ Image processed successfully")
        except Exception as e:
            print(f"❌ Error processing image: {e}")
            import traceback
            traceback.print_exc()
    else:
        print("No images found")
        
except Exception as e:
    print(f"❌ Error during initialization: {e}")
    import traceback
    traceback.print_exc()
