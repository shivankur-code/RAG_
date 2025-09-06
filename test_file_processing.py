#!/usr/bin/env python3
"""
Test distributed pipeline with actual file processing
"""

import tempfile
import time
import logging
import os
from config import Config
from pipeline import RAGPipeline

# Setup logging
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(name)s - %(levelname)s - %(message)s')
logger = logging.getLogger(__name__)

def test_file_processing():
    """Test the distributed pipeline with actual file processing"""
    
    # Create temporary config and directories
    config = Config()
    config.base_dir = tempfile.mkdtemp()
    config.max_workers = 2
    
    # Create user directory and sample file
    user_dir = os.path.join(config.base_dir, "user_test", "text")
    os.makedirs(user_dir, exist_ok=True)
    
    sample_file = os.path.join(user_dir, "test.txt")
    with open(sample_file, 'w') as f:
        f.write("This is a test document for distributed processing. It contains some sample text that will be processed through the distributed pipeline stages.")
    
    print("🧪 TESTING DISTRIBUTED FILE PROCESSING")
    print("="*50)
    
    try:
        # Create and start pipeline
        print(f"\n1. Creating pipeline...")
        pipeline = RAGPipeline(config, use_stateless=True, use_distributed=True)
        
        print(f"\n2. Starting pipeline...")
        observers = pipeline.start()
        
        print(f"\n3. Processing file through distributed pipeline...")
        
        # Process file using stateless method
        task = pipeline.process_file_stateless("user_test", sample_file)
        print(f"   - Created task: {task.task_id}")
        print(f"   - Task type: {task.task_type.value}")
        print(f"   - Task status: {task.status.value}")
        
        # Wait a bit for processing
        print(f"\n4. Waiting for distributed processing...")
        time.sleep(5)
        
        # Check queue stats
        print(f"\n5. Queue statistics after processing:")
        stats = pipeline.stateless_orchestrator.get_queue_stats()
        for queue_name, queue_stats in stats.items():
            print(f"   - {queue_name}: {queue_stats}")
        
        # Check final results
        print(f"\n6. Final task status: {task.status.value}")
        if hasattr(task, 'result') and task.result:
            print(f"   - Task has results: {len(task.result.get('chunks', []))} chunks")
        
        # Stop pipeline
        print(f"\n7. Stopping pipeline...")
        pipeline.stop(observers)
        
        print(f"\n🎉 FILE PROCESSING TEST COMPLETED!")
        return True
        
    except Exception as e:
        print(f"\n❌ TEST FAILED: {e}")
        import traceback
        traceback.print_exc()
        return False
    finally:
        # Cleanup
        import shutil
        try:
            shutil.rmtree(config.base_dir)
        except:
            pass

if __name__ == "__main__":
    success = test_file_processing()
    exit(0 if success else 1)
