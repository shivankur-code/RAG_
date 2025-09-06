#!/usr/bin/env python3
"""
Quick test for distributed pipeline with ThreadPool workers
"""

import tempfile
import time
import logging
from config import Config
from pipeline import RAGPipeline

# Setup logging
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(name)s - %(levelname)s - %(message)s')
logger = logging.getLogger(__name__)

def test_distributed_pipeline():
    """Test the distributed pipeline with actual workers"""
    
    # Create temporary config
    config = Config()
    config.base_dir = tempfile.mkdtemp()
    config.max_workers = 2  # Limit for testing
    
    print(" TESTING DISTRIBUTED PIPELINE WITH THREADPOOL WORKERS")
    print("="*60)
    
    try:
        # Create pipeline
        print("\n1. Creating RAG pipeline...")
        pipeline = RAGPipeline(config, use_stateless=True, use_distributed=True)
        print(f"✅ Pipeline created: mode=distributed, orchestrator={type(pipeline.stateless_orchestrator).__name__}")
        
        # Check initial state
        print(f"\n2. Initial state:")
        print(f"   - Distributed mode: {pipeline.use_distributed}")
        print(f"   - Workers started: {pipeline.stateless_orchestrator._workers_started}")
        print(f"   - Stage workers running: {pipeline.stateless_orchestrator._stage_workers_running}")
        
        # Start the pipeline (this should start the workers)
        print(f"\n3. Starting pipeline...")
        observers = pipeline.start()
        print(f"✅ Pipeline started with {len(observers)} observers")
        
        # Check worker state after start
        print(f"\n4. Post-start state:")
        print(f"   - Workers started: {pipeline.stateless_orchestrator._workers_started}")
        print(f"   - Stage workers running: {pipeline.stateless_orchestrator._stage_workers_running}")
        print(f"   - Active executors: {list(pipeline.stateless_orchestrator._worker_executors.keys())}")
        
        # Test queue stats
        if hasattr(pipeline.stateless_orchestrator, 'get_queue_stats'):
            print(f"\n5. Queue statistics:")
            stats = pipeline.stateless_orchestrator.get_queue_stats()
            for queue_name, queue_stats in stats.items():
                print(f"   - {queue_name}: {queue_stats}")
        
        # Test stateless stats
        print(f"\n6. Stateless statistics:")
        stats = pipeline.get_stateless_stats()
        for key, value in stats.items():
            print(f"   - {key}: {value}")
        
        # Let workers run for a short time
        print(f"\n7. Letting workers run for 3 seconds...")
        time.sleep(3)
        
        # Stop the pipeline
        print(f"\n8. Stopping pipeline...")
        pipeline.stop(observers)
        print(f"✅ Pipeline stopped")
        
        # Check final state
        print(f"\n9. Final state:")
        print(f"   - Workers started: {pipeline.stateless_orchestrator._workers_started}")
        print(f"   - Stage workers running: {pipeline.stateless_orchestrator._stage_workers_running}")
        print(f"   - Active executors: {list(pipeline.stateless_orchestrator._worker_executors.keys())}")
        
        print(f"\n🎉 TEST COMPLETED SUCCESSFULLY!")
        return True
        
    except Exception as e:
        print(f"\n❌ TEST FAILED: {e}")
        import traceback
        traceback.print_exc()
        return False

if __name__ == "__main__":
    success = test_distributed_pipeline()
    exit(0 if success else 1)
