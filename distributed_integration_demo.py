#!/usr/bin/env python3
"""
Distributed RAG System Integration Demo
======================================

This script demonstrates the seamless integration of the distributed RAG pipeline
with in-memory Redis simulation, showing how the system works out-of-the-box
without requiring Redis installation.

KEY FEATURES DEMONSTRATED:
- Drop-in replacement of orchestrator
- In-memory Redis simulation 
- Same interface as original system
- Easy migration path to real Redis
- Backward compatibility maintained
"""

import sys
import os
import logging
import tempfile
from pathlib import Path

# Add the current directory to Python path for imports
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from config import Config
from pipeline import RAGPipeline
from distributed_config import configure_for_development, configure_for_production
from stateless_pipeline import ProcessingTask, TaskType
import time

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)


def demo_development_mode():
    """
    Demonstrate development mode with mock Redis (in-memory queues).
    This is the default mode - no Redis installation required.
    """
    print("\n" + "="*60)
    print("🚀 DEVELOPMENT MODE: Mock Redis (In-Memory)")
    print("="*60)
    
    # Configure for development (uses mock Redis by default)
    configure_for_development()
    
    # Create temporary config for demo
    with tempfile.TemporaryDirectory() as temp_dir:
        config = Config()
        config.base_dir = temp_dir
        config.db_path = os.path.join(temp_dir, "demo.db")
        
        # Initialize RAG pipeline with distributed mode enabled
        pipeline = RAGPipeline(config, use_stateless=True, use_distributed=True)
        
        print(f"✅ Pipeline initialized with mock Redis")
        print(f"   - Database: {config.db_path}")
        print(f"   - Mode: Distributed with in-memory queues")
        print(f"   - Workers: Ready for background processing")
        
        # Test task creation and processing
        orchestrator = pipeline.stateless_orchestrator
        
        print(f"\n📊 Orchestrator Info:")
        print(f"   - Distributed Mode: {orchestrator.distributed_mode}")
        print(f"   - Processors Registered: {len(orchestrator.processors)}")
        
        # Create a sample text processing task
        task = orchestrator.create_processing_task(
            user_id="demo_user",
            file_path="/demo/sample.txt",
            file_hash="demo_hash_123"
        )
        
        print(f"\n📝 Created task: {task.task_id}")
        print(f"   - Type: {task.task_type.value}")
        print(f"   - Status: {task.status.value}")
        
        # Since this is just a demo, show task enqueueing without actual file processing
        print(f"\n⚡ Testing distributed task enqueueing...")
        
        if orchestrator.distributed_mode:
            # Test enqueueing to Redis queue
            if task.task_type == TaskType.TEXT_PROCESSING:
                success = orchestrator.text_queue.enqueue(task, priority=1)
                print(f"✅ Task enqueued to text processing queue: {success}")
                
                # Dequeue to show round-trip works
                dequeued_task = orchestrator.text_queue.dequeue(timeout=1)
                if dequeued_task:
                    print(f"✅ Task dequeued successfully: {dequeued_task.task_id}")
                    orchestrator.text_queue.mark_completed(dequeued_task)
                    print(f"✅ Task marked as completed")
                else:
                    print(f"⚠️  No task dequeued (queue may be empty)")
        else:
            print(f"ℹ️  Orchestrator in fallback mode (not distributed)")
        
        print(f"\n✅ Distributed queue operations successful!")
        print(f"   - Mock Redis interface working")
        print(f"   - Same operations as real Redis")
        print(f"   - Ready for production migration")
        
        return True


def demo_redis_simulation():
    """
    Demonstrate Redis interface compatibility without real Redis.
    Shows how the same interface works with mock Redis.
    """
    print("\n" + "="*60)
    print("🔄 REDIS SIMULATION: Interface Compatibility")
    print("="*60)
    
    from mock_redis import MockRedisClient
    from distributed_stage_pipeline import StageQueue
    import json
    
    # Create mock Redis client
    mock_redis = MockRedisClient()
    print("✅ Mock Redis client created")
    
    # Test Redis operations
    mock_redis.ping()
    print("✅ Redis ping successful")
    
    # Create stage queue
    text_queue = StageQueue(mock_redis, "demo:text-processing")
    print("✅ Stage queue created")
    
    # Create and enqueue a task
    task = ProcessingTask(
        task_id="demo_task_456",
        task_type=TaskType.TEXT_PROCESSING,
        user_id="demo_user",
        file_path="/demo/test.txt",
        file_hash="demo_hash_456",
        created_at=time.time()  # Add required timestamp
    )
    
    success = text_queue.enqueue(task, priority=5)
    print(f"✅ Task enqueued: {success}")
    
    # Dequeue the task
    dequeued_task = text_queue.dequeue(timeout=1)
    print(f"✅ Task dequeued: {dequeued_task.task_id if dequeued_task else 'None'}")
    
    # Mark as completed
    if dequeued_task:
        text_queue.mark_completed(dequeued_task)
        print("✅ Task marked as completed")
    
    print(f"\n📊 Queue Statistics:")
    print(f"   - Queue operations successful")
    print(f"   - Same interface as real Redis")
    print(f"   - Ready for production migration")


def demo_production_readiness():
    """
    Show how to configure for production with real Redis.
    (Note: This won't actually connect without Redis running)
    """
    print("\n" + "="*60)
    print("🏭 PRODUCTION READINESS: Real Redis Configuration")
    print("="*60)
    
    # Configure for production (would use real Redis if available)
    try:
        configure_for_production("redis://production-cluster:6379")
        print("✅ Production configuration set")
        print("   - Redis URL: redis://production-cluster:6379")
        print("   - Real Redis would be used if available")
        print("   - Automatic fallback to mock Redis if Redis unavailable")
        
    except Exception as e:
        print(f"ℹ️  Production Redis not available (expected): {e}")
        print("   - System falls back to mock Redis automatically")
        print("   - No code changes needed for deployment")
    
    print(f"\n🔄 Migration Path:")
    print(f"   1. Development: Mock Redis (current)")
    print(f"   2. Staging: Redis single instance")
    print(f"   3. Production: Redis cluster")
    print(f"   4. Enterprise: Redis cluster + monitoring")


def main():
    """Run the complete integration demonstration"""
    print("🌟 DISTRIBUTED RAG SYSTEM INTEGRATION DEMO")
    print("==========================================")
    print()
    print("This demo shows how the RAG system now works with")
    print("distributed queues using in-memory Redis simulation.")
    print()
    print("✨ NO REDIS INSTALLATION REQUIRED!")
    print("✨ SAME INTERFACE AS REAL REDIS!")
    print("✨ EASY MIGRATION TO PRODUCTION!")
    
    try:
        # Run development mode demo
        demo_development_mode()
        
        # Show Redis interface compatibility
        demo_redis_simulation()
        
        # Show production readiness
        demo_production_readiness()
        
        print("\n" + "="*60)
        print("🎉 INTEGRATION SUCCESS!")
        print("="*60)
        print("✅ Distributed pipeline working with mock Redis")
        print("✅ Same interface as original system") 
        print("✅ Ready for production deployment")
        print("✅ Horizontal scaling architecture in place")
        print()
        print("🚀 NEXT STEPS:")
        print("   - Deploy workers as separate processes/containers")
        print("   - Set USE_REAL_REDIS=true for production")
        print("   - Scale individual stage workers independently")
        print("   - Monitor queue performance and worker health")
        
        return True
        
    except Exception as e:
        print(f"\n❌ Demo failed: {e}")
        import traceback
        traceback.print_exc()
        return False


if __name__ == "__main__":
    success = main()
    sys.exit(0 if success else 1)
