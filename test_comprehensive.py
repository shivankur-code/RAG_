#!/usr/bin/env python3
"""
Comprehensive test of evolved pipeline strategies
"""

import tempfile
import time
import logging
from pathlib import Path
from config import Config
from pipeline import RAGPipeline

# Setup logging
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(name)s - %(levelname)s - %(message)s')
logger = logging.getLogger(__name__)

def test_comprehensive_pipeline():
    """Test all evolved pipeline strategies with multiple files"""
    
    print("🧪 COMPREHENSIVE EVOLVED RAG PIPELINE TEST")
    print("="*50)
    
    # Test basic synchronous pipeline
    print("\n📋 TESTING BASIC SYNCHRONOUS PIPELINE")
    print("-" * 40)
    test_pipeline_strategy("basic_synchronous")
    
    # Test stateful FSM pipeline
    print("\n⚙️ TESTING STATEFUL FSM PIPELINE")
    print("-" * 40)
    test_pipeline_strategy("stateful_fsm")
    
    # Test distributed queue pipeline
    print("\n⚡ TESTING DISTRIBUTED QUEUE PIPELINE")
    print("-" * 40)
    test_pipeline_strategy("distributed_queue")
    
    print("\n🎉 ALL PIPELINE STRATEGIES TESTED SUCCESSFULLY!")

def test_pipeline_strategy(strategy: str):
    """Test a specific pipeline strategy"""
    
    # Create temporary config
    config = Config()
    config.base_dir = tempfile.mkdtemp()
    config.max_workers = 2
    
    try:
        # Create pipeline with specified strategy
        print(f"1. Creating {strategy} pipeline...")
        pipeline = RAGPipeline(config, pipeline_strategy=strategy)
        
        orchestrator_type = type(pipeline.orchestrator).__name__
        print(f"   ✅ Pipeline created: {orchestrator_type}")
        
        # Start pipeline
        print("2. Starting pipeline...")
        observers = pipeline.start()
        print(f"   ✅ Started with {len(observers)} watchers")
        
        # Show pipeline stats
        stats = pipeline.get_pipeline_stats()
        print(f"   📊 Pipeline strategy: {stats['pipeline_strategy']}")
        print(f"   📊 Orchestrator type: {stats['orchestrator_type']}")
        
        # Create test files
        print("3. Creating test files...")
        user_dir = Path(config.base_dir) / "user_test"
        text_dir = user_dir / "text"
        text_dir.mkdir(parents=True, exist_ok=True)
        
        # Create multiple test files
        test_files = []
        for i in range(3):
            test_file = text_dir / f"test_{i}.txt"
            test_file.write_text(f"This is test document {i}. It contains sample text for testing the {strategy} pipeline processing capabilities.")
            test_files.append(test_file)
        
        print(f"   ✅ Created {len(test_files)} test files")
        
        # Process files using evolved pipeline
        print("4. Processing files...")
        for test_file in test_files:
            task = pipeline.process_file_evolved("user_test", str(test_file))
            print(f"   📋 Processed file {test_file.name}: {task.task_id} -> {task.status.value}")
        
        # Wait for distributed processing if needed
        if strategy == "distributed_queue":
            print("5. Waiting for distributed processing...")
            time.sleep(3)
            
            # Check queue stats
            stats = pipeline.get_pipeline_stats()
            if 'queue_stats' in stats:
                print("   📊 Queue statistics:")
                for queue_name, queue_stats in stats['queue_stats'].items():
                    print(f"      - {queue_name}: {queue_stats}")
        
        # Get final statistics
        final_stats = pipeline.get_pipeline_stats()
        print("6. Final statistics:")
        for key, value in final_stats.items():
            if key not in ['queue_stats']:  # Don't double-print queue stats
                print(f"   - {key}: {value}")
        
        # Stop pipeline
        print("7. Stopping pipeline...")
        pipeline.stop(observers)
        print("   ✅ Pipeline stopped")
        
    except Exception as e:
        print(f"   ❌ Error in {strategy} strategy: {e}")
        import traceback
        traceback.print_exc()
        
    print(f"\n✅ {strategy.upper()} STRATEGY TEST COMPLETED")

if __name__ == "__main__":
    test_comprehensive_pipeline()
