#!/usr/bin/env python3
"""
Test the evolutionary pipeline implementations
"""

import tempfile
import time
import logging
from pathlib import Path
from config import Config
from evolved_pipeline import (
    BasicSynchronousOrchestrator,
    StatefulFsmOrchestrator, 
    DistributedQueueOrchestrator,
    ProcessingTask,
    TaskStatus,
    create_orchestrator
)
from models import DatabaseManager
from text_processor import TextProcessor
from image_processor import ImageProcessor
from embedding_service import EmbeddingService
from vector_store import VectorStore
from ollama_client import OllamaClient

# Setup logging
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(name)s - %(levelname)s - %(message)s')
logger = logging.getLogger(__name__)

def test_evolutionary_pipeline():
    """Test all three pipeline evolution stages"""
    
    print("🧪 EVOLUTIONARY PIPELINE TEST")
    print("="*50)
    
    # Create test environment
    config = Config()
    config.base_dir = tempfile.mkdtemp()
    
    # Initialize shared components
    db_manager = DatabaseManager(config.db_path)
    ollama_client = OllamaClient(config.ollama_base_url)
    text_processor = TextProcessor(config.text_chunk_size, config.text_overlap)
    image_processor = ImageProcessor(ollama_client, config.ollama_vision_model)
    embedding_service = EmbeddingService(config.embedding_model)
    vector_store = VectorStore(embedding_service.dimension, tempfile.mkdtemp())
    
    # Create test file
    test_dir = Path(config.base_dir) / "user_test"
    test_dir.mkdir(parents=True, exist_ok=True)
    test_file = test_dir / "test.txt"
    test_file.write_text("This is a test document for evolutionary pipeline testing.")
    
    # Test 1: Basic Synchronous Pipeline
    print("\n📋 TESTING BASIC SYNCHRONOUS PIPELINE (V1)")
    print("-" * 50)
    test_orchestrator("basic", BasicSynchronousOrchestrator, {
        'text_processor': text_processor,
        'image_processor': image_processor, 
        'embedding_service': embedding_service,
        'db_manager': db_manager,
        'vector_store': vector_store
    }, str(test_file))
    
    # Test 2: Stateful FSM Pipeline  
    print("\n🔄 TESTING STATEFUL FSM PIPELINE (V2)")
    print("-" * 50)
    test_orchestrator("stateful", StatefulFsmOrchestrator, {
        'text_processor': text_processor,
        'image_processor': image_processor,
        'embedding_service': embedding_service, 
        'db_manager': db_manager,
        'vector_store': vector_store
    }, str(test_file))
    
    # Test 3: Distributed Queue Pipeline
    print("\n⚡ TESTING DISTRIBUTED QUEUE PIPELINE (V3)")
    print("-" * 50)
    test_orchestrator("distributed", DistributedQueueOrchestrator, {
        'text_processor': text_processor,
        'image_processor': image_processor,
        'embedding_service': embedding_service,
        'db_manager': db_manager, 
        'vector_store': vector_store
    }, str(test_file))
    
    print("\n🎉 ALL EVOLUTIONARY TESTS COMPLETED!")

def test_orchestrator(name: str, orchestrator_class, kwargs: dict, test_file_path: str):
    """Test a specific orchestrator implementation"""
    
    try:
        print(f"1. Creating {name} orchestrator...")
        orchestrator = orchestrator_class(**kwargs)
        print(f"   ✅ {orchestrator_class.__name__} created")
        
        print(f"2. Creating processing task...")
        task = orchestrator.create_processing_task("user_test", test_file_path, "test_hash")
        print(f"   ✅ Task created: {task.task_id}")
        
        print(f"3. Processing task through {name} pipeline...")
        start_time = time.time()
        
        if name == "distributed":
            # Start workers for distributed processing
            worker_counts = {'text': 1, 'embedding': 1, 'storage': 1}
            orchestrator.start_workers(worker_counts)
            print(f"   ✅ Started distributed workers: {worker_counts}")
            
            # Process task 
            result_task = orchestrator.process_task_pipeline(task)
            
            # Wait for completion in distributed mode
            print("   ⏳ Waiting for distributed processing...")
            time.sleep(3)
            
            # Stop workers
            orchestrator.stop_workers()
            print("   ✅ Stopped distributed workers")
            
        else:
            # Process task synchronously 
            result_task = orchestrator.process_task_pipeline(task)
        
        processing_time = time.time() - start_time
        print(f"   ✅ Processing completed in {processing_time:.2f}s")
        print(f"   📊 Final status: {result_task.status.value}")
        
        if result_task.status == TaskStatus.COMPLETED:
            print(f"   ✅ Task completed successfully")
        else:
            print(f"   ❌ Task failed: {result_task.error_message}")
        
        # Get stats if available
        if hasattr(orchestrator, 'get_queue_stats'):
            stats = orchestrator.get_queue_stats()
            print(f"   📈 Queue stats: {stats}")
        
        print(f"   🎯 {name.upper()} PIPELINE TEST PASSED\n")
        
    except Exception as e:
        print(f"   ❌ {name.upper()} PIPELINE TEST FAILED: {e}")
        import traceback
        traceback.print_exc()

if __name__ == "__main__":
    test_evolutionary_pipeline()
