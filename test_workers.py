#!/usr/bin/env python3
"""
Test script to verify distributed worker startup
"""

import os
import sys
import logging

# Add the current directory to sys.path
sys.path.insert(0, os.path.abspath('.'))

# Set up logging
logging.basicConfig(level=logging.DEBUG, format='%(asctime)s - %(levelname)s - %(message)s')
logger = logging.getLogger(__name__)

from config import Config
from pipeline import RAGPipeline

def test_distributed_workers():
    logger.info("Testing distributed worker startup...")
    
    # Load config
    config = Config.from_env()
    
    try:
        # Initialize pipeline with distributed strategy
        logger.info("Initializing pipeline with distributed_queue strategy...")
        pipeline = RAGPipeline(
            config,
            use_stateless=True,
            use_distributed=True,
            pipeline_strategy="distributed_queue"
        )
        
        # Check if orchestrator has processors
        logger.info(f"Orchestrator type: {type(pipeline.orchestrator).__name__}")
        logger.info(f"Number of processors: {len(pipeline.orchestrator.processors)}")
        for i, processor in enumerate(pipeline.orchestrator.processors):
            logger.info(f"  Processor {i}: {type(processor).__name__}")
        
        # Test worker startup
        logger.info("Testing worker startup...")
        worker_counts = {'text': 1, 'embedding': 1, 'storage': 1}
        success = pipeline.orchestrator.start_workers(worker_counts)
        
        if success:
            logger.info("✅ Workers started successfully!")
            
            # Check queue stats
            stats = pipeline.orchestrator.get_queue_stats()
            logger.info(f"Queue stats: {stats}")
            
            # Stop workers
            pipeline.orchestrator.stop_workers()
            logger.info("Workers stopped successfully")
            
        else:
            logger.error("❌ Failed to start workers")
            
    except Exception as e:
        logger.error(f"Test failed: {e}")
        import traceback
        traceback.print_exc()

if __name__ == "__main__":
    test_distributed_workers()
