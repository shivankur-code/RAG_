#!/usr/bin/env python3
"""
Main entry point for the RAG system.
"""

import argparse
import logging
import sys
import signal
from pathlib import Path

# Add the current directory to Python path for imports
sys.path.insert(0, str(Path(__file__).parent))

from config import Config
from pipeline import RAGPipeline
from api import create_app
from terminal import TerminalInterface
from utils import setup_logging


def signal_handler(signum, frame):
    """Handle shutdown signals"""
    print("\\nShutting down gracefully...")
    sys.exit(0)


def main():
    """Main entry point"""
    parser = argparse.ArgumentParser(
        description="RAG System - Chat with your drive files",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""
Examples:
  python main.py --mode terminal
  python main.py --mode api --port 8000
  python main.py --mode api --port 8000 --log-level DEBUG
  
To run with extensive debug logging:
  python main.py --log-level DEBUG
  
This will provide detailed file and line number information in logs,
and enable debug-level logging for all components including file processing,
queue operations, and database interactions.
        """
    )
    
    parser.add_argument(
        '--mode', 
        choices=['terminal', 'api'], 
        default='terminal', 
        help='Run mode (default: terminal)'
    )
    parser.add_argument(
        '--port', 
        type=int, 
        default=8000, 
        help='API port (default: 8000)'
    )
    parser.add_argument(
        '--host',
        default='127.0.0.1',
        help='API host (default: 127.0.0.1)'
    )
    parser.add_argument(
        '--config', 
        help='Config file path'
    )
    parser.add_argument(
        '--log-level',
        choices=['DEBUG', 'INFO', 'WARNING', 'ERROR'],
        default='INFO',
        help='Logging level (default: INFO)'
    )
    parser.add_argument(
        '--data-dir',
        default='./data',
        help='Data directory path (default: ./data)'
    )
    parser.add_argument(
        '--pipeline-strategy',
        choices=['basic', 'stateful_fsm', 'distributed_queue'],
        default='distributed_queue',
        help='Pipeline orchestration strategy (default: distributed_queue)'
    )
    
    args = parser.parse_args()
    
    # Setup logging
    logger = setup_logging(args.log_level)
    
    # Setup signal handlers
    signal.signal(signal.SIGINT, signal_handler)
    signal.signal(signal.SIGTERM, signal_handler)
    
    # Load configuration
    config = Config.from_env()
    config.log_level = args.log_level
    config.base_dir = args.data_dir
    
    logger.info(f"Starting RAG System in {args.mode} mode")
    logger.info(f"Pipeline strategy: {args.pipeline_strategy}")
    logger.info(f"Data directory: {config.base_dir}")
    logger.info(f"Database path: {config.db_path}")
     # Create data directories
    Path(config.base_dir).mkdir(exist_ok=True)

    # Initialize and start pipeline
    pipeline = None
    observers = None
    
    try:
        logger.info(f"Initializing RAG pipeline with strategy: {args.pipeline_strategy}")
        
        # Initialize pipeline with the selected strategy
        pipeline = RAGPipeline(
            config, 
            use_stateless=(args.pipeline_strategy in ['stateful_fsm', 'distributed_queue']), 
            use_distributed=(args.pipeline_strategy == 'distributed_queue'), 
            pipeline_strategy=args.pipeline_strategy
        )
        
        logger.info("Starting pipeline components...")
        observers = pipeline.start()
        logger.info("Pipeline started successfully")
        
        if args.mode == 'terminal':
            logger.info("Starting terminal interface...")
            terminal = TerminalInterface(pipeline)
            terminal.start()
        else:
            try:
                import uvicorn
                app = create_app(pipeline)
                logger.info(f"Starting API server on {args.host}:{args.port}")
                uvicorn.run(app, host=args.host, port=args.port, log_level=args.log_level.lower())
            except ImportError:
                logger.error("uvicorn not available. Install with: pip install uvicorn")
                sys.exit(1)
    
    except ImportError as e:
        logger.error(f"Missing dependencies: {e}")
        logger.info("Some ML dependencies might not be installed correctly.")
        logger.info("Try running the demo instead: python demo_main.py")
        logger.info("Or check dependency installation: pip install -r requirements.txt")
        sys.exit(1)
    except KeyboardInterrupt:
        logger.info("Received shutdown signal")
    except Exception as e:
        logger.error(f"Error starting RAG system: {e}")
        logger.debug(f"Full error details:", exc_info=True)
        logger.info("If you're experiencing dependency issues, try:")
        logger.info("1. python demo_main.py (for mock demo)")
        logger.info("2. pip install -r requirements.txt (to fix dependencies)")
        logger.info("3. Check the README.md for setup instructions")
        sys.exit(1)
    finally:
        if pipeline and observers:
            try:
                logger.info("Stopping pipeline...")
                pipeline.stop(observers)
            except Exception as e:
                logger.warning(f"Error stopping pipeline: {e}")
        logger.info("RAG system stopped")


if __name__ == "__main__":
    main()
