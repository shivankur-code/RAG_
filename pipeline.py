import os
import time
import logging
from pathlib import Path
from queue import Queue
from concurrent.futures import ThreadPoolExecutor
from typing import List, Dict, Any
from watchdog.observers import Observer  
from config import Config
from models import DatabaseManager
from ollama_client import OllamaClient
from text_processor import TextProcessor
from image_processor import ImageProcessor  
from embedding_service import EmbeddingService
from vector_store import VectorStore
from file_watcher import FileWatcher
from utils import get_file_hash
# Import evolved pipeline strategies
from evolved_pipeline import (
    BasicSynchronousOrchestrator,
    StatefulFsmOrchestrator, 
    DistributedQueueOrchestrator,
    TextStageProcessor,
    ImageStageProcessor,
    EmbeddingStageProcessor,
    ProcessingTask,
    TaskStatus,
    TaskType,
    create_pipeline_orchestrator
)


logger = logging.getLogger(__name__)


class RAGPipeline:
    """
    Main RAG processing pipeline with both traditional and stateless modes
    
    DISTRIBUTED ARCHITECTURE ISSUES:
    ================================
    
    CURRENT MONOLITHIC PROBLEMS:
    - All services instantiated in same process (__init__ method)
    - Shared memory and resources between all components
    - Single database connection pool
    - Local file system dependencies
    - In-memory task queue
    
    DISTRIBUTED TRANSFORMATION NEEDED:
    1. Replace direct instantiation with service clients
    2. Implement service discovery and health checking
    3. Replace local queue with distributed message queue
    4. Replace SQLite with distributed database cluster
    5. Replace local file system with object storage
    6. Add circuit breakers and retry logic for service calls
    7. Implement distributed configuration management
    """
    
    def __init__(self, config: Config, use_stateless: bool = True, use_distributed: bool = True, pipeline_strategy: str = "distributed_queue"):
        logger.debug(f"Initializing RAG Pipeline with config: {config.__dict__}")
        logger.debug(f"Stateless mode enabled: {use_stateless}")
        logger.debug(f"Distributed mode enabled: {use_distributed}")
        logger.debug(f"Pipeline strategy: {pipeline_strategy}")
        
        self.config = config
        self.use_stateless = use_stateless
        self.use_distributed = use_distributed
        self.pipeline_strategy = pipeline_strategy
        
        # Initialize core components
        logger.debug(f"Database path: {config.db_path}")
        self.db = DatabaseManager(config.db_path)
        
        logger.debug(f"Ollama URL: {config.ollama_base_url}")
        self.ollama_client = OllamaClient(config.ollama_base_url)
        
        logger.debug(f"Text processor config - chunk_size: {config.text_chunk_size}, overlap: {config.text_overlap}")
        self.text_processor = TextProcessor(config.text_chunk_size, config.text_overlap)
        
        logger.debug(f"Image processor with vision model: {config.ollama_vision_model}")
        self.image_processor = ImageProcessor(self.ollama_client, config.ollama_vision_model)
        
        logger.debug(f"Embedding service with model: {config.embedding_model}")
        self.embedding_service = EmbeddingService(config.embedding_model)
        
        vector_dir = os.path.join(config.base_dir, "vectors")
        logger.debug(f"Vector store directory: {vector_dir}, embedding dimension: {self.embedding_service.dimension}")
        self.vector_store = VectorStore(
            self.embedding_service.dimension,
            vector_dir
        )
        
        # Create orchestrator based on strategy
        logger.info(f"Creating {pipeline_strategy} pipeline orchestrator...")
        self.orchestrator = create_pipeline_orchestrator(
            pipeline_strategy, 
            self.db, 
            self.vector_store,
            enable_fsm=(pipeline_strategy in ['stateful_fsm', 'distributed_queue'])
        )
        
        # Register processors
        text_processor = TextStageProcessor(self.text_processor)
        image_processor = ImageStageProcessor(self.image_processor)
        embedding_processor = EmbeddingStageProcessor(self.embedding_service)
        
        self.orchestrator.register_processor(text_processor)
        self.orchestrator.register_processor(image_processor)
        self.orchestrator.register_processor(embedding_processor)
        
        logger.info(f"Registered {len([text_processor, image_processor, embedding_processor])} processors")
        
        # Legacy queue for file watching
        self.processing_queue = Queue()
        logger.debug(f"Processing queue created with max_workers: {config.max_workers}")
        self.executor = ThreadPoolExecutor(max_workers=config.max_workers)
        self.is_running = False
        
        # For distributed queue orchestrator, prepare workers
        if isinstance(self.orchestrator, DistributedQueueOrchestrator):
            self.worker_counts = {
                'text': 2,      # CPU-intensive text processing
                'image': 1,     # GPU-intensive image processing  
                'embedding': 1, # Memory-intensive embedding generation
                'storage': 1    # I/O-intensive database operations
            }
            logger.info(f"Distributed queue orchestrator ready with worker counts: {self.worker_counts}")
        
        logger.info(f"RAG Pipeline initialized successfully (strategy: {pipeline_strategy})")
        logger.debug(f"Pipeline components ready: db={self.db is not None}, ollama={self.ollama_client is not None}, orchestrator={self.orchestrator is not None}")
    
    def start(self):
        """Start the RAG pipeline"""
        logger.debug("Starting RAG pipeline...")
        
        # Health check
        logger.debug("Checking Ollama health...")
        if not self.ollama_client.check_health():
            logger.error("Ollama health check failed - Ollama is not running. Please start Ollama first.")
            raise RuntimeError("Ollama is not running")
        logger.debug("Ollama health check passed")
        
        self.is_running = True
        logger.debug("Pipeline marked as running")
        
        # Setup file watchers
        observers = []
        user_dirs = self._get_user_directories()
        logger.debug(f"Found {len(user_dirs)} user directories to watch: {user_dirs}")
        
        for user_dir in user_dirs:
            logger.debug(f"Setting up file watcher for directory: {user_dir}")
            observer = Observer()
            
            # Use callback for FSM and distributed orchestrators, queue for basic
            if self.pipeline_strategy in ['stateful_fsm', 'distributed_queue']:
                logger.debug(f"Using evolved pipeline callback for {self.pipeline_strategy} orchestrator")
                file_watcher = FileWatcher(self.processing_queue, self.process_file_evolved)
            else:
                logger.debug(f"Using processing queue for {self.pipeline_strategy} orchestrator")
                file_watcher = FileWatcher(self.processing_queue)
            
            observer.schedule(file_watcher, user_dir, recursive=True)
            observer.start()
            observers.append(observer)
            logger.debug(f"File watcher started for: {user_dir}")
            logger.info(f"Started watching directory: {user_dir}")
        
        if self.pipeline_strategy == 'distributed_queue':
            # Start distributed queue workers
            logger.info("Starting distributed queue workers...")
            success = self.orchestrator.start_workers(self.worker_counts)
            if success:
                logger.info(f"Distributed queue workers started: {self.worker_counts}")
                
                # Resume any pending tasks from previous session
                resumed_count = self.orchestrator.resume_pending_tasks()
                if resumed_count > 0:
                    logger.info(f"Resumed {resumed_count} pending tasks from previous session")
            else:
                logger.error("Failed to start distributed queue workers")
        
        # Start regular processing workers for file queue
        logger.debug(f"Starting {self.config.max_workers} file processing workers...")
        for i in range(self.config.max_workers):
            logger.debug(f"Starting worker {i+1}/{self.config.max_workers}")
            self.executor.submit(self._processing_worker)
        
        worker_info = f"distributed queue workers + {self.config.max_workers} file workers" if isinstance(self.orchestrator, DistributedQueueOrchestrator) else f"{self.config.max_workers} workers"
        logger.info(f"RAG pipeline started with {len(observers)} watchers and {worker_info} (strategy: {self.pipeline_strategy})")
        logger.debug(f"Pipeline startup complete - observers: {len(observers)}, strategy: {self.pipeline_strategy}")
        return observers
    
    def stop(self, observers):
        """Stop the RAG pipeline"""
        self.is_running = False
        
        # Stop file watchers
        for observer in observers:
            observer.stop()
            observer.join()
        
        # Stop distributed workers if they were started
        if isinstance(self.orchestrator, DistributedQueueOrchestrator):
            logger.info("Stopping distributed queue workers...")
            self.orchestrator.stop_workers()
        
        # Stop regular workers
        self.executor.shutdown(wait=True)
        
        logger.info("RAG pipeline stopped")
    
    def process_file_evolved(self, user_id: str, file_path: str) -> ProcessingTask:
        """
        Process a file using evolved pipeline orchestrator.
        This replaces the old process_file_stateless method.
        """
        logger.debug(f"Creating evolved pipeline task for file: {file_path}, user: {user_id}")
        
        # Get file hash
        file_hash = get_file_hash(file_path)
        logger.debug(f"File hash: {file_hash}")
        
        # Check if already processed
        existing_file = self.db.get_processed_file(user_id, file_path)
        if existing_file and existing_file.file_hash == file_hash and existing_file.status == 'completed':
            logger.debug(f"File already processed, creating completed task")
            return ProcessingTask(
                task_id=f"{user_id}_{file_hash}_existing",
                task_type=TaskType.TEXT_PROCESSING if file_path.endswith('.txt') else TaskType.IMAGE_PROCESSING,
                user_id=user_id,
                file_path=file_path,
                file_hash=file_hash,
                created_at=time.time(),
                status=TaskStatus.COMPLETED
            )
        
        # Create new task using orchestrator
        task = self.orchestrator.create_processing_task(user_id, file_path, file_hash)
        
        # Process through orchestrator
        processed_task = self.orchestrator.process_task_pipeline(task)
        
        logger.debug(f"Evolved pipeline task processed: {task.task_id}, status: {processed_task.status.value}")
        return processed_task
    
    def _get_user_directories(self) -> List[str]:
        """
        Get all user directories
        """
        base_path = Path(self.config.base_dir)  # Local path dependency
        base_path.mkdir(exist_ok=True)
        user_dirs = []
        
        for user_dir in base_path.iterdir():
            if user_dir.is_dir() and user_dir.name.startswith('user_'):
                text_dir = user_dir / 'text'
                images_dir = user_dir / 'images'
                text_dir.mkdir(exist_ok=True)
                images_dir.mkdir(exist_ok=True)
                user_dirs.extend([str(text_dir), str(images_dir)])
        
        return user_dirs
    
    def _processing_worker(self):
        """
        Worker thread for processing files from file watcher queue.
        This handles the traditional file processing queue.
        """
        worker_id = f"file-worker-{id(self)}"
        logger.debug(f"{worker_id}: File processing worker started")
        
        while self.is_running:
            try:
                # Get file from file watcher queue
                try:
                    user_id, file_path = self.processing_queue.get(timeout=1)
                    logger.debug(f"{worker_id}: Processing file {file_path} for user {user_id}")
                    
                    # Use evolved pipeline
                    task = self.process_file_evolved(user_id, file_path)
                    
                    self.processing_queue.task_done()
                    logger.debug(f"{worker_id}: Completed processing {file_path}")
                    
                except:
                    # No task available or timeout
                    continue
                
            except Exception as e:
                if self.is_running:
                    logger.error(f"{worker_id}: Worker error: {e}")
                continue
        
        logger.debug(f"{worker_id}: File processing worker stopped")
    
    def get_pipeline_stats(self) -> Dict[str, Any]:
        """Get statistics for the evolved pipeline"""
        stats = {
            "pipeline_strategy": self.pipeline_strategy,
            "orchestrator_type": type(self.orchestrator).__name__,
            "is_running": self.is_running
        }
        
        # Get orchestrator-specific stats
        if hasattr(self.orchestrator, 'get_queue_stats'):
            stats['queue_stats'] = self.orchestrator.get_queue_stats()
        
        # Get task status statistics if FSM is enabled
        if hasattr(self.orchestrator, 'get_task_status'):
            try:
                # Get pending tasks count
                pending_tasks = self.db.get_pending_tasks()
                stats['pending_tasks_count'] = len(pending_tasks)
                
                # Count tasks by state
                state_counts = {}
                for task in pending_tasks:
                    state = task.current_state
                    state_counts[state] = state_counts.get(state, 0) + 1
                
                stats['tasks_by_state'] = state_counts
                
            except Exception as e:
                logger.error(f"Failed to get task statistics: {e}")
                stats['task_stats_error'] = str(e)
        
        return stats
    
    def get_stateless_stats(self) -> Dict[str, Any]:
        """Get statistics for pipeline processing (renamed from get_stateless_stats for clarity)"""
        return self.get_pipeline_stats()
    
    def process_file(self, user_id: str, file_path: str):
        """
        Process a single file
        
        DISTRIBUTED ARCHITECTURE PROBLEMS & SOLUTIONS:
        ==============================================
        
        CURRENT MONOLITHIC ISSUES:
        1. DIRECT FILE ACCESS: Assumes file is on local filesystem
        2. SYNCHRONOUS PROCESSING: All steps in same process/thread
        3. SHARED RESOURCES: Database, embedding service, vector store all local
        4. NO FAULT TOLERANCE: Failure in any step fails entire process
        5. NO LOAD BALANCING: Can't distribute work based on resource availability
        6. TIGHT COUPLING: All components must be available in same process
        
        DISTRIBUTED TRANSFORMATION NEEDED:
        1. FILE DOWNLOAD: Download from S3/MinIO to local temp before processing
        2. ASYNC TASK FLOW: Each step becomes separate distributed task
        3. SERVICE CALLS: Replace direct calls with HTTP/gRPC service calls
        4. RETRY LOGIC: Handle service failures with exponential backoff
        5. CIRCUIT BREAKERS: Prevent cascading failures across services
        6. TASK QUEUES: Each processing step publishes next task to queue
        """
        logger.debug(f"Starting file processing - user_id={user_id}, file_path={file_path}")
        
        try:
            logger.info(f"Processing file {file_path} for user {user_id}")
            
            # Check if file exists
            if not os.path.exists(file_path):
                logger.error(f"File not found: {file_path}")
                return
            
            logger.debug(f"Calculating hash for file: {file_path}")
            # Calculate file hash for change detection
            current_hash = get_file_hash(file_path)
            logger.debug(f"File hash calculated: {current_hash}")
            
            logger.debug(f"Checking if file already processed in database...")
            # Check if file was already processed
            existing_file = self.db.get_processed_file(user_id, file_path)
            
            if existing_file:
                logger.debug(f"Found existing file record: id={existing_file.id}, status={existing_file.status}, hash={existing_file.file_hash}")
                if existing_file.file_hash == current_hash and existing_file.status == 'completed':
                    logger.info(f"File {file_path} already processed with same hash, skipping")
                    return
                else:
                    logger.debug(f"File changed or processing incomplete, will reprocess")
            else:
                logger.debug("No existing file record found, creating new one")
            
            # Determine file type by extension
            file_type = 'text' if file_path.endswith('.txt') else 'image'
            logger.debug(f"Determined file type: {file_type} for {file_path}")
            
            # Create or update database record
            if not existing_file:
                logger.debug(f"Creating new processed file record...")
                processed_file = self.db.create_processed_file(user_id, file_path, file_type, current_hash)
                logger.debug(f"Created processed file record: id={processed_file.id}")
            else:
                logger.debug(f"Updating existing file record...")
                processed_file = existing_file
                processed_file.file_hash = current_hash
            
            logger.debug(f"Updating file status to 'processing' for file_id={processed_file.id}")
            self.db.update_file_status(user_id, file_path, 'processing')
            
            # Process file based on type
            logger.debug(f"Starting {file_type} processing for {file_path}")
            if file_type == 'text':
                logger.debug(f"Using text processor for {file_path}")
                result = self.text_processor.process_file(file_path)
            else:
                logger.debug(f"Using image processor for {file_path}")
                result = self.image_processor.process_file(file_path)
            
            logger.debug(f"Processing completed, got {len(result['chunks'])} chunks")
            
            # Save processed chunks to database
            logger.debug(f"Saving {len(result['chunks'])} chunks to database...")
            self.db.save_chunks(processed_file.id, user_id, result['chunks'])
            logger.debug(f"Chunks saved successfully")
            
            # ❌ DISTRIBUTED PROBLEM: In-process embedding generation (resource intensive)
            # ✅ DISTRIBUTED SOLUTION: Dedicated embedding service cluster
            # Example: embeddings = EmbeddingServiceClient.generate_embeddings_async(chunk_texts)
            chunk_texts = [chunk['content'] for chunk in result['chunks']]
            logger.debug(f"Generating embeddings for {len(chunk_texts)} chunks...")
            embeddings = self.embedding_service.embed_texts(chunk_texts)  # CPU/GPU intensive
            logger.debug(f"Generated {len(embeddings)} embeddings")
            
            # ❌ DISTRIBUTED PROBLEM: Direct database query
            # ✅ DISTRIBUTED SOLUTION: Database service API
            logger.debug(f"Preparing metadata for vector store...")
            chunk_metadata = []
            chunks = self.db.get_chunks(processed_file.id)
            logger.debug(f"Retrieved {len(chunks)} chunks from database")
            
            for i, chunk in enumerate(chunks):
                metadata = {
                    'chunk_id': chunk.id,
                    'file_id': chunk.file_id,
                    'user_id': chunk.user_id,
                    'file_path': file_path,
                    'file_type': file_type,
                    'content': chunk.content,
                    'chunk_index': chunk.chunk_index,
                    'start_char': chunk.start_char,
                    'end_char': chunk.end_char
                }
                chunk_metadata.append(metadata)
                logger.debug(f"Prepared metadata for chunk {i+1}/{len(chunks)}: chunk_id={chunk.id}")
            
            # ❌ DISTRIBUTED PROBLEM: Local vector store
            # ✅ DISTRIBUTED SOLUTION: Distributed vector database (Weaviate/Pinecone/Qdrant)
            # Example: VectorStoreServiceClient.add_embeddings_batch(user_id, embeddings, chunk_metadata)
            logger.debug(f"Adding {len(embeddings)} embeddings to vector store for user {user_id}")
            self.vector_store.add_embeddings(user_id, embeddings, chunk_metadata)  # Local storage
            logger.debug(f"Embeddings added to vector store successfully")
            
            # ❌ DISTRIBUTED PROBLEM: Direct database update
            # ✅ DISTRIBUTED SOLUTION: Database service transaction
            logger.debug(f"Updating file status to 'completed'")
            self.db.update_file_status(user_id, file_path, 'completed')
            
            logger.info(f"Successfully processed file {file_path} for user {user_id}")
            logger.debug(f"File processing completed successfully: {len(chunks)} chunks, {len(embeddings)} embeddings")
            
        except Exception as e:
            logger.error(f"Error processing file {file_path}: {e}")
            logger.debug(f"Exception details: {type(e).__name__}: {str(e)}", exc_info=True)
            if 'processed_file' in locals():
                # ❌ DISTRIBUTED PROBLEM: Direct database error handling
                # ✅ DISTRIBUTED SOLUTION: Database service with retry and dead letter queue
                logger.debug(f"Updating file status to 'failed' with error: {str(e)}")
                self.db.update_file_status(user_id, file_path, 'failed', str(e))
    
    def query(self, user_id: str, query: str, top_k: int = 5, debug: bool = False) -> Dict[str, Any]:
        """
        Query the RAG system
        
        DISTRIBUTED ARCHITECTURE CHALLENGES:
        ====================================
        
        CURRENT MONOLITHIC PROBLEMS:
        1. SYNCHRONOUS PIPELINE: All steps in same request/thread
        2. LOCAL SERVICES: Embedding and vector search in same process
        3. NO CACHING: No distributed cache for common queries
        4. NO LOAD BALANCING: Single embedding/LLM service instance
        5. NO FAULT TOLERANCE: Failure in any service fails entire query
        
        DISTRIBUTED IMPROVEMENTS NEEDED:
        1. ASYNC QUERY PIPELINE: Each step as separate service call
        2. DISTRIBUTED CACHING: Redis cache for embeddings and results
        3. LOAD BALANCING: Multiple embedding/LLM service instances
        4. CIRCUIT BREAKERS: Graceful degradation on service failures
        5. RESULT STREAMING: Stream results as they become available
        """
        try:
            start_time = time.time()
            
            logger.info(f"Processing query for user {user_id}: {query}")
            
            # ❌ DISTRIBUTED PROBLEM: Single embedding service call
            # ✅ DISTRIBUTED SOLUTION: Load-balanced embedding service cluster
            # Example: query_embedding = EmbeddingServiceLB.embed_text_with_retry(query)
            query_embedding = self.embedding_service.embed_single_text(query)
            
            # ❌ DISTRIBUTED PROBLEM: Local vector search
            # ✅ DISTRIBUTED SOLUTION: Distributed vector database cluster
            # Example: search_results = WeaviateCluster.similarity_search(user_id, query_embedding, top_k)
            search_results = self.vector_store.search(user_id, query_embedding, top_k)
            
            if not search_results:
                return {
                    "answer": "No relevant information found for your query.",
                    "sources": [],
                    "debug_info": {
                        "query": query,
                        "user_id": user_id,
                        "processing_time": time.time() - start_time,
                        "num_results": 0
                    } if debug else None
                }
            
            # Generate context from top results
            context_parts = []
            sources = []
            
            for result in search_results:
                context_parts.append(f"[Source: {os.path.basename(result['file_path'])}] {result['content']}")
                sources.append({
                    "file_name": os.path.basename(result['file_path']),
                    "file_path": result['file_path'],
                    "chunk_index": result['chunk_index'],
                    "start_char": result['start_char'],
                    "end_char": result['end_char'],
                    "similarity_score": result['similarity_score']
                })
            
            context = "\\n\\n".join(context_parts)
            
            # ❌ DISTRIBUTED PROBLEM: Single Ollama instance
            # ✅ DISTRIBUTED SOLUTION: Load-balanced LLM service cluster
            # Example: answer = LLMServiceLB.generate_with_retry(prompt, timeout=30)
            prompt = f"""Based on the following context, answer the user's question. If the context doesn't contain enough information, say so.

Context:
{context}

Question: {query}

Answer:"""
            
            answer = self.ollama_client.generate_text(self.config.ollama_text_model, prompt)
            
            result = {
                "answer": answer,
                "sources": sources,
                "debug_info": {
                    "query": query,
                    "user_id": user_id,
                    "processing_time": time.time() - start_time,
                    "num_results": len(search_results),
                    "context": context
                } if debug else None
            }
            
            logger.info(f"Query processed for user {user_id} in {time.time() - start_time:.2f}s")
            return result
            
        except Exception as e:
            logger.error(f"Error processing query: {e}")
            return {
                "error": str(e),
                "answer": "An error occurred while processing your query.",
                "sources": []
            }
    
    def get_user_stats(self, user_id: str) -> Dict[str, Any]:
        """
        Get statistics for a user
        
        ❌ DISTRIBUTED PROBLEM: Direct local service calls
        ✅ DISTRIBUTED SOLUTION: Aggregate stats from multiple distributed services
        """
        try:
            # ❌ PROBLEM: Local vector store query
            # ✅ SOLUTION: Distributed vector database API call
            vector_stats = self.vector_store.get_user_stats(user_id)
            
            # ❌ PROBLEM: Direct database session
            # ✅ SOLUTION: Database service API call
            with self.db.get_session() as session:
                from models import ProcessedFile
                file_count = session.query(ProcessedFile).filter(
                    ProcessedFile.user_id == user_id,
                    ProcessedFile.status == 'completed'
                ).count()
            
            return {
                "user_id": user_id,
                "total_files": file_count,
                "total_embeddings": vector_stats["total_embeddings"],
                "total_chunks": vector_stats["total_chunks"],
                "embedding_dimension": vector_stats["dimension"]
            }
        except Exception as e:
            logger.error(f"Error getting stats for user {user_id}: {e}")
            return {"error": str(e)}
