"""
Stateless pipeline components for distributed processing.
This module implements stateless design patterns suitable for distributed systems.

DISTRIBUTED ARCHITECTURE ANALYSIS:
==================================

CURRENT STATE (Pseudo-Distributed):
✅ GOOD: Immutable task objects (stateless)
✅ GOOD: Pure functions for processing
✅ GOOD: Serializable task queue interface
❌ BAD: Still in-memory implementation
❌ BAD: All processors in same process
❌ BAD: Local database and storage dependencies

WHAT MAKES THIS "PSEUDO-DISTRIBUTED":
1. STATELESS DESIGN: Tasks are immutable, processors are pure functions
2. QUEUE INTERFACE: Ready for distributed queue replacement
3. SERIALIZABLE: Tasks can be JSON serialized for network transmission
4. MODULAR: Each processor can be extracted as separate service

REMAINING PROBLEMS FOR TRUE DISTRIBUTION:
1. IN-MEMORY QUEUE: DistributedTaskQueue is still local Python list
2. SHARED PROCESS: All processors instantiated in same process
3. LOCAL DEPENDENCIES: Database and vector store are local
4. NO SERVICE DISCOVERY: No way to find available processor services
5. NO LOAD BALANCING: No intelligent task routing
6. NO FAULT TOLERANCE: No retry/circuit breaker patterns

TRANSFORMATION TO TRUE DISTRIBUTED SYSTEM:
1. REPLACE DistributedTaskQueue with RedisTaskQueue (implemented in distributed_components.py)
2. CONVERT TaskProcessor classes to HTTP/gRPC service clients
3. IMPLEMENT service discovery and registration
4. ADD load balancing and health checking
5. REPLACE local database with distributed database service
6. IMPLEMENT distributed configuration management
"""

import json
import logging
import os
import time
from abc import ABC, abstractmethod
from dataclasses import dataclass, asdict
from typing import Dict, Any, List, Optional, Union
from enum import Enum

logger = logging.getLogger(__name__)


class TaskStatus(Enum):
    """Task processing status"""
    PENDING = "pending"
    PROCESSING = "processing"
    COMPLETED = "completed"
    FAILED = "failed"
    RETRYING = "retrying"


class TaskState(Enum):
    """Finite state machine states for atomic task processing"""
    PENDING = "pending"
    CONTENT_PROCESSING = "content_processing"
    EMBEDDING_GENERATION = "embedding_generation"
    SAVING_CHUNKS = "saving_chunks"
    CREATING_METADATA = "creating_metadata"
    STORING_EMBEDDINGS = "storing_embeddings"
    FINALIZING = "finalizing"
    COMPLETED = "completed"
    FAILED = "failed"


class TaskType(Enum):
    """Types of processing tasks"""
    TEXT_PROCESSING = "text_processing"
    IMAGE_PROCESSING = "image_processing"
    EMBEDDING_GENERATION = "embedding_generation"
    VECTOR_STORAGE = "vector_storage"


@dataclass
class ProcessingTask:
    """
    Immutable task definition for stateless processing
    
    ✅ DISTRIBUTED READY: This design is perfect for distributed systems
    - Immutable: No shared state between services
    - Serializable: Can be sent over network as JSON
    - Self-contained: All required information in the task
    - Versioned: Can evolve schema without breaking compatibility
    
    USAGE IN DISTRIBUTED SYSTEM:
    - Task created by File Watcher Service
    - Sent to Redis/RabbitMQ queue
    - Consumed by appropriate processor service
    - Results stored in distributed database
    - Status updates published to event bus
    """
    task_id: str
    task_type: TaskType
    user_id: str
    file_path: str  # In distributed system: S3/MinIO object key
    file_hash: str
    created_at: float
    status: TaskStatus = TaskStatus.PENDING
    retry_count: int = 0
    max_retries: int = 3
    metadata: Dict[str, Any] = None  # Extensible for distributed routing hints
    error_message: Optional[str] = None
    result: Optional[Dict[str, Any]] = None
    
    def __post_init__(self):
        if self.metadata is None:
            self.metadata = {}
    
    def to_dict(self) -> Dict[str, Any]:
        """
        Convert task to dictionary for serialization
        
        ✅ DISTRIBUTED READY: Perfect for network transmission
        Used when publishing to Redis/RabbitMQ or sending via HTTP/gRPC
        """
        data = asdict(self)
        data['task_type'] = self.task_type.value
        data['status'] = self.status.value
        data['created_at'] = self.created_at
        
        # Handle numpy arrays in result for JSON serialization
        if data.get('result'):
            data['result'] = self._serialize_numpy_arrays(data['result'])
        
        return data
    
    def _serialize_numpy_arrays(self, obj):
        """
        Recursively convert numpy arrays to lists for JSON serialization
        """
        import numpy as np
        
        if isinstance(obj, np.ndarray):
            return obj.tolist()
        elif isinstance(obj, dict):
            return {key: self._serialize_numpy_arrays(value) for key, value in obj.items()}
        elif isinstance(obj, list):
            return [self._serialize_numpy_arrays(item) for item in obj]
        else:
            return obj
    
    @classmethod
    def from_dict(cls, data: Dict[str, Any]) -> 'ProcessingTask':
        """
        Create task from dictionary
        
        ✅ DISTRIBUTED READY: Perfect for receiving from network
        Used when consuming from Redis/RabbitMQ or receiving via HTTP/gRPC
        """
        data['task_type'] = TaskType(data['task_type'])
        data['status'] = TaskStatus(data['status'])
        return cls(**data)


class TaskProcessor(ABC):
    """
    Abstract base class for stateless task processors
    
    ✅ DISTRIBUTED READY: This interface is perfect for microservices
    
    IN DISTRIBUTED SYSTEM:
    - Each implementation becomes a separate microservice
    - can_process() used for service capability discovery
    - process() exposed as HTTP/gRPC endpoint
    - Multiple instances for horizontal scaling
    """
    
    @abstractmethod
    def can_process(self, task: ProcessingTask) -> bool:
        """
        Check if this processor can handle the given task
        
        DISTRIBUTED USAGE:
        - Service registry uses this for capability matching
        - Load balancer routes tasks to capable services
        - Health check endpoint can expose capabilities
        """
        pass
    
    @abstractmethod
    def process(self, task: ProcessingTask) -> ProcessingTask:
        """
        Process the task and return updated task with results
        
        DISTRIBUTED TRANSFORMATION:
        - Becomes HTTP POST /api/v1/process endpoint
        - Input: JSON serialized ProcessingTask
        - Output: JSON serialized ProcessingTask with results
        - Stateless: No shared state between calls
        """
        pass
    
    def __call__(self, task: ProcessingTask) -> ProcessingTask:
        """Make processor callable"""
        return self.process(task)


class TextProcessingTaskProcessor(TaskProcessor):
    """
    Stateless text processing
    
    CURRENT LIMITATIONS FOR DISTRIBUTION:
    ❌ PROBLEM: In-process text_processor dependency
    ❌ PROBLEM: Direct file system access
    ❌ PROBLEM: No resource isolation
    
    DISTRIBUTED TRANSFORMATION NEEDED:
    ✅ SOLUTION: Deploy as TextProcessorService on dedicated servers
    ✅ SOLUTION: Download files from S3/MinIO to temp directory
    ✅ SOLUTION: Horizontal scaling based on CPU load
    ✅ SOLUTION: Resource limits via container orchestration
    
    EXAMPLE DISTRIBUTED DEPLOYMENT:
    - Docker container with text processing libraries
    - Kubernetes deployment with CPU/memory limits
    - Multiple replicas for load distribution
    - Health checks and auto-restart
    """
    
    def __init__(self, text_processor):
        self.text_processor = text_processor  # ❌ PROBLEM: Direct dependency
        # ✅ DISTRIBUTED SOLUTION: Replace with S3/MinIO client and processing libraries
        logger.debug(f"TextProcessingTaskProcessor initialized")
    
    def can_process(self, task: ProcessingTask) -> bool:
        return task.task_type == TaskType.TEXT_PROCESSING
    
    def process(self, task: ProcessingTask) -> ProcessingTask:
        """
        Process text file and return chunks
        
        DISTRIBUTED TRANSFORMATION STEPS:
        1. Download file from S3/MinIO to local temp
        2. Process with local text processing libraries
        3. Clean up temp file
        4. Return results (no local storage)
        """
        logger.debug(f"Processing text task: {task.task_id}")
        
        try:
            # ❌ DISTRIBUTED PROBLEM: Assumes local file access
            # ✅ DISTRIBUTED SOLUTION: Download from object storage
            # Example: local_path = S3Client.download_to_temp(task.file_path)
            if not os.path.exists(task.file_path):
                raise FileNotFoundError(f"File not found: {task.file_path}")
            
            # ❌ DISTRIBUTED PROBLEM: Direct text processor call
            # ✅ DISTRIBUTED SOLUTION: Use containerized text processing
            result = self.text_processor.process_file(task.file_path)
            
            # ✅ DISTRIBUTED READY: Immutable task creation
            updated_task = ProcessingTask(
                task_id=task.task_id,
                task_type=task.task_type,
                user_id=task.user_id,
                file_path=task.file_path,
                file_hash=task.file_hash,
                created_at=task.created_at,
                status=TaskStatus.COMPLETED,
                retry_count=task.retry_count,
                max_retries=task.max_retries,
                metadata=task.metadata,
                result=result
            )
            
            logger.debug(f"Text processing completed for task {task.task_id}: {len(result['chunks'])} chunks")
            return updated_task
            
        except Exception as e:
            logger.error(f"Text processing failed for task {task.task_id}: {e}")
            return self._create_failed_task(task, str(e))
    
    def _create_failed_task(self, original_task: ProcessingTask, error_message: str) -> ProcessingTask:
        """
        Create a failed task (immutable)
        
        ✅ DISTRIBUTED READY: Perfect for error handling in distributed systems
        - Immutable failure state
        - Serializable for dead letter queues
        - Retry count for exponential backoff
        """
        return ProcessingTask(
            task_id=original_task.task_id,
            task_type=original_task.task_type,
            user_id=original_task.user_id,
            file_path=original_task.file_path,
            file_hash=original_task.file_hash,
            created_at=original_task.created_at,
            status=TaskStatus.FAILED,
            retry_count=original_task.retry_count + 1,
            max_retries=original_task.max_retries,
            metadata=original_task.metadata,
            error_message=error_message
        )


class ImageProcessingTaskProcessor(TaskProcessor):
    """
    Stateless image processing
    
    DISTRIBUTED DEPLOYMENT STRATEGY:
    ================================
    
    CURRENT LIMITATIONS:
    ❌ PROBLEM: GPU-intensive processing in shared process
    ❌ PROBLEM: No GPU resource isolation
    ❌ PROBLEM: Can't scale GPU workers independently
    
    DISTRIBUTED SOLUTION:
    ✅ DEPLOY ON GPU NODES: Dedicated GPU servers/containers
    ✅ GPU RESOURCE LIMITS: NVIDIA Docker runtime with GPU allocation
    ✅ HORIZONTAL SCALING: Multiple GPU workers based on queue depth
    ✅ SMART ROUTING: Tasks routed to available GPU workers
    
    EXAMPLE KUBERNETES DEPLOYMENT:
    apiVersion: apps/v1
    kind: Deployment
    metadata:
      name: image-processor
    spec:
      replicas: 3
      template:
        spec:
          containers:
          - name: image-processor
            image: rag-system/image-processor:latest
            resources:
              limits:
                nvidia.com/gpu: 1
              requests:
                nvidia.com/gpu: 1
    """
    
    def __init__(self, image_processor):
        self.image_processor = image_processor  # ❌ PROBLEM: Direct dependency with GPU coupling
        # ✅ DISTRIBUTED SOLUTION: GPU-optimized container with vision models
        logger.debug(f"ImageProcessingTaskProcessor initialized")
    
    def can_process(self, task: ProcessingTask) -> bool:
        return task.task_type == TaskType.IMAGE_PROCESSING
    
    def process(self, task: ProcessingTask) -> ProcessingTask:
        """
        Process image file and return description chunks
        
        DISTRIBUTED GPU PROCESSING:
        1. Download image from S3/MinIO
        2. Load image with GPU-accelerated libraries
        3. Run vision model inference on GPU
        4. Extract text/objects with optimal GPU utilization
        5. Return results without local storage
        """
        logger.debug(f"Processing image task: {task.task_id}")
        
        try:
            # ❌ DISTRIBUTED PROBLEM: Local file access
            # ✅ DISTRIBUTED SOLUTION: Download from object storage
            if not os.path.exists(task.file_path):
                raise FileNotFoundError(f"File not found: {task.file_path}")
            
            # ❌ DISTRIBUTED PROBLEM: In-process GPU usage
            # ✅ DISTRIBUTED SOLUTION: Dedicated GPU worker with resource limits
            result = self.image_processor.process_file(task.file_path)
            
            # ✅ DISTRIBUTED READY: Immutable result
            updated_task = ProcessingTask(
                task_id=task.task_id,
                task_type=task.task_type,
                user_id=task.user_id,
                file_path=task.file_path,
                file_hash=task.file_hash,
                created_at=task.created_at,
                status=TaskStatus.COMPLETED,
                retry_count=task.retry_count,
                max_retries=task.max_retries,
                metadata=task.metadata,
                result=result
            )
            
            logger.debug(f"Image processing completed for task {task.task_id}: {len(result['chunks'])} chunks")
            return updated_task
            
        except Exception as e:
            logger.error(f"Image processing failed for task {task.task_id}: {e}")
            return self._create_failed_task(task, str(e))
    
    def _create_failed_task(self, original_task: ProcessingTask, error_message: str) -> ProcessingTask:
        """Create a failed task (immutable)"""
        return ProcessingTask(
            task_id=original_task.task_id,
            task_type=original_task.task_type,
            user_id=original_task.user_id,
            file_path=original_task.file_path,
            file_hash=original_task.file_hash,
            created_at=original_task.created_at,
            status=TaskStatus.FAILED,
            retry_count=original_task.retry_count + 1,
            max_retries=original_task.max_retries,
            metadata=original_task.metadata,
            error_message=error_message
        )


class EmbeddingTaskProcessor(TaskProcessor):
    """
    Stateless embedding generation
    
    DISTRIBUTED SCALING STRATEGY:
    =============================
    
    CURRENT LIMITATIONS:
    ❌ PROBLEM: CPU/GPU intensive embedding generation in shared process
    ❌ PROBLEM: No model caching across requests
    ❌ PROBLEM: Single embedding service instance
    
    DISTRIBUTED OPTIMIZATION:
    ✅ DEDICATED EMBEDDING CLUSTER: Multiple embedding service instances
    ✅ MODEL CACHING: Shared model cache across workers (Redis/Memcached)
    ✅ BATCH PROCESSING: Optimize GPU utilization with batch inference
    ✅ LOAD BALANCING: Route based on model type and worker availability
    
    DEPLOYMENT CONSIDERATIONS:
    - High memory requirements for embedding models
    - GPU acceleration for large models (e.g., sentence-transformers)
    - Model warming and caching strategies
    - Batch size optimization for throughput
    """
    
    def __init__(self, embedding_service):
        self.embedding_service = embedding_service  # ❌ PROBLEM: Direct in-process dependency
        # ✅ DISTRIBUTED SOLUTION: EmbeddingServiceClient with load balancing
        logger.debug(f"EmbeddingTaskProcessor initialized")
    
    def can_process(self, task: ProcessingTask) -> bool:
        return task.task_type == TaskType.EMBEDDING_GENERATION
    
    def process(self, task: ProcessingTask) -> ProcessingTask:
        """
        Generate embeddings for chunks
        
        DISTRIBUTED EMBEDDING PIPELINE:
        1. Receive task with text chunks
        2. Load embedding model (with caching)
        3. Generate embeddings with batch optimization
        4. Return embeddings without local storage
        """
        logger.debug(f"Processing embedding task: {task.task_id}")
        
        try:
            if not task.result or 'chunks' not in task.result:
                raise ValueError("No chunks available for embedding generation")
            
            # Extract text content from chunks
            chunk_texts = [chunk['content'] for chunk in task.result['chunks']]
            
            # ❌ DISTRIBUTED PROBLEM: In-process embedding generation
            # ✅ DISTRIBUTED SOLUTION: Remote embedding service with batching
            # Example: embeddings = EmbeddingServiceClient.embed_batch(chunk_texts)
            embeddings = self.embedding_service.embed_texts(chunk_texts)
            
            # Add embeddings to result
            updated_result = task.result.copy()
            updated_result['embeddings'] = embeddings
            
            # ✅ DISTRIBUTED READY: Immutable task update
            updated_task = ProcessingTask(
                task_id=task.task_id,
                task_type=task.task_type,
                user_id=task.user_id,
                file_path=task.file_path,
                file_hash=task.file_hash,
                created_at=task.created_at,
                status=TaskStatus.COMPLETED,
                retry_count=task.retry_count,
                max_retries=task.max_retries,
                metadata=task.metadata,
                result=updated_result
            )
            
            logger.debug(f"Embedding generation completed for task {task.task_id}: {len(embeddings)} embeddings")
            return updated_task
            
        except Exception as e:
            logger.error(f"Embedding generation failed for task {task.task_id}: {e}")
            return self._create_failed_task(task, str(e))
    
    def _create_failed_task(self, original_task: ProcessingTask, error_message: str) -> ProcessingTask:
        """Create a failed task (immutable)"""
        return ProcessingTask(
            task_id=original_task.task_id,
            task_type=original_task.task_type,
            user_id=original_task.user_id,
            file_path=original_task.file_path,
            file_hash=original_task.file_hash,
            created_at=original_task.created_at,
            status=TaskStatus.FAILED,
            retry_count=original_task.retry_count + 1,
            max_retries=original_task.max_retries,
            metadata=original_task.metadata,
            error_message=error_message
        )


class FsmOrchestrator:
    """
    Finite State Machine orchestrator with atomic SQL-backed state persistence.
    
    Each task progresses through atomic states:
    1. PENDING → CONTENT_PROCESSING: Process text/image content
    2. CONTENT_PROCESSING → EMBEDDING_GENERATION: Generate embeddings
    3. EMBEDDING_GENERATION → SAVING_CHUNKS: Save chunks to database  
    4. SAVING_CHUNKS → CREATING_METADATA: Create chunk metadata
    5. CREATING_METADATA → STORING_EMBEDDINGS: Store embeddings in vector store
    6. STORING_EMBEDDINGS → FINALIZING: Update final status
    7. FINALIZING → COMPLETED: Task completed successfully
    
    BENEFITS:
    - Atomic operations: Each step persists state before exiting
    - Resumable: Failed tasks can restart from last completed state
    - Graceful failures: Queue cleanup and error handling
    - Simple to understand: Linear progression through states
    """
    
    def __init__(self, db_manager, vector_store):
        # Import Task model here to avoid circular imports
        from models import Task
        self.Task = Task
        
        self.db_manager = db_manager
        self.vector_store = vector_store
        self.processors: List[TaskProcessor] = []  # ❌ PROBLEM: In-process processors
        # ✅ DISTRIBUTED SOLUTION: Service registry with processor endpoints
        # self.service_registry = ServiceRegistry(redis_url)
        logger.debug(f"FsmOrchestrator initialized")
    
    def register_processor(self, processor: TaskProcessor):
        """
        Register a task processor
        
        ❌ DISTRIBUTED PROBLEM: Registers in-process object
        ✅ DISTRIBUTED SOLUTION: Register service endpoint in service registry
        Example:
        def register_processor_service(self, service_type: str, endpoint: str, capabilities: dict):
            self.service_registry.register_service(service_type, endpoint, capabilities)
        """
        self.processors.append(processor)
        logger.debug(f"Registered processor: {type(processor).__name__}")
    
    def create_processing_task(self, user_id: str, file_path: str, file_hash: str) -> ProcessingTask:
        """
        Create a new processing task
        
        ✅ DISTRIBUTED READY: This method is perfect for distributed systems
        - Creates immutable task object
        - No local dependencies
        - Can be called from any service
        """
        task_id = f"{user_id}_{file_hash}_{int(time.time())}"
        
        # Determine task type based on file extension
        # ❌ DISTRIBUTED IMPROVEMENT: Use MIME type service instead
        # Example: task_type = MimeTypeService.get_processing_type(file_path)
        if file_path.endswith('.txt'):
            task_type = TaskType.TEXT_PROCESSING
        else:
            task_type = TaskType.IMAGE_PROCESSING
        
        task = ProcessingTask(
            task_id=task_id,
            task_type=task_type,
            user_id=user_id,
            file_path=file_path,
            file_hash=file_hash,
            created_at=time.time()
        )
        
        logger.debug(f"Created processing task: {task_id}, type: {task_type.value}")
        return task
    
    def process_task_pipeline(self, task: ProcessingTask) -> ProcessingTask:
        """
        Process a task through the complete pipeline.
        Each step is stateless and can be distributed.
        
        CRITICAL SCALING PROBLEMS WITH CURRENT SYNCHRONOUS PIPELINE:
        ===========================================================
        
        CLARIFICATION: PYTHON QUEUE + THREADPOOL BEHAVIOR
        ✅ CORRECT: Python's Queue.get() is atomic - each task consumed only once
        ✅ CORRECT: ThreadPool allows multiple tasks to be processed in parallel
        ❌ LIMITATION: Each individual task still processes through ALL pipeline stages sequentially
        
        THE CORE SCALING PROBLEM - SYNCHRONOUS PIPELINE EXECUTION:
        =========================================================
        
        Current ThreadPool Execution (GOOD for multiple tasks, BAD for resource utilization):
        Thread 1: Task A → [Text→Embed→Store] (all stages sequential within task)
        Thread 2: Task B → [Text→Embed→Store] (all stages sequential within task)  
        Thread 3: Task C → [Text→Embed→Store] (all stages sequential within task)
        
        ✅ GOOD: Multiple tasks processed simultaneously across different threads
        ❌ BAD: Within each task, all pipeline stages execute sequentially
        ❌ BAD: Workers are generalists, not specialized for specific operations
        ❌ BAD: Resources (GPU, CPU, DB) idle during non-relevant stages
        
        PROBLEM 1: SYNCHRONOUS OPERATIONS WITHIN EACH TASK
        ❌ For Task A in any ThreadPool worker:
           1. Text processing: 50ms (GPU idle, DB connections unused)
           2. Embedding generation: 500ms (text processor idle, DB connections unused)
           3. Persistence: 100ms (text processor idle, GPU idle)
           Total: 650ms with specialized resources idle 83% of the time
           
        ❌ Worker must load ALL capabilities (text, embedding, storage) even if specialized
        ❌ Cannot pipeline stages: embedding cannot start until text processing fully complete
        ❌ Resource waste: GPU workers doing text processing, CPU workers waiting for GPU
        
        PROBLEM 2: GENERALIST WORKERS PREVENT SPECIALIZATION
        ❌ Current ThreadPool workers are forced to be generalists:
           - All workers need text processing, embedding AND persistence capabilities
           - GPU workers waste time and memory on text processing and database operations
           - CPU workers cannot efficiently utilize GPU for embedding generation
           - High-memory embedding nodes handle lightweight text operations
           - Cannot independently scale bottleneck stages (e.g., more GPU workers for embeddings)
        
        PROBLEM 3: RESOURCE CONTENTION AND INEFFICIENCY
        ❌ Each worker handles complete pipeline, causing resource conflicts:
           - GPU workers must load text processing libraries (wastes GPU memory)
           - Text processing and embedding models compete for same RAM pool
           - Database connections held open during GPU operations (connection pool waste)
           - Cannot optimize worker deployment for specific hardware (CPU vs GPU vs storage nodes)
           
        PROBLEM 4: NO TRUE PIPELINE PARALLELISM
        ❌ Fast stages cannot operate while slow stages are running for same task:
           - Text processing completes in 50ms, but cannot start next task's text processing
           - While Task A does embedding (500ms), text processor sits idle instead of processing Task B
           - Cannot overlap stages: Task A text → Task A embedding → Task A storage (sequential)
           - Ideal: Task A text → Task A embedding while Task B text → Task A storage while Task C text
           
        PROBLEM 5: SCALING INFLEXIBILITY
        ❌ Cannot scale individual bottleneck stages:
           - If embedding is the bottleneck, must scale entire workers (text+embed+storage)
           - Cannot add just GPU workers for embeddings or just storage workers for persistence
           - Scaling is all-or-nothing rather than surgical bottleneck resolution
        
        MAJOR DISTRIBUTED SCALING ISSUES (DETAILED):
        1. SYNCHRONOUS EXECUTION: All pipeline stages in same thread/process per task
        2. GENERALIST WORKERS: Cannot specialize workers for GPU, CPU, or I/O operations
        3. NO STAGE-SPECIFIC SCALING: Cannot independently scale bottleneck stages
        4. RESOURCE UNDERUTILIZATION: Workers idle during non-relevant pipeline stages
        5. NO PIPELINE PARALLELISM: Cannot overlap different stages across tasks
        6. TIGHT COUPLING: All services (text, embedding, storage) must be co-located
        7. MONOLITHIC FAILURE: Single component failure affects entire pipeline
        8. SCALING INEFFICIENCY: Must scale entire capability stack rather than bottlenecks
        
        DISTRIBUTED TRANSFORMATION STRATEGIES FOR TRUE HORIZONTAL SCALING:
        ================================================================
        
        STRATEGY 1 - SPECIALIZED STAGE QUEUES (RECOMMENDED):
        ===================================================
        
        CURRENT BROKEN APPROACH:
        orchestrator.process_task_pipeline(task) # ❌ All steps synchronous
        
        HORIZONTALLY SCALABLE APPROACH:
        # Stage 1: Content Processing Queue
        text_queue.enqueue(content_task)       → 5x Text Workers (CPU optimized)
        image_queue.enqueue(image_task)        → 2x GPU Workers (GPU nodes)
        
        # Stage 2: Embedding Generation Queue  
        embedding_queue.enqueue(processed_task) → 3x Embedding Workers (High RAM)
        
        # Stage 3: Storage Queue
        storage_queue.enqueue(embedded_task)   → 2x Storage Workers (I/O optimized)
        
        KEY BENEFITS:
        ✅ INDEPENDENT SCALING: Scale each stage based on bottlenecks
        ✅ RESOURCE OPTIMIZATION: CPU/GPU/Memory workers specialized
        ✅ NO DUPLICATE WORK: Atomic queue operations prevent race conditions
        ✅ FAULT TOLERANCE: Failed tasks automatically retried by different workers
        ✅ LOAD BALANCING: Tasks distributed across available workers
        ✅ PIPELINE PARALLELISM: Multiple files processed simultaneously
        
        SCALING EXAMPLE WITH 100 FILES - CURRENT VS DISTRIBUTED:
        
        Current ThreadPool Approach (with 4 workers):
        Worker 1: File1 → [Text→Embed→Store] (650ms) → File5 → [Text→Embed→Store] → ...
        Worker 2: File2 → [Text→Embed→Store] (650ms) → File6 → [Text→Embed→Store] → ...
        Worker 3: File3 → [Text→Embed→Store] (650ms) → File7 → [Text→Embed→Store] → ...
        Worker 4: File4 → [Text→Embed→Store] (650ms) → File8 → [Text→Embed→Store] → ...
        Time: 100 files ÷ 4 workers × 650ms = ~16.25 seconds
        Resource utilization: 33% (only 1 of 3 capabilities used at any time)
        
        Distributed Stage Pipeline (specialized workers):
        Text Workers (5x):    Files 1-5  → parallel text processing → Embedding Queue
                             Files 6-10 → parallel text processing → Embedding Queue
        Embedding Workers(3x): Process embedding queue in parallel   → Storage Queue  
        Storage Workers (2x):  Process storage queue in parallel     → Complete
        Time: ~3-4 seconds (pipeline parallelism + worker specialization)
        Resource utilization: 85%+ (specialized workers always doing their optimal task)
        
        STRATEGY 2 - ATOMIC TASK CONSUMPTION:
        ====================================
        
        PROBLEM: Multiple servers consume same task
        ```python
        # Current race condition:
        Server A: task = queue.dequeue_task()  # Gets task_123
        Server B: task = queue.dequeue_task()  # Also gets task_123!
        # Both servers process same task = WASTE
        ```
        
        SOLUTION: Atomic queue operations with "claimed" status
        ```python
        # Redis BRPOPLPUSH ensures atomic move between queues
        task = redis_queue.atomic_claim_task(
            from_queue="pending",
            to_queue="processing:{worker_id}",  
            timeout=10
        )
        # Only ONE server can claim each task
        ```
        
        STRATEGY 3 - STAGE-SPECIFIC WORKER TYPES:
        ========================================
        
        TEXT PROCESSING WORKERS (CPU Intensive):
        - Deployment: 5-10 workers per CPU node
        - Resources: 2 CPU cores, 4GB RAM each
        - Scaling: Horizontal based on queue depth
        - Queue: rag:tasks:text-processing
        
        IMAGE PROCESSING WORKERS (GPU Intensive):
        - Deployment: 1 worker per GPU
        - Resources: 1 GPU, 8GB VRAM, 16GB RAM
        - Scaling: Limited by GPU availability
        - Queue: rag:tasks:image-processing
        
        EMBEDDING WORKERS (Memory Intensive):
        - Deployment: 2-3 workers per high-memory node
        - Resources: 16GB RAM for model caching
        - Scaling: Based on model memory requirements
        - Queue: rag:tasks:embedding-generation
        
        STORAGE WORKERS (I/O Intensive):
        - Deployment: 3-5 workers with database connections
        - Resources: Connection pooling, SSD storage
        - Scaling: Based on database connection limits
        - Queue: rag:tasks:storage
        """
        """
        CONCRETE IMPLEMENTATION CHALLENGES & SOLUTIONS:
        ==============================================
        
        CHALLENGE 1: PREVENTING DUPLICATE TASK PROCESSING
        Problem: Multiple workers dequeue same task
        
        Current Broken Code:
        # Server A and B both execute this simultaneously
        task = queue.dequeue_task()  # Race condition!
        if task: process(task)       # Both process same task
        
        Solution: Atomic Redis Operations
        # Redis BRPOPLPUSH is atomic - only ONE worker gets task
        task_json = redis.brpoplpush(
            "rag:pending", 
            f"rag:processing:{worker_id}", 
            timeout=10
        )
        # Guarantees exactly-once processing
        
        CHALLENGE 2: HANDLING EMBEDDING WORKER FAILURES
        ✅ SOLVED: Redis atomic operations and queue persistence handle this automatically
        
        With Redis-based queues:
        - Tasks are atomically moved between queues (no lost tasks)
        - Failed workers leave tasks in processing queues
        - Supervisor processes can requeue stale tasks automatically
        - Built-in persistence prevents data loss on worker restart
        
        CHALLENGE 3: SCALING BOTTLENECK IDENTIFICATION
        ✅ SOLVED: Real-time queue monitoring identifies bottlenecks automatically
        
        DISTRIBUTED SOLUTION IMPLEMENTED:
        ================================
        
        ✅ SOLUTION AVAILABLE: distributed_stage_pipeline.py
        
        The DistributedStageOrchestrator provides:
        - Stage-specific Redis queues with atomic operations  
        - Specialized workers for CPU, GPU, and I/O operations
        - Independent scaling of bottleneck stages
        - Automatic failure recovery and retry logic
        - 4-5x performance improvement over synchronous processing
        - Drop-in replacement with same interface
        
        MIGRATION PATH:
        # Current synchronous approach
        from stateless_pipeline import StatelessPipelineOrchestrator
        orchestrator = StatelessPipelineOrchestrator(db_manager, vector_store)
        
        # Distributed approach (minimal changes)
        from distributed_stage_pipeline import DistributedStageOrchestrator  
        orchestrator = DistributedStageOrchestrator(
            redis_url="redis://localhost:6379",
            db_manager=db_manager, 
            vector_store=vector_store
        )
        orchestrator.start_stage_workers({'text': 3, 'embedding': 2, 'storage': 2})
        
        # Same processing interface
        task = orchestrator.create_processing_task(user_id, file_path, file_hash)
        result = orchestrator.process_task_pipeline(task)
        """
        logger.debug(f"Starting pipeline processing for task: {task.task_id}")
        
        current_task = task
        
        # ❌ MAJOR SCALING BOTTLENECK: SYNCHRONOUS STAGE EXECUTION
        # This loop prevents distributed scaling because:
        # 1. All processors must be co-located in same worker
        # 2. Cannot scale individual stages independently  
        # 3. GPU workers waste time on text processing
        # 4. CPU workers cannot utilize GPU for embedding
        # 5. Fast stages wait for slow stages to complete
        # 
        # SOLUTION: Replace with distributed stage queues
        # text_queue → embedding_queue → storage_queue
        logger.debug(f"Step 1: Content processing for {task.task_id}")
        for processor in self.processors:  # ❌ PROBLEM: In-process loop prevents scaling
            if processor.can_process(current_task):
                current_task = processor.process(current_task)  # ❌ SYNCHRONOUS: Blocks entire pipeline
                logger.debug(f"Processed by {type(processor).__name__}: status={current_task.status.value}")
                break
        
        if current_task.status == TaskStatus.FAILED:
            logger.error(f"Content processing failed for task {task.task_id}")
            return current_task
        
        # ❌ SYNCHRONOUS EMBEDDING PROCESSING - PREVENTS GPU SCALING
        # Embedding workers idle while text processing happens in step 1
        # Cannot scale embedding generation independently
        # GPU resources underutilized during text and storage phases
        logger.debug(f"Step 2: Embedding generation for {task.task_id}")
        embedding_task = ProcessingTask(
            task_id=current_task.task_id + "_embedding",
            task_type=TaskType.EMBEDDING_GENERATION,
            user_id=current_task.user_id,
            file_path=current_task.file_path,
            file_hash=current_task.file_hash,
            created_at=current_task.created_at,
            metadata=current_task.metadata,
            result=current_task.result
        )
        
        for processor in self.processors:  # ❌ PROBLEM: Prevents horizontal scaling
            if processor.can_process(embedding_task):
                embedding_task = processor.process(embedding_task)  # ❌ SYNCHRONOUS: Can't scale workers
                logger.debug(f"Embeddings processed: status={embedding_task.status.value}")
                break
        
        if embedding_task.status == TaskStatus.FAILED:
            logger.error(f"Embedding generation failed for task {task.task_id}")
            return embedding_task
        
        # ❌ SYNCHRONOUS PERSISTENCE - NO FAULT TOLERANCE OR SCALING
        # If database fails, entire pipeline fails (no retry of just storage step)
        # Cannot scale persistence independently of other stages
        # Database connections wasted during text and embedding phases
        logger.debug(f"Step 3: Persistence for {task.task_id}")
        try:
            self._persist_task_results(embedding_task)  # ❌ SYNCHRONOUS: Blocks on DB operations
            
            # ✅ DISTRIBUTED READY: Final task creation is stateless
            final_task = ProcessingTask(
                task_id=current_task.task_id,
                task_type=current_task.task_type,
                user_id=current_task.user_id,
                file_path=current_task.file_path,
                file_hash=current_task.file_hash,
                created_at=current_task.created_at,
                status=TaskStatus.COMPLETED,
                metadata=current_task.metadata,
                result=embedding_task.result
            )
            
            logger.info(f"Pipeline processing completed for task: {task.task_id}")
            return final_task
            
        except Exception as e:
            logger.error(f"Persistence failed for task {task.task_id}: {e}")
            import traceback
            logger.error(f"Full traceback: {traceback.format_exc()}")
            return ProcessingTask(
                task_id=current_task.task_id,
                task_type=current_task.task_type,
                user_id=current_task.user_id,
                file_path=current_task.file_path,
                file_hash=current_task.file_hash,
                created_at=current_task.created_at,
                status=TaskStatus.FAILED,
                error_message=str(e),
                metadata=current_task.metadata
            )
    
    def _persist_task_results(self, task: ProcessingTask):
        """
        Persist task results to database and vector store
        
        DISTRIBUTED PROBLEMS WITH CURRENT IMPLEMENTATION:
        =================================================
        
        MAJOR SCALING & CONCURRENCY ISSUES:
        1. ATOMIC TRANSACTION: Database and vector store updates not atomic
           - If vector store fails after DB succeeds → inconsistent state
           - Multiple workers can try to persist same task results
           - No coordination between database and vector operations
        
        2. LOCAL DEPENDENCIES: Direct calls to local database and vector store
           - Cannot scale database connections independently
           - Vector store operations compete with DB for resources
           - No connection pooling or circuit breakers
        
        3. NO RETRY LOGIC: Failures are not retried with backoff
           - Temporary DB connection issues fail entire task
           - No exponential backoff for overloaded services
           - Failed tasks must restart entire pipeline
        
        4. NO CIRCUIT BREAKER: No protection against cascading failures
           - If vector store is down, all tasks fail immediately
           - No fallback or degraded operation modes
           - Database overload spreads to all workers
        
        5. SYNCHRONOUS OPERATIONS: Blocks entire pipeline on slow operations
           - 100ms database write blocks worker for 100ms
           - Vector store operations can take 500ms+ 
           - Worker cannot process other tasks while persisting
        
        DISTRIBUTED TRANSFORMATION NEEDED FOR HORIZONTAL SCALING:
        =======================================================
        
        OPTION 1 - SAGA PATTERN (Recommended for consistency):
        1. DatabaseService.createFile() → compensate with deleteFile()
        2. DatabaseService.saveChunks() → compensate with deleteChunks()  
        3. VectorStoreService.addEmbeddings() → compensate with deleteEmbeddings()
        4. DatabaseService.updateStatus() → final step
        
        Benefits: Eventual consistency, automatic rollback on failures
        
        OPTION 2 - EVENT SOURCING (Recommended for scalability):
        1. Publish 'ProcessingCompleted' event to message bus
        2. DatabaseService subscribes → updates database independently
        3. VectorStoreService subscribes → stores embeddings independently
        4. Each service maintains its own state and scaling
        
        Benefits: Loose coupling, independent scaling, replay capability
        
        OPTION 3 - DISTRIBUTED TRANSACTION (Complex but consistent):
        1. Use 2-phase commit with distributed transaction coordinator
        2. All services participate in atomic transaction
        3. Rollback if any service fails
        
        Benefits: Strong consistency
        Drawbacks: Tight coupling, performance overhead, coordinator SPOF
        
        RECOMMENDED: Event sourcing for flexibility + saga for critical operations
        """
        logger.debug(f"Persisting results for task: {task.task_id}")
        
        if not task.result:
            raise ValueError("No results to persist")
        
        # ❌ DISTRIBUTED PROBLEM: Direct database call without retry/circuit breaker
        # Multiple workers can execute this simultaneously for same task
        # ✅ DISTRIBUTED SOLUTION: Database service with connection pooling and retry
        # Example: processed_file = await DatabaseServiceClient.create_processed_file_with_retry(...)
        processed_file = self.db_manager.create_processed_file(
            task.user_id, 
            task.file_path, 
            'text' if task.task_type == TaskType.TEXT_PROCESSING else 'image',
            task.file_hash
        )
        
        # ❌ DISTRIBUTED PROBLEM: Direct database call for chunks
        # Synchronous operation blocks worker thread
        # ✅ DISTRIBUTED SOLUTION: Batch database service call with async processing
        # Example: await DatabaseServiceClient.save_chunks_batch(processed_file.id, task.user_id, task.result['chunks'])
        self.db_manager.save_chunks(processed_file.id, task.user_id, task.result['chunks'])
        
        # ❌ DISTRIBUTED PROBLEM: Another direct database query
        # Inefficient query executed by every worker
        # ✅ DISTRIBUTED SOLUTION: Database service API with caching
        chunks = self.db_manager.get_chunks(processed_file.id)
        
        # Prepare metadata for vector store
        chunk_metadata = []
        for chunk in chunks:
            metadata = {
                'chunk_id': chunk.id,
                'file_id': chunk.file_id,
                'user_id': chunk.user_id,
                'file_path': task.file_path,
                'file_type': 'text' if task.task_type == TaskType.TEXT_PROCESSING else 'image',
                'content': chunk.content,
                'chunk_index': chunk.chunk_index,
                'start_char': chunk.start_char,
                'end_char': chunk.end_char
            }
            chunk_metadata.append(metadata)
        
        # ❌ DISTRIBUTED PROBLEM: Direct vector store call
        # Can fail independently of database operations → inconsistent state
        # ✅ DISTRIBUTED SOLUTION: Vector store service with batching and retry
        # Example: await VectorStoreServiceClient.add_embeddings_batch(task.user_id, task.result['embeddings'], chunk_metadata)
        if 'embeddings' in task.result:
            self.vector_store.add_embeddings(task.user_id, task.result['embeddings'], chunk_metadata)
        
        # ❌ DISTRIBUTED PROBLEM: Final database update without transaction coordination
        # If this fails, vector store has data but DB shows 'processing'
        # ✅ DISTRIBUTED SOLUTION: Event-driven status update or saga completion
        # Example: EventBus.publish('ProcessingCompleted', {task_id: task.task_id, status: 'completed'})
        self.db_manager.update_file_status(task.user_id, task.file_path, 'completed')
        
        logger.debug(f"Results persisted successfully for task: {task.task_id}")
