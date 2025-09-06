# RAG System: Distributed Architecture Analysis & Design

## Current State: Pseudo-Distributed Architecture

### What We Have Now
The current system implements a **stateless design pattern** but is still **monolithic in deployment**. Here's the current architecture:

```python
# Current: Single Process, Multiple Components
┌─────────────────────────────────────────────────────────────┐
│                    Single Python Process                    │
├─────────────────────────────────────────────────────────────┤
│  FileWatcher → TaskQueue → [Workers] → Database/VectorStore │
│                     ↓                                       │
│  [TextProcessor, ImageProcessor, EmbeddingService]          │
└─────────────────────────────────────────────────────────────┘
```

### Current Limitations

1. **Single Point of Failure**: One process crash = entire system down
2. **Resource Contention**: All components compete for CPU/memory/GPU
3. **Scaling Issues**: Can't scale individual components independently
4. **Shared State**: SQLite database and file system are local dependencies
5. **Network Locality**: All components must run on same machine

## True Distributed Architecture Design

### Distributed System Requirements

1. **Service Independence**: Each component runs as separate service
2. **Message-Based Communication**: Services communicate via message queues
3. **Shared Nothing Architecture**: No shared file systems or databases
4. **Horizontal Scalability**: Each service can scale independently
5. **Fault Tolerance**: Failure of one service doesn't affect others
6. **Configuration Management**: Distributed configuration and service discovery

## Proposed Distributed Architecture

```mermaid
graph TB
    subgraph "File Detection Cluster"
        FW1[File Watcher 1]
        FW2[File Watcher 2]
        FW3[File Watcher 3]
    end
    
    subgraph "Message Queue Cluster"
        MQ[Redis/RabbitMQ Cluster]
    end
    
    subgraph "Processing Services"
        TP1[Text Processor 1]
        TP2[Text Processor 2]
        IP1[Image Processor 1]
        IP2[Image Processor 2]
        ES1[Embedding Service 1]
        ES2[Embedding Service 2]
    end
    
    subgraph "Storage Services"
        PG[(PostgreSQL Cluster)]
        VS[(Vector Store Cluster)]
        FS[(Distributed File System)]
    end
    
    subgraph "API Gateway"
        GW[Load Balancer/Gateway]
        API1[API Service 1]
        API2[API Service 2]
    end
    
    FW1 --> MQ
    FW2 --> MQ
    FW3 --> MQ
    
    MQ --> TP1
    MQ --> TP2
    MQ --> IP1
    MQ --> IP2
    MQ --> ES1
    MQ --> ES2
    
    TP1 --> PG
    TP2 --> PG
    IP1 --> PG
    IP2 --> PG
    ES1 --> VS
    ES2 --> VS
    
    GW --> API1
    GW --> API2
    API1 --> PG
    API2 --> VS
```

## Required Changes for True Distribution

### 1. Replace In-Memory Components with Distributed Services

#### Current Issue: In-Memory Task Queue
```python
# stateless_pipeline.py - Current Implementation
class DistributedTaskQueue:
    def __init__(self):
        self.pending_tasks: List[ProcessingTask] = []  # ❌ In-memory only
        self.completed_tasks: List[ProcessingTask] = []
        self.failed_tasks: List[ProcessingTask] = []
```

#### Solution: Redis-Based Distributed Queue
```python
# distributed_components.py - New Implementation
import redis
import json
from typing import Optional

class RedisTaskQueue:
    def __init__(self, redis_url: str = "redis://localhost:6379"):
        self.redis_client = redis.from_url(redis_url)
        self.pending_queue = "rag:tasks:pending"
        self.processing_queue = "rag:tasks:processing"
        self.completed_queue = "rag:tasks:completed"
        self.failed_queue = "rag:tasks:failed"
    
    def enqueue_task(self, task: ProcessingTask):
        """Add task to distributed queue"""
        task_data = json.dumps(task.to_dict())
        self.redis_client.lpush(self.pending_queue, task_data)
        logger.debug(f"Task {task.task_id} enqueued to Redis")
    
    def dequeue_task(self, timeout: int = 10) -> Optional[ProcessingTask]:
        """Get next task from distributed queue with blocking"""
        result = self.redis_client.brpoplpush(
            self.pending_queue, 
            self.processing_queue, 
            timeout=timeout
        )
        if result:
            task_data = json.loads(result.decode('utf-8'))
            task = ProcessingTask.from_dict(task_data)
            logger.debug(f"Task {task.task_id} dequeued from Redis")
            return task
        return None
    
    def complete_task(self, task: ProcessingTask):
        """Mark task as completed and remove from processing"""
        task_data = json.dumps(task.to_dict())
        
        # Remove from processing queue
        self.redis_client.lrem(self.processing_queue, 1, json.dumps(task.to_dict()))
        
        # Add to appropriate completion queue
        if task.status == TaskStatus.COMPLETED:
            self.redis_client.lpush(self.completed_queue, task_data)
        else:
            self.redis_client.lpush(self.failed_queue, task_data)
```

### 2. Database Distribution

#### Current Issue: SQLite Local Database
```python
# models.py - Current Implementation
class DatabaseManager:
    def __init__(self, db_path: str):
        self.db_path = db_path  # ❌ Local file system dependency
        self.engine = create_engine(f"sqlite:///{db_path}")
```

#### Solution: PostgreSQL with Connection Pooling
```python
# distributed_database.py - New Implementation
from sqlalchemy import create_engine
from sqlalchemy.pool import QueuePool
import os

class DistributedDatabaseManager:
    def __init__(self):
        # Support multiple database URLs for read replicas
        self.write_db_url = os.getenv("WRITE_DB_URL", "postgresql://user:pass@primary-db:5432/rag")
        self.read_db_urls = os.getenv("READ_DB_URLS", "").split(",")
        
        # Create engines with connection pooling
        self.write_engine = create_engine(
            self.write_db_url,
            poolclass=QueuePool,
            pool_size=20,
            max_overflow=30,
            pool_timeout=30
        )
        
        self.read_engines = [
            create_engine(url, poolclass=QueuePool, pool_size=10)
            for url in self.read_db_urls if url.strip()
        ]
    
    def get_write_session(self):
        """Get session for write operations"""
        return sessionmaker(bind=self.write_engine)()
    
    def get_read_session(self):
        """Get session for read operations (load balanced)"""
        if self.read_engines:
            import random
            engine = random.choice(self.read_engines)
            return sessionmaker(bind=engine)()
        return self.get_write_session()
```

### 3. File System Distribution

#### Current Issue: Local File System
```python
# Current file watching
def _get_user_directories(self) -> List[str]:
    base_path = Path(self.config.base_dir)  # ❌ Local path dependency
    # ... local directory iteration
```

#### Solution: Distributed File System
```python
# distributed_storage.py - New Implementation
import boto3
from minio import Minio
from pathlib import Path

class DistributedFileSystem:
    def __init__(self, storage_type: str = "s3"):
        self.storage_type = storage_type
        
        if storage_type == "s3":
            self.client = boto3.client('s3')
            self.bucket = os.getenv("S3_BUCKET", "rag-files")
        elif storage_type == "minio":
            self.client = Minio(
                os.getenv("MINIO_ENDPOINT", "localhost:9000"),
                access_key=os.getenv("MINIO_ACCESS_KEY"),
                secret_key=os.getenv("MINIO_SECRET_KEY"),
                secure=False
            )
            self.bucket = os.getenv("MINIO_BUCKET", "rag-files")
    
    def upload_file(self, local_path: str, object_key: str):
        """Upload file to distributed storage"""
        if self.storage_type == "s3":
            self.client.upload_file(local_path, self.bucket, object_key)
        elif self.storage_type == "minio":
            self.client.fput_object(self.bucket, object_key, local_path)
    
    def download_file(self, object_key: str, local_path: str):
        """Download file from distributed storage"""
        if self.storage_type == "s3":
            self.client.download_file(self.bucket, object_key, local_path)
        elif self.storage_type == "minio":
            self.client.fget_object(self.bucket, object_key, local_path)
    
    def get_file_url(self, object_key: str, expires: int = 3600) -> str:
        """Get presigned URL for file access"""
        if self.storage_type == "s3":
            return self.client.generate_presigned_url(
                'get_object',
                Params={'Bucket': self.bucket, 'Key': object_key},
                ExpiresIn=expires
            )
        elif self.storage_type == "minio":
            return self.client.presigned_get_object(self.bucket, object_key, expires=expires)
```

### 4. Service Decomposition

#### File Watcher Service
```python
# services/file_watcher_service.py
import asyncio
import aiofiles
from watchdog.observers import Observer
from watchdog.events import FileSystemEventHandler

class DistributedFileWatcherService:
    def __init__(self, redis_queue: RedisTaskQueue, file_system: DistributedFileSystem):
        self.redis_queue = redis_queue
        self.file_system = file_system
        self.service_id = f"file-watcher-{os.getpid()}"
        
    async def start_watching(self, user_directories: List[str]):
        """Start distributed file watching"""
        for directory in user_directories:
            observer = Observer()
            handler = DistributedFileHandler(self.redis_queue, self.file_system)
            observer.schedule(handler, directory, recursive=True)
            observer.start()
            logger.info(f"Service {self.service_id} watching {directory}")

class DistributedFileHandler(FileSystemEventHandler):
    def __init__(self, redis_queue: RedisTaskQueue, file_system: DistributedFileSystem):
        self.redis_queue = redis_queue
        self.file_system = file_system
    
    def on_created(self, event):
        if not event.is_directory and self._is_valid_file(event.src_path):
            # Upload to distributed storage
            object_key = self._generate_object_key(event.src_path)
            self.file_system.upload_file(event.src_path, object_key)
            
            # Create distributed task
            task = ProcessingTask(
                task_id=self._generate_task_id(),
                task_type=self._determine_task_type(event.src_path),
                user_id=self._extract_user_id(event.src_path),
                file_path=object_key,  # Now points to distributed storage
                file_hash=get_file_hash(event.src_path),
                created_at=time.time()
            )
            
            # Enqueue to distributed queue
            self.redis_queue.enqueue_task(task)
```

#### Text Processing Service
```python
# services/text_processing_service.py
import asyncio
from distributed_components import RedisTaskQueue, DistributedFileSystem

class TextProcessingService:
    def __init__(self):
        self.redis_queue = RedisTaskQueue()
        self.file_system = DistributedFileSystem()
        self.text_processor = TextProcessor()
        self.service_id = f"text-processor-{os.getpid()}"
    
    async def start_processing(self):
        """Start processing text tasks from distributed queue"""
        logger.info(f"Text processing service {self.service_id} started")
        
        while True:
            try:
                # Get task from distributed queue
                task = self.redis_queue.dequeue_task(timeout=10)
                if not task or task.task_type != TaskType.TEXT_PROCESSING:
                    continue
                
                logger.info(f"Processing text task {task.task_id}")
                
                # Download file from distributed storage
                local_path = f"/tmp/{task.task_id}"
                self.file_system.download_file(task.file_path, local_path)
                
                # Process the file
                result = self.text_processor.process_file(local_path)
                
                # Create new task for embedding generation
                embedding_task = ProcessingTask(
                    task_id=f"{task.task_id}_embedding",
                    task_type=TaskType.EMBEDDING_GENERATION,
                    user_id=task.user_id,
                    file_path=task.file_path,
                    file_hash=task.file_hash,
                    created_at=task.created_at,
                    result=result
                )
                
                # Enqueue for embedding processing
                self.redis_queue.enqueue_task(embedding_task)
                
                # Mark original task as completed
                task.status = TaskStatus.COMPLETED
                task.result = result
                self.redis_queue.complete_task(task)
                
                # Clean up local file
                os.remove(local_path)
                
            except Exception as e:
                logger.error(f"Text processing error: {e}")
                if 'task' in locals():
                    task.status = TaskStatus.FAILED
                    task.error_message = str(e)
                    self.redis_queue.complete_task(task)

if __name__ == "__main__":
    service = TextProcessingService()
    asyncio.run(service.start_processing())
```

#### Embedding Service
```python
# services/embedding_service.py
class EmbeddingProcessingService:
    def __init__(self):
        self.redis_queue = RedisTaskQueue()
        self.embedding_service = EmbeddingService()
        self.vector_store = DistributedVectorStore()  # Weaviate/Pinecone/Qdrant
        self.db_manager = DistributedDatabaseManager()
        self.service_id = f"embedding-processor-{os.getpid()}"
    
    async def start_processing(self):
        """Start processing embedding tasks"""
        logger.info(f"Embedding service {self.service_id} started")
        
        while True:
            try:
                task = self.redis_queue.dequeue_task(timeout=10)
                if not task or task.task_type != TaskType.EMBEDDING_GENERATION:
                    continue
                
                logger.info(f"Generating embeddings for task {task.task_id}")
                
                # Extract chunks from task result
                chunks = task.result['chunks']
                chunk_texts = [chunk['content'] for chunk in chunks]
                
                # Generate embeddings
                embeddings = self.embedding_service.embed_texts(chunk_texts)
                
                # Store in distributed vector store
                await self.vector_store.add_embeddings(
                    user_id=task.user_id,
                    embeddings=embeddings,
                    metadata=chunks
                )
                
                # Update database
                await self.db_manager.update_file_status(
                    task.user_id, 
                    task.file_path, 
                    'completed'
                )
                
                # Mark task as completed
                task.status = TaskStatus.COMPLETED
                task.result['embeddings'] = embeddings
                self.redis_queue.complete_task(task)
                
            except Exception as e:
                logger.error(f"Embedding processing error: {e}")
                if 'task' in locals():
                    task.status = TaskStatus.FAILED
                    task.error_message = str(e)
                    self.redis_queue.complete_task(task)
```

## Deployment Architecture

### Docker Compose Example
```yaml
# docker-compose.distributed.yml
version: '3.8'

services:
  # Message Queue
  redis-cluster:
    image: redis:7-alpine
    ports:
      - "6379:6379"
    volumes:
      - redis_data:/data
    deploy:
      replicas: 3

  # Database
  postgres-primary:
    image: postgres:15
    environment:
      POSTGRES_DB: rag_system
      POSTGRES_USER: rag_user
      POSTGRES_PASSWORD: rag_password
    volumes:
      - postgres_primary:/var/lib/postgresql/data
    ports:
      - "5432:5432"

  postgres-replica:
    image: postgres:15
    environment:
      POSTGRES_DB: rag_system
      POSTGRES_USER: rag_user
      POSTGRES_PASSWORD: rag_password
    volumes:
      - postgres_replica:/var/lib/postgresql/data
    deploy:
      replicas: 2

  # File Storage
  minio:
    image: minio/minio
    ports:
      - "9000:9000"
      - "9001:9001"
    environment:
      MINIO_ACCESS_KEY: minioadmin
      MINIO_SECRET_KEY: minioadmin
    command: server /data --console-address ":9001"
    volumes:
      - minio_data:/data

  # Vector Store
  weaviate:
    image: semitechnologies/weaviate:latest
    ports:
      - "8080:8080"
    environment:
      QUERY_DEFAULTS_LIMIT: 25
      AUTHENTICATION_ANONYMOUS_ACCESS_ENABLED: 'true'
      PERSISTENCE_DATA_PATH: '/var/lib/weaviate'
    volumes:
      - weaviate_data:/var/lib/weaviate

  # Processing Services
  file-watcher:
    build: ./services/file-watcher
    environment:
      REDIS_URL: redis://redis-cluster:6379
      MINIO_ENDPOINT: minio:9000
    volumes:
      - ./data:/app/watch_data
    deploy:
      replicas: 3

  text-processor:
    build: ./services/text-processor
    environment:
      REDIS_URL: redis://redis-cluster:6379
      MINIO_ENDPOINT: minio:9000
    deploy:
      replicas: 5

  image-processor:
    build: ./services/image-processor
    environment:
      REDIS_URL: redis://redis-cluster:6379
      MINIO_ENDPOINT: minio:9000
      OLLAMA_URL: http://ollama:11434
    deploy:
      replicas: 3

  embedding-processor:
    build: ./services/embedding-processor
    environment:
      REDIS_URL: redis://redis-cluster:6379
      DATABASE_URL: postgresql://rag_user:rag_password@postgres-primary:5432/rag_system
      WEAVIATE_URL: http://weaviate:8080
    deploy:
      replicas: 4

  # API Gateway
  api-gateway:
    build: ./services/api-gateway
    ports:
      - "8000:8000"
    environment:
      DATABASE_URL: postgresql://rag_user:rag_password@postgres-replica:5432/rag_system
      WEAVIATE_URL: http://weaviate:8080
    deploy:
      replicas: 3

volumes:
  redis_data:
  postgres_primary:
  postgres_replica:
  minio_data:
  weaviate_data:
```

### Kubernetes Example
```yaml
# k8s/text-processor-deployment.yml
apiVersion: apps/v1
kind: Deployment
metadata:
  name: text-processor
spec:
  replicas: 10
  selector:
    matchLabels:
      app: text-processor
  template:
    metadata:
      labels:
        app: text-processor
    spec:
      containers:
      - name: text-processor
        image: rag-system/text-processor:latest
        env:
        - name: REDIS_URL
          value: "redis://redis-cluster:6379"
        - name: MINIO_ENDPOINT
          value: "minio:9000"
        resources:
          requests:
            memory: "512Mi"
            cpu: "250m"
          limits:
            memory: "1Gi"
            cpu: "500m"
---
apiVersion: v1
kind: Service
metadata:
  name: text-processor-service
spec:
  selector:
    app: text-processor
  ports:
  - port: 8080
    targetPort: 8080
```

## Real-World Deployment Example

### Server Distribution
```
┌─────────────────────┐  ┌─────────────────────┐  ┌─────────────────────┐
│   File Watchers     │  │  Processing Cluster │  │   Storage Cluster   │
│                     │  │                     │  │                     │
│ Server 1: FW1, FW2  │  │ Server 4: TP1, TP2  │  │ Server 7: PostgreSQL│
│ Server 2: FW3, FW4  │  │ Server 5: IP1, ES1  │  │ Server 8: Redis     │
│ Server 3: FW5, FW6  │  │ Server 6: IP2, ES2  │  │ Server 9: Weaviate  │
└─────────────────────┘  └─────────────────────┘  └─────────────────────┘
```

### Load Balancing Strategy
```python
# load_balancer.py
class ServiceLoadBalancer:
    def __init__(self):
        self.services = {
            'text-processor': ['server4:8001', 'server4:8002', 'server5:8001'],
            'image-processor': ['server5:8003', 'server6:8001'],
            'embedding-service': ['server5:8002', 'server6:8002']
        }
    
    def get_service_endpoint(self, service_type: str) -> str:
        """Round-robin load balancing"""
        endpoints = self.services.get(service_type, [])
        if not endpoints:
            raise ServiceUnavailableError(f"No endpoints for {service_type}")
        
        # Simple round-robin (in production, use proper load balancer)
        endpoint = endpoints[hash(time.time()) % len(endpoints)]
        return endpoint
```

## Performance Benefits

### Horizontal Scaling
- **File Watchers**: Scale based on file system load
- **Text Processors**: Scale based on text processing queue depth
- **Image Processors**: Scale based on GPU availability
- **Embedding Services**: Scale based on vector generation load

### Resource Optimization
- **CPU-bound services** (text processing) on CPU-optimized instances
- **GPU-bound services** (image processing) on GPU instances
- **Memory-bound services** (embedding) on memory-optimized instances
- **I/O-bound services** (file watching) on network-optimized instances

### Fault Tolerance
- Service failure doesn't affect other services
- Automatic task redistribution via message queue
- Database replication for data consistency
- Circuit breakers for cascading failure prevention

This distributed architecture transforms the current pseudo-distributed system into a truly scalable, fault-tolerant, cloud-native application that can handle enterprise-scale workloads across multiple servers and data centers.
