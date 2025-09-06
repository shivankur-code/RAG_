# RAG System: Software Architect's Distributed Implementation Guide

## Executive Summary

The current RAG system implements a **pseudo-distributed architecture** - it has stateless design patterns but remains **monolithic in deployment**. This guide provides a concrete roadmap to transform it into a **truly distributed system** with independent services running on separate servers.

## Current State Analysis

### What We Have (Pseudo-Distributed)
```
┌─────────────────────────────────────────────────────────────┐
│                    Single Python Process                    │
│  ┌─────────────┐  ┌─────────────┐  ┌─────────────┐        │
│  │FileWatcher  │  │  Pipeline   │  │  Processors │        │
│  │             │  │             │  │             │        │
│  └─────────────┘  └─────────────┘  └─────────────┘        │
│          │               │               │                │
│          └───────────────┼───────────────┘                │
│                          │                                │
│  ┌─────────────┐  ┌─────────────┐  ┌─────────────┐        │
│  │ SQLite DB   │  │ Local Files │  │ Memory Queue│        │
│  └─────────────┘  └─────────────┘  └─────────────┘        │
└─────────────────────────────────────────────────────────────┘
```

**Strengths:**
- ✅ Stateless processing design
- ✅ Immutable task objects
- ✅ Modular component structure
- ✅ Redis-based queue implementation (ready)
- ✅ Service registry pattern (ready)

**Limitations:**
- ❌ Single process deployment
- ❌ Shared SQLite database
- ❌ Local file system dependency
- ❌ No service isolation
- ❌ Cannot scale components independently

### What We Need (True Distributed)
```
┌──────────────┐   ┌──────────────┐   ┌──────────────┐
│   Server 1   │   │   Server 2   │   │   Server 3   │
│              │   │              │   │              │
│ FileWatcher  │   │TextProcessor │   │ImageProcessor│
│  Service     │   │   Service    │   │   Service    │
└──────┬───────┘   └──────┬───────┘   └──────┬───────┘
       │                  │                  │
       └──────────────────┼──────────────────┘
                          │
┌─────────────────────────┼─────────────────────────┐
│              Shared Infrastructure              │
│                         │                       │
│ ┌─────────────┐ ┌──────┴──────┐ ┌─────────────┐ │
│ │PostgreSQL   │ │Redis Cluster│ │    S3/      │ │
│ │  Cluster    │ │             │ │  MinIO      │ │
│ └─────────────┘ └─────────────┘ └─────────────┘ │
└─────────────────────────────────────────────────┘
```

## Step-by-Step Migration Plan

### Phase 1: Infrastructure Services

#### 1.1 Message Queue Service (Redis Cluster)
```bash
# docker-compose.infrastructure.yml
version: '3.8'
services:
  redis-master:
    image: redis:7-alpine
    ports:
      - "6379:6379"
    command: redis-server --appendonly yes
    volumes:
      - redis-master-data:/data
    networks:
      - rag-network

  redis-replica-1:
    image: redis:7-alpine
    ports:
      - "6380:6379"
    command: redis-server --replicaof redis-master 6379
    depends_on:
      - redis-master
    networks:
      - rag-network

  redis-sentinel:
    image: redis:7-alpine
    ports:
      - "26379:26379"
    command: >
      bash -c "echo 'sentinel monitor mymaster redis-master 6379 2' > /etc/redis/sentinel.conf &&
               echo 'sentinel down-after-milliseconds mymaster 5000' >> /etc/redis/sentinel.conf &&
               redis-sentinel /etc/redis/sentinel.conf"
    depends_on:
      - redis-master
    networks:
      - rag-network

networks:
  rag-network:
    driver: bridge

volumes:
  redis-master-data:
```

#### 1.2 Database Service (PostgreSQL Cluster)
```bash
# docker-compose.database.yml
version: '3.8'
services:
  postgres-primary:
    image: postgres:15
    environment:
      POSTGRES_DB: rag_system
      POSTGRES_USER: rag_user
      POSTGRES_PASSWORD: rag_password
      POSTGRES_REPLICATION_USER: replicator
      POSTGRES_REPLICATION_PASSWORD: repl_password
    ports:
      - "5432:5432"
    volumes:
      - postgres-primary-data:/var/lib/postgresql/data
      - ./postgres-config/primary:/etc/postgresql
    command: postgres -c config_file=/etc/postgresql/postgresql.conf
    networks:
      - rag-network

  postgres-replica:
    image: postgres:15
    environment:
      POSTGRES_USER: rag_user
      POSTGRES_PASSWORD: rag_password
      PGUSER: rag_user
    ports:
      - "5433:5432"
    volumes:
      - postgres-replica-data:/var/lib/postgresql/data
    depends_on:
      - postgres-primary
    networks:
      - rag-network

volumes:
  postgres-primary-data:
  postgres-replica-data:
```

#### 1.3 File Storage Service (MinIO)
```bash
# docker-compose.storage.yml
version: '3.8'
services:
  minio:
    image: minio/minio:latest
    ports:
      - "9000:9000"
      - "9001:9001"
    environment:
      MINIO_ROOT_USER: minioadmin
      MINIO_ROOT_PASSWORD: minioadmin123
    volumes:
      - minio-data:/data
    command: server /data --console-address ":9001"
    networks:
      - rag-network

volumes:
  minio-data:
```

### Phase 2: Service Decomposition

#### 2.1 File Watcher Service
```python
# services/file_watcher_service.py
"""
Standalone File Watcher Service
Runs on Server 1, monitors distributed file system
"""

import asyncio
import logging
import os
from pathlib import Path
from typing import List
from watchdog.observers import Observer

from distributed_components import RedisTaskQueue, ServiceRegistry
from stateless_pipeline import ProcessingTask, TaskType
from config import Config

logger = logging.getLogger(__name__)


class DistributedFileWatcherService:
    """File watcher service that monitors S3/MinIO for changes"""
    
    def __init__(self):
        self.config = Config()
        self.task_queue = RedisTaskQueue(os.getenv("REDIS_URL"))
        self.service_registry = ServiceRegistry(os.getenv("REDIS_URL"))
        self.service_id = f"file-watcher-{os.getpid()}"
        
        # Register this service
        self.service_registry.register_service(
            self.service_id,
            "file-watcher",
            {"version": "1.0", "capabilities": ["file-monitoring"]}
        )
        
        logger.info(f"File Watcher Service {self.service_id} initialized")
    
    async def start_monitoring(self):
        """Start monitoring distributed file system"""
        logger.info("Starting distributed file monitoring...")
        
        # For S3/MinIO, we'd use event notifications or polling
        # This is a simplified version that shows the pattern
        while True:
            try:
                # Check for new files in distributed storage
                new_files = await self._scan_for_new_files()
                
                for file_path in new_files:
                    await self._create_processing_task(file_path)
                
                # Send heartbeat
                await self._send_heartbeat()
                
                await asyncio.sleep(5)  # Poll interval
                
            except Exception as e:
                logger.error(f"Error in file monitoring: {e}")
                await asyncio.sleep(10)
    
    async def _scan_for_new_files(self) -> List[str]:
        """Scan distributed storage for new files"""
        # Implementation would use S3/MinIO SDK
        # This is a placeholder showing the pattern
        return []
    
    async def _create_processing_task(self, file_path: str):
        """Create processing task for new file"""
        file_ext = Path(file_path).suffix.lower()
        
        if file_ext in ['.txt', '.md', '.pdf']:
            task_type = TaskType.TEXT_PROCESSING
        elif file_ext in ['.jpg', '.png', '.jpeg']:
            task_type = TaskType.IMAGE_PROCESSING
        else:
            logger.debug(f"Skipping unsupported file type: {file_ext}")
            return
        
        task = ProcessingTask.create_task(
            task_type=task_type,
            file_path=file_path,
            user_id="system",
            metadata={"detected_by": self.service_id}
        )
        
        success = self.task_queue.enqueue_task(task, priority=1)
        if success:
            logger.info(f"Created task {task.task_id} for file {file_path}")
        else:
            logger.error(f"Failed to enqueue task for file {file_path}")
    
    async def _send_heartbeat(self):
        """Send service heartbeat"""
        self.service_registry.heartbeat(self.service_id)


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    
    service = DistributedFileWatcherService()
    asyncio.run(service.start_monitoring())
```

#### 2.2 Text Processing Service
```python
# services/text_processor_service.py
"""
Standalone Text Processing Service
Runs on Server 2, processes text files
"""

import asyncio
import logging
import os
import signal
from typing import Optional

from distributed_components import RedisTaskQueue, ServiceRegistry
from stateless_pipeline import ProcessingTask, TaskType, TaskStatus
from text_processor import TextProcessor
from config import Config

logger = logging.getLogger(__name__)


class DistributedTextProcessorService:
    """Text processing service that consumes tasks from Redis queue"""
    
    def __init__(self):
        self.config = Config()
        self.task_queue = RedisTaskQueue(os.getenv("REDIS_URL"))
        self.service_registry = ServiceRegistry(os.getenv("REDIS_URL"))
        self.text_processor = TextProcessor(self.config)
        self.service_id = f"text-processor-{os.getpid()}"
        self.running = True
        
        # Register this service
        self.service_registry.register_service(
            self.service_id,
            "text-processor",
            {"version": "1.0", "capabilities": ["text-processing", "pdf-processing"]}
        )
        
        # Setup graceful shutdown
        signal.signal(signal.SIGTERM, self._shutdown_handler)
        signal.signal(signal.SIGINT, self._shutdown_handler)
        
        logger.info(f"Text Processor Service {self.service_id} initialized")
    
    async def start_processing(self):
        """Start processing text tasks from queue"""
        logger.info("Starting text processing service...")
        
        while self.running:
            try:
                # Get next text processing task
                task = self.task_queue.dequeue_task(
                    task_types=[TaskType.TEXT_PROCESSING],
                    timeout=10
                )
                
                if task:
                    await self._process_task(task)
                
                # Send heartbeat every few iterations
                await self._send_heartbeat()
                
            except Exception as e:
                logger.error(f"Error in text processing loop: {e}")
                await asyncio.sleep(5)
        
        logger.info("Text processing service stopped")
    
    async def _process_task(self, task: ProcessingTask):
        """Process a single text task"""
        logger.info(f"Processing text task {task.task_id} for file {task.file_path}")
        
        try:
            # Download file from distributed storage
            local_file_path = await self._download_file(task.file_path)
            
            # Process the text
            if local_file_path.endswith('.pdf'):
                chunks = self.text_processor.process_pdf(local_file_path)
            else:
                chunks = self.text_processor.process_text_file(local_file_path)
            
            # Update task with results
            task.status = TaskStatus.COMPLETED
            task.result_data = {
                "chunks_count": len(chunks),
                "chunks": [chunk.to_dict() for chunk in chunks],
                "processed_by": self.service_id
            }
            
            # Complete task in queue
            self.task_queue.complete_task(task, task.result_data)
            
            # Create embedding tasks for each chunk
            for chunk in chunks:
                await self._create_embedding_task(chunk, task.user_id)
            
            # Clean up local file
            os.unlink(local_file_path)
            
            logger.info(f"Successfully processed task {task.task_id}")
            
        except Exception as e:
            logger.error(f"Failed to process task {task.task_id}: {e}")
            task.status = TaskStatus.FAILED
            task.error_message = str(e)
            self.task_queue.complete_task(task)
    
    async def _download_file(self, file_path: str) -> str:
        """Download file from distributed storage to local temp"""
        # Implementation would use S3/MinIO SDK
        # Return local path to downloaded file
        pass
    
    async def _create_embedding_task(self, chunk, user_id: str):
        """Create embedding task for processed chunk"""
        embedding_task = ProcessingTask.create_task(
            task_type=TaskType.EMBEDDING_GENERATION,
            file_path=chunk.file_path,
            user_id=user_id,
            metadata={
                "chunk_id": chunk.chunk_id,
                "chunk_text": chunk.content,
                "source_task": self.service_id
            }
        )
        
        self.task_queue.enqueue_task(embedding_task, priority=2)
    
    async def _send_heartbeat(self):
        """Send service heartbeat"""
        self.service_registry.heartbeat(self.service_id)
    
    def _shutdown_handler(self, signum, frame):
        """Handle graceful shutdown"""
        logger.info(f"Received signal {signum}, shutting down...")
        self.running = False


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    
    service = DistributedTextProcessorService()
    asyncio.run(service.start_processing())
```

#### 2.3 Image Processing Service
```python
# services/image_processor_service.py
"""
Standalone Image Processing Service
Runs on Server 3, processes images with GPU support
"""

import asyncio
import logging
import os
import signal
from typing import Optional

from distributed_components import RedisTaskQueue, ServiceRegistry
from stateless_pipeline import ProcessingTask, TaskType, TaskStatus
from image_processor import ImageProcessor
from config import Config

logger = logging.getLogger(__name__)


class DistributedImageProcessorService:
    """Image processing service with GPU acceleration"""
    
    def __init__(self):
        self.config = Config()
        self.task_queue = RedisTaskQueue(os.getenv("REDIS_URL"))
        self.service_registry = ServiceRegistry(os.getenv("REDIS_URL"))
        self.image_processor = ImageProcessor(self.config)
        self.service_id = f"image-processor-{os.getpid()}"
        self.running = True
        
        # Check GPU availability
        gpu_available = self._check_gpu_availability()
        
        # Register this service with capabilities
        self.service_registry.register_service(
            self.service_id,
            "image-processor",
            {
                "version": "1.0", 
                "capabilities": ["image-processing", "ocr", "object-detection"],
                "gpu_available": gpu_available,
                "max_concurrent_tasks": 2 if gpu_available else 1
            }
        )
        
        # Setup graceful shutdown
        signal.signal(signal.SIGTERM, self._shutdown_handler)
        signal.signal(signal.SIGINT, self._shutdown_handler)
        
        logger.info(f"Image Processor Service {self.service_id} initialized (GPU: {gpu_available})")
    
    async def start_processing(self):
        """Start processing image tasks from queue"""
        logger.info("Starting image processing service...")
        
        # Create semaphore for concurrent processing
        max_concurrent = 2 if self._check_gpu_availability() else 1
        semaphore = asyncio.Semaphore(max_concurrent)
        
        while self.running:
            try:
                # Get next image processing task
                task = self.task_queue.dequeue_task(
                    task_types=[TaskType.IMAGE_PROCESSING],
                    timeout=10
                )
                
                if task:
                    # Process task with concurrency control
                    asyncio.create_task(self._process_task_with_semaphore(task, semaphore))
                
                # Send heartbeat
                await self._send_heartbeat()
                
            except Exception as e:
                logger.error(f"Error in image processing loop: {e}")
                await asyncio.sleep(5)
        
        logger.info("Image processing service stopped")
    
    async def _process_task_with_semaphore(self, task: ProcessingTask, semaphore: asyncio.Semaphore):
        """Process task with concurrency control"""
        async with semaphore:
            await self._process_task(task)
    
    async def _process_task(self, task: ProcessingTask):
        """Process a single image task"""
        logger.info(f"Processing image task {task.task_id} for file {task.file_path}")
        
        try:
            # Download image from distributed storage
            local_image_path = await self._download_file(task.file_path)
            
            # Process the image
            image_data = self.image_processor.process_image(local_image_path)
            
            # Update task with results
            task.status = TaskStatus.COMPLETED
            task.result_data = {
                "extracted_text": image_data.get("text", ""),
                "objects_detected": image_data.get("objects", []),
                "image_metadata": image_data.get("metadata", {}),
                "processed_by": self.service_id,
                "gpu_used": self._check_gpu_availability()
            }
            
            # Complete task in queue
            self.task_queue.complete_task(task, task.result_data)
            
            # Create embedding task if text was extracted
            if image_data.get("text"):
                await self._create_embedding_task(task, image_data["text"])
            
            # Clean up local file
            os.unlink(local_image_path)
            
            logger.info(f"Successfully processed image task {task.task_id}")
            
        except Exception as e:
            logger.error(f"Failed to process image task {task.task_id}: {e}")
            task.status = TaskStatus.FAILED
            task.error_message = str(e)
            self.task_queue.complete_task(task)
    
    async def _download_file(self, file_path: str) -> str:
        """Download image from distributed storage"""
        # Implementation would use S3/MinIO SDK
        pass
    
    async def _create_embedding_task(self, original_task: ProcessingTask, extracted_text: str):
        """Create embedding task for extracted text"""
        embedding_task = ProcessingTask.create_task(
            task_type=TaskType.EMBEDDING_GENERATION,
            file_path=original_task.file_path,
            user_id=original_task.user_id,
            metadata={
                "extracted_text": extracted_text,
                "source_type": "image",
                "source_task": self.service_id
            }
        )
        
        self.task_queue.enqueue_task(embedding_task, priority=2)
    
    def _check_gpu_availability(self) -> bool:
        """Check if GPU is available for processing"""
        try:
            import torch
            return torch.cuda.is_available()
        except ImportError:
            return False
    
    async def _send_heartbeat(self):
        """Send service heartbeat with GPU stats"""
        stats = {
            "tasks_processed": getattr(self, "_tasks_processed", 0),
            "gpu_available": self._check_gpu_availability()
        }
        
        if self._check_gpu_availability():
            try:
                import torch
                stats["gpu_memory_used"] = torch.cuda.memory_allocated()
                stats["gpu_memory_total"] = torch.cuda.max_memory_allocated()
            except:
                pass
        
        self.service_registry.heartbeat(self.service_id, stats)
    
    def _shutdown_handler(self, signum, frame):
        """Handle graceful shutdown"""
        logger.info(f"Received signal {signum}, shutting down...")
        self.running = False


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    
    service = DistributedImageProcessorService()
    asyncio.run(service.start_processing())
```

### Phase 3: Deployment Infrastructure

#### 3.1 Docker Compose for Full System
```yaml
# docker-compose.full-system.yml
version: '3.8'

services:
  # Infrastructure Services
  redis-master:
    image: redis:7-alpine
    ports:
      - "6379:6379"
    volumes:
      - redis-data:/data
    networks:
      - rag-network
    deploy:
      resources:
        limits:
          memory: 512M
        reservations:
          memory: 256M

  postgres:
    image: postgres:15
    environment:
      POSTGRES_DB: rag_system
      POSTGRES_USER: rag_user
      POSTGRES_PASSWORD: rag_password
    ports:
      - "5432:5432"
    volumes:
      - postgres-data:/var/lib/postgresql/data
    networks:
      - rag-network

  minio:
    image: minio/minio:latest
    ports:
      - "9000:9000"
      - "9001:9001"
    environment:
      MINIO_ROOT_USER: minioadmin
      MINIO_ROOT_PASSWORD: minioadmin123
    volumes:
      - minio-data:/data
    command: server /data --console-address ":9001"
    networks:
      - rag-network

  # Application Services
  file-watcher:
    build:
      context: .
      dockerfile: services/Dockerfile.file-watcher
    environment:
      REDIS_URL: redis://redis-master:6379
      POSTGRES_URL: postgresql://rag_user:rag_password@postgres:5432/rag_system
      MINIO_ENDPOINT: minio:9000
      MINIO_ACCESS_KEY: minioadmin
      MINIO_SECRET_KEY: minioadmin123
    depends_on:
      - redis-master
      - postgres
      - minio
    networks:
      - rag-network
    deploy:
      replicas: 1

  text-processor:
    build:
      context: .
      dockerfile: services/Dockerfile.text-processor
    environment:
      REDIS_URL: redis://redis-master:6379
      POSTGRES_URL: postgresql://rag_user:rag_password@postgres:5432/rag_system
      MINIO_ENDPOINT: minio:9000
      MINIO_ACCESS_KEY: minioadmin
      MINIO_SECRET_KEY: minioadmin123
    depends_on:
      - redis-master
      - postgres
      - minio
    networks:
      - rag-network
    deploy:
      replicas: 2  # Scale text processing

  image-processor:
    build:
      context: .
      dockerfile: services/Dockerfile.image-processor
    environment:
      REDIS_URL: redis://redis-master:6379
      POSTGRES_URL: postgresql://rag_user:rag_password@postgres:5432/rag_system
      MINIO_ENDPOINT: minio:9000
      MINIO_ACCESS_KEY: minioadmin
      MINIO_SECRET_KEY: minioadmin123
    depends_on:
      - redis-master
      - postgres
      - minio
    networks:
      - rag-network
    deploy:
      replicas: 1
      resources:
        reservations:
          devices:
            - driver: nvidia
              count: 1
              capabilities: [gpu]

  embedding-service:
    build:
      context: .
      dockerfile: services/Dockerfile.embedding-service
    environment:
      REDIS_URL: redis://redis-master:6379
      POSTGRES_URL: postgresql://rag_user:rag_password@postgres:5432/rag_system
      OLLAMA_URL: http://ollama:11434
    depends_on:
      - redis-master
      - postgres
      - ollama
    networks:
      - rag-network
    deploy:
      replicas: 2

  ollama:
    image: ollama/ollama:latest
    ports:
      - "11434:11434"
    volumes:
      - ollama-data:/root/.ollama
    networks:
      - rag-network
    deploy:
      resources:
        reservations:
          devices:
            - driver: nvidia
              count: 1
              capabilities: [gpu]

  # API Gateway
  api-gateway:
    build:
      context: .
      dockerfile: services/Dockerfile.api-gateway
    ports:
      - "8000:8000"
    environment:
      REDIS_URL: redis://redis-master:6379
      POSTGRES_URL: postgresql://rag_user:rag_password@postgres:5432/rag_system
    depends_on:
      - redis-master
      - postgres
    networks:
      - rag-network

networks:
  rag-network:
    driver: bridge

volumes:
  redis-data:
  postgres-data:
  minio-data:
  ollama-data:
```

#### 3.2 Kubernetes Deployment (Production)
```yaml
# k8s/rag-system-namespace.yml
apiVersion: v1
kind: Namespace
metadata:
  name: rag-system

---
# k8s/redis-deployment.yml
apiVersion: apps/v1
kind: Deployment
metadata:
  name: redis-master
  namespace: rag-system
spec:
  replicas: 1
  selector:
    matchLabels:
      app: redis-master
  template:
    metadata:
      labels:
        app: redis-master
    spec:
      containers:
      - name: redis
        image: redis:7-alpine
        ports:
        - containerPort: 6379
        resources:
          requests:
            memory: "256Mi"
            cpu: "100m"
          limits:
            memory: "512Mi"
            cpu: "200m"
        volumeMounts:
        - name: redis-storage
          mountPath: /data
      volumes:
      - name: redis-storage
        persistentVolumeClaim:
          claimName: redis-pvc

---
apiVersion: v1
kind: Service
metadata:
  name: redis-service
  namespace: rag-system
spec:
  selector:
    app: redis-master
  ports:
  - port: 6379
    targetPort: 6379

---
# k8s/text-processor-deployment.yml
apiVersion: apps/v1
kind: Deployment
metadata:
  name: text-processor
  namespace: rag-system
spec:
  replicas: 3  # Scale based on load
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
          value: "redis://redis-service:6379"
        - name: POSTGRES_URL
          valueFrom:
            secretKeyRef:
              name: postgres-secret
              key: url
        resources:
          requests:
            memory: "512Mi"
            cpu: "200m"
          limits:
            memory: "1Gi"
            cpu: "500m"
        livenessProbe:
          httpGet:
            path: /health
            port: 8080
          initialDelaySeconds: 30
          periodSeconds: 10
        readinessProbe:
          httpGet:
            path: /ready
            port: 8080
          initialDelaySeconds: 5
          periodSeconds: 5

---
# k8s/image-processor-deployment.yml
apiVersion: apps/v1
kind: Deployment
metadata:
  name: image-processor
  namespace: rag-system
spec:
  replicas: 2
  selector:
    matchLabels:
      app: image-processor
  template:
    metadata:
      labels:
        app: image-processor
    spec:
      containers:
      - name: image-processor
        image: rag-system/image-processor:latest
        env:
        - name: REDIS_URL
          value: "redis://redis-service:6379"
        - name: POSTGRES_URL
          valueFrom:
            secretKeyRef:
              name: postgres-secret
              key: url
        resources:
          requests:
            memory: "1Gi"
            cpu: "500m"
            nvidia.com/gpu: 1
          limits:
            memory: "2Gi"
            cpu: "1"
            nvidia.com/gpu: 1
        livenessProbe:
          httpGet:
            path: /health
            port: 8080
          initialDelaySeconds: 60
          periodSeconds: 15

---
# k8s/hpa.yml - Horizontal Pod Autoscaler
apiVersion: autoscaling/v2
kind: HorizontalPodAutoscaler
metadata:
  name: text-processor-hpa
  namespace: rag-system
spec:
  scaleTargetRef:
    apiVersion: apps/v1
    kind: Deployment
    name: text-processor
  minReplicas: 2
  maxReplicas: 10
  metrics:
  - type: Resource
    resource:
      name: cpu
      target:
        type: Utilization
        averageUtilization: 70
  - type: Resource
    resource:
      name: memory
      target:
        type: Utilization
        averageUtilization: 80
```

### Phase 4: Service Mesh & Observability

#### 4.1 Service Mesh (Istio)
```yaml
# istio/rag-virtual-service.yml
apiVersion: networking.istio.io/v1beta1
kind: VirtualService
metadata:
  name: rag-system-routing
  namespace: rag-system
spec:
  hosts:
  - rag-api.example.com
  gateways:
  - rag-gateway
  http:
  - match:
    - uri:
        prefix: /api/v1/process
    route:
    - destination:
        host: api-gateway-service
        port:
          number: 8000
      weight: 100
    retries:
      attempts: 3
      perTryTimeout: 10s
    timeout: 30s

---
apiVersion: networking.istio.io/v1beta1
kind: DestinationRule
metadata:
  name: text-processor-destination
  namespace: rag-system
spec:
  host: text-processor-service
  trafficPolicy:
    loadBalancer:
      simple: LEAST_CONN
    connectionPool:
      tcp:
        maxConnections: 100
      http:
        http1MaxPendingRequests: 50
        maxRequestsPerConnection: 20
    circuitBreaker:
      consecutiveErrors: 5
      interval: 30s
      baseEjectionTime: 30s
```

#### 4.2 Monitoring & Observability
```yaml
# monitoring/prometheus-config.yml
apiVersion: v1
kind: ConfigMap
metadata:
  name: prometheus-config
  namespace: rag-system
data:
  prometheus.yml: |
    global:
      scrape_interval: 15s
    scrape_configs:
    - job_name: 'rag-services'
      kubernetes_sd_configs:
      - role: pod
        namespaces:
          names:
          - rag-system
      relabel_configs:
      - source_labels: [__meta_kubernetes_pod_label_app]
        action: keep
        regex: (text-processor|image-processor|embedding-service)
      - source_labels: [__meta_kubernetes_pod_annotation_prometheus_io_scrape]
        action: keep
        regex: true
      - source_labels: [__meta_kubernetes_pod_annotation_prometheus_io_path]
        action: replace
        target_label: __metrics_path__
        regex: (.+)

---
# monitoring/grafana-dashboard.json
{
  "dashboard": {
    "title": "RAG System Distributed Monitoring",
    "panels": [
      {
        "title": "Task Queue Metrics",
        "type": "stat",
        "targets": [
          {
            "expr": "redis_queue_pending_tasks{queue=\"rag:tasks:pending\"}",
            "legendFormat": "Pending Tasks"
          },
          {
            "expr": "redis_queue_processing_tasks{queue=\"rag:tasks:processing\"}",
            "legendFormat": "Processing Tasks"
          }
        ]
      },
      {
        "title": "Service Health",
        "type": "table",
        "targets": [
          {
            "expr": "up{job=\"rag-services\"}",
            "format": "table"
          }
        ]
      },
      {
        "title": "Processing Throughput",
        "type": "graph",
        "targets": [
          {
            "expr": "rate(tasks_completed_total[5m])",
            "legendFormat": "Tasks/sec - {{service}}"
          }
        ]
      }
    ]
  }
}
```

## Summary: True Distribution Achieved

### What Changes With This Architecture

1. **Independent Service Deployment**
   - Each service runs in its own container/process
   - Services can be deployed on different servers
   - GPU-intensive services get dedicated GPU nodes

2. **Horizontal Scalability**
   - Text processors: Scale to 10+ instances based on load
   - Image processors: Scale based on GPU availability
   - Queue workers: Auto-scale with HPA

3. **Fault Tolerance**
   - Service mesh handles retries and circuit breaking
   - Queue ensures no task loss on service failure
   - Database replication provides data durability

4. **Technology Independence**
   - Replace Redis with RabbitMQ/Kafka if needed
   - Swap PostgreSQL for MongoDB/CockroachDB
   - Use different storage backends (S3, GCS, etc.)

5. **Operations & Monitoring**
   - Distributed tracing across services
   - Centralized logging and metrics
   - Health checks and auto-recovery

### Cost & Complexity Trade-offs

**Benefits:**
- ✅ True horizontal scaling
- ✅ Service isolation and independence
- ✅ Technology flexibility
- ✅ Operational resilience

**Costs:**
- ❌ Increased operational complexity
- ❌ Network latency between services
- ❌ Distributed system debugging challenges
- ❌ Higher infrastructure costs

This architecture transforms the RAG system from a **monolithic pseudo-distributed** design to a **truly distributed microservices** architecture, ready for production-scale deployment across multiple servers and cloud regions.
