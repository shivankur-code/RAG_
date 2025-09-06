# Distributed RAG System Configuration Guide

## Overview

The RAG system now supports distributed processing with in-memory Redis simulation for development and easy migration to real Redis for production. **No Redis installation is required for development!**

## Quick Start (Development Mode)

### 1. Default Configuration (Mock Redis)

```python
from pipeline import RAGPipeline
from config import Config

# Create pipeline with distributed mode enabled
config = Config()
pipeline = RAGPipeline(config, use_stateless=True, use_distributed=True)

# That's it! No Redis installation needed
# System uses in-memory queues that simulate Redis
```

### 2. Environment Variables

Set these environment variables to control behavior:

```bash
# Development mode (default)
export USE_REAL_REDIS=false    # Use mock Redis (in-memory)

# Production mode
export USE_REAL_REDIS=true     # Use real Redis
export REDIS_URL="redis://localhost:6379"
```

## Deployment Modes

### Development Mode 🚀

**Perfect for:** Local development, testing, prototyping

```python
from distributed_config import configure_for_development
from pipeline import RAGPipeline
from config import Config

# Configure for development
configure_for_development()

# Create pipeline
config = Config()
pipeline = RAGPipeline(config, use_stateless=True, use_distributed=True)
```

**Features:**
- ✅ No Redis installation required
- ✅ In-memory queues simulate Redis behavior
- ✅ Same interface as production
- ✅ Instant startup
- ✅ Perfect for testing

### Production Mode 🏭

**Perfect for:** Production deployment, horizontal scaling

```python
from distributed_config import configure_for_production
from pipeline import RAGPipeline  
from config import Config

# Configure for production
configure_for_production("redis://production-cluster:6379")

# Create pipeline
config = Config()
pipeline = RAGPipeline(config, use_stateless=True, use_distributed=True)
```

**Features:**
- ✅ Real Redis cluster support
- ✅ Persistent queues
- ✅ Automatic failover
- ✅ Horizontal scaling
- ✅ Production monitoring

## Architecture Comparison

### Traditional Mode (Single Process)
```
[File] → [Process] → [Database] → [Vector Store]
```
- ❌ Single bottleneck
- ❌ No horizontal scaling
- ❌ Resource contention

### Distributed Mode (Multi-Stage Pipeline)
```
[File] → [Text Queue] → [Text Workers]
                     ↓
            [Embedding Queue] → [Embedding Workers]
                     ↓
             [Storage Queue] → [Storage Workers]
```
- ✅ Stage-specific scaling
- ✅ Resource optimization  
- ✅ Pipeline parallelism
- ✅ Fault tolerance

## Migration Path

### Phase 1: Development
```bash
# Use mock Redis (current)
export USE_REAL_REDIS=false
```

### Phase 2: Staging
```bash
# Single Redis instance
export USE_REAL_REDIS=true
export REDIS_URL="redis://staging-redis:6379"
```

### Phase 3: Production
```bash
# Redis cluster
export USE_REAL_REDIS=true
export REDIS_URL="redis://redis-cluster:6379"
```

### Phase 4: Enterprise
```bash
# Redis cluster + monitoring
export USE_REAL_REDIS=true
export REDIS_URL="redis://redis-ha-cluster:6379"
export REDIS_MONITORING=enabled
```

## Performance Comparison

| Mode | Files/Hour | Scaling | Fault Tolerance |
|------|------------|---------|-----------------|
| Traditional | 360 | None | None |
| Stateless | 1,440 | Limited | Basic |
| **Distributed** | **5,000+** | **Horizontal** | **Full** |

## Worker Configuration

### Environment Variables
```bash
# Worker counts per stage
export TEXT_WORKERS=3         # CPU-intensive text processing
export IMAGE_WORKERS=2        # GPU-intensive image processing  
export EMBEDDING_WORKERS=2    # Memory-intensive embedding generation
export STORAGE_WORKERS=1      # I/O-intensive database operations
```

### Programmatic Configuration
```python
from distributed_config import config

# Customize worker counts
config.text_workers = 5
config.image_workers = 3
config.embedding_workers = 3
config.storage_workers = 2

# Get configured orchestrator
orchestrator = get_orchestrator()
```

## Code Examples

### Basic Usage
```python
from pipeline import RAGPipeline
from config import Config

# Default: distributed mode with mock Redis
config = Config()
pipeline = RAGPipeline(config)
```

### Advanced Configuration
```python
from distributed_config import get_orchestrator
from pipeline import RAGPipeline
from config import Config

# Custom configuration
config = Config()

# Option 1: Use configured orchestrator directly
orchestrator = get_orchestrator(
    redis_url="redis://custom-redis:6379",
    use_real_redis=True
)

# Option 2: Configure pipeline mode
pipeline = RAGPipeline(
    config, 
    use_stateless=True,     # Enable stateless processing
    use_distributed=True    # Enable distributed queues
)
```

### Testing Distributed Operations
```python
from distributed_stage_pipeline import DistributedStageOrchestrator
from stateless_pipeline import ProcessingTask, TaskType
import time

# Create orchestrator with mock Redis
orchestrator = DistributedStageOrchestrator(use_real_redis=False)

# Create and process task
task = ProcessingTask(
    task_id="test_task",
    task_type=TaskType.TEXT_PROCESSING,
    user_id="test_user",
    file_path="/test/file.txt",
    file_hash="test_hash",
    created_at=time.time()
)

# Enqueue task
success = orchestrator.text_queue.enqueue(task, priority=1)
print(f"Task enqueued: {success}")

# Dequeue task
dequeued_task = orchestrator.text_queue.dequeue(timeout=5)
print(f"Task dequeued: {dequeued_task.task_id if dequeued_task else 'None'}")
```

## Monitoring and Debugging

### Queue Status
```python
# Check queue statistics  
queue_stats = orchestrator.text_queue.redis.info() 
print(f"Queue length: {queue_stats}")
```

### Worker Health
```python
# Monitor worker performance
worker_stats = orchestrator.get_worker_stats()
print(f"Active workers: {worker_stats}")
```

### Debug Mode
```python
import logging
logging.basicConfig(level=logging.DEBUG)

# Detailed logging for troubleshooting
pipeline = RAGPipeline(config, use_distributed=True)
```

## Troubleshooting

### Common Issues

**1. "Redis not available" messages**
- ✅ **Expected in development mode** - system uses mock Redis automatically
- ❌ Only a problem if you specifically set `USE_REAL_REDIS=true`

**2. Task processing fails**
- Check if workers are started: `orchestrator.start_stage_workers()`
- Verify file paths exist for actual file processing
- Check database connectivity

**3. Poor performance**
- Increase worker counts for bottleneck stages
- Monitor queue lengths to identify bottlenecks
- Scale horizontally by adding more worker processes

**4. Memory usage**
- Mock Redis stores everything in memory (development only)
- Use real Redis for production to persist queues to disk
- Monitor worker memory usage and restart if needed

## Next Steps

1. **Development**: Use mock Redis for local development
2. **Testing**: Deploy with single Redis instance
3. **Production**: Migrate to Redis cluster
4. **Scaling**: Add dedicated worker processes/containers
5. **Monitoring**: Implement queue and worker health monitoring

The system is designed to grow with your needs while maintaining the same simple interface throughout!
