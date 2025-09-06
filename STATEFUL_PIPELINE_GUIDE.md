# Stateful Pipeline Guide

## Overview

The new state-driven task processing system provides atomic operations with SQL persistence, enabling resumable and fault-tolerant processing. Tasks progress through a finite state machine with each step persisting its progress before moving to the next state.

## Key Features

✅ **Atomic Operations**: Each step persists state before exiting
✅ **Resumable**: Failed tasks can restart from last completed state
✅ **Graceful Failures**: Queue cleanup and error handling
✅ **Simple to understand**: Linear progression through states
✅ **Distributed Compatible**: Works with both single-node and distributed deployments

## State Machine Flow

```
PENDING → CONTENT_PROCESSING → EMBEDDING_GENERATION → SAVING_CHUNKS → CREATING_METADATA → STORING_EMBEDDINGS → FINALIZING → COMPLETED
```

### State Descriptions

1. **PENDING**: Initial state, ready for content processing
2. **CONTENT_PROCESSING**: Processing text/image content to extract chunks
3. **EMBEDDING_GENERATION**: Generating embeddings for chunks
4. **SAVING_CHUNKS**: Persisting chunks to database
5. **CREATING_METADATA**: Creating metadata for vector store
6. **STORING_EMBEDDINGS**: Storing embeddings in vector store
7. **FINALIZING**: Updating final status and cleanup
8. **COMPLETED**: Task completed successfully

## Usage Examples

### Basic Stateful Processing

```python
from models import DatabaseManager
from vector_store import VectorStore
from stateless_pipeline import StatefulPipelineOrchestrator, ProcessingTask, TaskType

# Initialize components
db_manager = DatabaseManager("data/rag.db")
vector_store = VectorStore("data/vectors")

# Create stateful orchestrator
orchestrator = StatefulPipelineOrchestrator(db_manager, vector_store)

# Register processors
orchestrator.register_processor(text_processor)
orchestrator.register_processor(image_processor)
orchestrator.register_processor(embedding_processor)

# Create and process task
task = ProcessingTask(
    task_id="user123_file456_1234567890",
    task_type=TaskType.TEXT_PROCESSING,
    user_id="user123",
    file_path="/data/user123/document.txt",
    file_hash="sha256_hash",
    created_at=time.time()
)

# Process through state machine
result = orchestrator.process_task_pipeline(task)
print(f"Task status: {result.status}")
```

### Distributed + Stateful Processing

```python
from distributed_stage_pipeline import DistributedStageOrchestrator

# Initialize with both distributed and stateful capabilities
orchestrator = DistributedStageOrchestrator(
    redis_url="redis://localhost:6379",
    db_manager=db_manager,
    vector_store=vector_store,
    use_real_redis=True,
    enable_stateful=True  # Enable atomic state management
)

# Register processors
orchestrator.register_processor(text_processor)
orchestrator.register_processor(image_processor)
orchestrator.register_processor(embedding_processor)

# Start distributed workers
orchestrator.start_stage_workers({
    'text': 3,      # 3 text processing workers
    'image': 1,     # 1 GPU image processing worker
    'embedding': 2, # 2 embedding workers
    'storage': 2    # 2 storage workers
})

# Process task (will use distributed + stateful mode)
result = orchestrator.process_task_pipeline(task)
```

### Task Monitoring and Management

```python
# Check task status
status = orchestrator.get_task_status("user123_file456_1234567890")
print(f"Current state: {status['current_state']}")
print(f"Updated at: {status['updated_at']}")

# Resume pending tasks after restart
resumed_count = orchestrator.resume_pending_tasks()
print(f"Resumed {resumed_count} pending tasks")

# Get processing statistics
stats = orchestrator.get_processing_stats()
print(f"Pending tasks: {stats['pending_tasks']}")
print(f"Tasks by state: {stats['tasks_by_state']}")

# Cleanup completed tasks
cleaned = orchestrator.cleanup_completed_tasks(older_than_days=7)
print(f"Cleaned up {cleaned} old completed tasks")
```

## Database Schema

The system adds a `tasks` table to track task state:

```sql
CREATE TABLE tasks (
    task_id VARCHAR PRIMARY KEY,
    user_id VARCHAR NOT NULL,
    file_path VARCHAR NOT NULL,
    file_hash VARCHAR NOT NULL,
    task_type VARCHAR NOT NULL,
    current_state VARCHAR NOT NULL DEFAULT 'pending',
    status VARCHAR NOT NULL DEFAULT 'pending',
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    retry_count INTEGER DEFAULT 0,
    max_retries INTEGER DEFAULT 3,
    error_message TEXT NULL,
    content_result JSON NULL,
    embeddings_result JSON NULL,
    chunks_metadata JSON NULL,
    processed_file_id VARCHAR NULL
);
```

## Processing Modes

The system automatically selects the best processing mode based on available components:

1. **Distributed + Stateful** (Best): High performance + fault tolerance + resumable
2. **Stateful Only**: Atomic operations + resumable (good for single-node)
3. **Distributed Only**: High performance but not resumable
4. **Synchronous Fallback**: Minimal resources but no scaling

## Error Handling and Recovery

### Automatic Recovery
- Tasks automatically resume from their last completed state
- Failed tasks can be retried with exponential backoff
- Database transactions ensure atomic state updates

### Manual Recovery
```python
# Check for failed tasks
failed_tasks = db_manager.get_pending_tasks()
failed_tasks = [t for t in failed_tasks if t.status == 'failed']

# Retry specific task
task = ProcessingTask.from_dict(failed_task_data)
result = orchestrator.process_task_pipeline(task)
```

### Queue Cleanup
```python
# Clean up completed tasks older than 7 days
orchestrator.cleanup_completed_tasks(older_than_days=7)

# Stop workers gracefully
orchestrator.stop_stage_workers()
```

## Benefits Over Previous System

| Feature | Old System | New Stateful System |
|---------|------------|-------------------|
| **Fault Tolerance** | ❌ Restart from beginning | ✅ Resume from last state |
| **Progress Tracking** | ❌ No visibility | ✅ Real-time state tracking |
| **Error Recovery** | ❌ Manual intervention | ✅ Automatic retry with state |
| **Queue Management** | ❌ Manual cleanup | ✅ Automatic cleanup |
| **Resource Efficiency** | ❌ Redo completed work | ✅ Skip completed steps |
| **Debugging** | ❌ Limited visibility | ✅ Full state history |

## Migration Guide

### From StatelessPipelineOrchestrator
```python
# Old way
from stateless_pipeline import StatelessPipelineOrchestrator
orchestrator = StatelessPipelineOrchestrator(db_manager, vector_store)

# New way (drop-in replacement)
from stateless_pipeline import StatefulPipelineOrchestrator
orchestrator = StatefulPipelineOrchestrator(db_manager, vector_store)
```

### From DistributedStageOrchestrator
```python
# Old way
orchestrator = DistributedStageOrchestrator(
    redis_url="redis://localhost:6379",
    db_manager=db_manager,
    vector_store=vector_store
)

# New way (just add enable_stateful=True)
orchestrator = DistributedStageOrchestrator(
    redis_url="redis://localhost:6379",
    db_manager=db_manager,
    vector_store=vector_store,
    enable_stateful=True  # Add this line
)
```

The new system is backward compatible and requires minimal code changes while providing significant improvements in reliability and fault tolerance.
