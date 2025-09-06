"""
Mock Redis Implementation for In-Memory Simulation
==================================================

This module provides a mock Redis client that uses in-memory data structures
but maintains the same interface as Redis. This allows us to demonstrate
distributed pipeline functionality without requiring Redis installation.

KEY FEATURES:
- Same interface as Redis client
- In-memory data structures for queues and sorted sets
- Atomic operations simulation
- Perfect for development and testing
- Easy migration to real Redis later
"""

import json
import time
import logging
from typing import Dict, Any, List, Optional, Union, Tuple
from collections import defaultdict, deque
import threading

logger = logging.getLogger(__name__)


class MockRedisClient:
    """
    Mock Redis client that simulates Redis operations using in-memory data structures.
    
    FEATURES:
    - Maintains Redis interface for easy migration
    - Thread-safe operations using locks
    - Supports atomic operations
    - Priority queues using sorted sets
    - Blocking operations with timeout
    
    REDIS COMPATIBILITY:
    - zadd() - Add to sorted set with score
    - bzpopmax() - Blocking pop max score item  
    - lpush() - Add to list (left push)
    - llen() - Get list length
    - zcard() - Get sorted set size
    - ping() - Connection test
    """
    
    def __init__(self, decode_responses=True):
        self.decode_responses = decode_responses
        self._data = defaultdict(lambda: None)  # General key-value storage
        self._lists = defaultdict(deque)        # Lists (for completed/failed queues)
        self._sorted_sets = defaultdict(list)   # Sorted sets (for priority queues)
        self._lock = threading.RLock()          # Thread safety
        
        logger.info("MockRedisClient initialized (in-memory simulation)")
    
    def ping(self) -> bool:
        """Test connection (always succeeds for mock)"""
        return True
    
    def zadd(self, name: str, mapping: Dict[str, float]) -> int:
        """
        Add members to sorted set with scores.
        Redis equivalent: ZADD key score member [score member ...]
        """
        with self._lock:
            if name not in self._sorted_sets:
                self._sorted_sets[name] = []
            
            added_count = 0
            for member, score in mapping.items():
                # Check if member already exists
                existing_index = None
                for i, (existing_member, existing_score) in enumerate(self._sorted_sets[name]):
                    if existing_member == member:
                        existing_index = i
                        break
                
                if existing_index is not None:
                    # Update existing member's score
                    self._sorted_sets[name][existing_index] = (member, score)
                else:
                    # Add new member
                    self._sorted_sets[name].append((member, score))
                    added_count += 1
            
            # Sort by score (higher scores first for BZPOPMAX)
            self._sorted_sets[name].sort(key=lambda x: x[1], reverse=True)
            
            logger.debug(f"Added {added_count} items to sorted set '{name}'")
            return added_count
    
    def bzpopmax(self, keys: Union[str, List[str]], timeout: int = 0) -> Optional[Tuple[str, str, float]]:
        """
        Blocking pop max score element from sorted set.
        Redis equivalent: BZPOPMAX key [key ...] timeout
        
        Returns: (key, member, score) or None if timeout
        """
        if isinstance(keys, str):
            keys = [keys]
        
        start_time = time.time()
        
        while True:
            with self._lock:
                # Check each key for available items
                for key in keys:
                    if key in self._sorted_sets and self._sorted_sets[key]:
                        # Pop the highest score item
                        member, score = self._sorted_sets[key].pop(0)
                        # logger.debug(f"Popped max item from '{key}': {member} (score: {score})")
                        return (key, member, score)
            
            # Check timeout
            if timeout > 0 and (time.time() - start_time) >= timeout:
                # logger.debug(f"Timeout reached for bzpopmax on keys: {keys}")
                return None
            
            # Brief sleep to prevent busy waiting
            time.sleep(0.1)
    
    def lpush(self, name: str, *values: str) -> int:
        """
        Push values to left of list.
        Redis equivalent: LPUSH key element [element ...]
        """
        with self._lock:
            for value in reversed(values):  # Reverse to maintain order
                self._lists[name].appendleft(value)
            
            logger.debug(f"Pushed {len(values)} items to list '{name}'")
            return len(self._lists[name])
    
    def llen(self, name: str) -> int:
        """
        Get length of list.
        Redis equivalent: LLEN key
        """
        with self._lock:
            length = len(self._lists[name])
            logger.debug(f"List '{name}' length: {length}")
            return length
    
    def zcard(self, name: str) -> int:
        """
        Get size of sorted set.
        Redis equivalent: ZCARD key
        """
        with self._lock:
            size = len(self._sorted_sets[name])
            logger.debug(f"Sorted set '{name}' size: {size}")
            return size
    
    def delete(self, *names: str) -> int:
        """
        Delete keys.
        Redis equivalent: DEL key [key ...]
        """
        with self._lock:
            deleted_count = 0
            for name in names:
                if name in self._data:
                    del self._data[name]
                    deleted_count += 1
                if name in self._lists:
                    del self._lists[name]
                    deleted_count += 1
                if name in self._sorted_sets:
                    del self._sorted_sets[name]
                    deleted_count += 1
            
            logger.debug(f"Deleted {deleted_count} keys")
            return deleted_count
    
    def lrange(self, name: str, start: int, end: int) -> List[str]:
        """
        Get range of list elements.
        Redis equivalent: LRANGE key start stop
        """
        with self._lock:
            if name not in self._lists:
                return []
            
            list_data = list(self._lists[name])
            if end == -1:
                result = list_data[start:]
            else:
                result = list_data[start:end+1]
            
            logger.debug(f"Retrieved {len(result)} items from list '{name}' range [{start}:{end}]")
            return result
    
    def lrem(self, name: str, count: int, value: str) -> int:
        """
        Remove elements from list.
        Redis equivalent: LREM key count element
        """
        with self._lock:
            if name not in self._lists:
                return 0
            
            removed_count = 0
            list_data = list(self._lists[name])
            self._lists[name].clear()
            
            for item in list_data:
                if item == value and (count == 0 or removed_count < abs(count)):
                    removed_count += 1
                else:
                    self._lists[name].append(item)
            
            logger.debug(f"Removed {removed_count} occurrences of '{value}' from list '{name}'")
            return removed_count
    
    def get_stats(self) -> Dict[str, Any]:
        """Get statistics about the mock Redis instance"""
        with self._lock:
            return {
                "total_keys": len(self._data) + len(self._lists) + len(self._sorted_sets),
                "lists": len(self._lists),
                "sorted_sets": len(self._sorted_sets),
                "list_items": sum(len(lst) for lst in self._lists.values()),
                "sorted_set_items": sum(len(ss) for ss in self._sorted_sets.values()),
                "mock_redis": True
            }


def from_url(url: str, decode_responses: bool = True) -> MockRedisClient:
    """
    Create MockRedisClient from URL (Redis-compatible interface).
    
    Args:
        url: Redis URL (ignored in mock, but maintains compatibility)
        decode_responses: Whether to decode responses (maintained for compatibility)
    
    Returns:
        MockRedisClient instance
    """
    logger.info(f"Creating mock Redis client (simulating connection to {url})")
    return MockRedisClient(decode_responses=decode_responses)


# Alternative names for compatibility
Redis = MockRedisClient
redis = type('redis', (), {
    'from_url': from_url,
    'Redis': MockRedisClient
})()


class MockStageQueue:
    """
    Stage queue using MockRedis for in-memory simulation.
    Same interface as the Redis-based StageQueue.
    """
    
    def __init__(self, redis_client: MockRedisClient, queue_name: str):
        self.redis = redis_client
        self.queue_name = queue_name
        self.processing_queue = f"{queue_name}:processing"
        self.failed_queue = f"{queue_name}:failed"
        self.completed_queue = f"{queue_name}:completed"
        
        logger.debug(f"MockStageQueue initialized: {queue_name}")
    
    def enqueue(self, task, priority: int = 0) -> bool:
        """Add task to queue with priority"""
        try:
            task_data = json.dumps(task.to_dict())
            # Use sorted set for priority queue
            self.redis.zadd(self.queue_name, {task_data: priority})
            logger.debug(f"Task {task.task_id} enqueued to {self.queue_name} with priority {priority}")
            return True
        except Exception as e:
            logger.error(f"Failed to enqueue task {task.task_id}: {e}")
            return False
    
    def dequeue(self, timeout: int = 10):
        """Atomically dequeue highest priority task"""
        try:
            result = self.redis.bzpopmax(self.queue_name, timeout=timeout)
            if result:
                queue_name, task_data, priority = result
                task_dict = json.loads(task_data)
                
                # Import here to avoid circular imports
                from stateless_pipeline import ProcessingTask
                task = ProcessingTask.from_dict(task_dict)
                logger.debug(f"Task {task.task_id} dequeued from {self.queue_name}")
                return task
            return None
        except Exception as e:
            logger.error(f"Failed to dequeue from {self.queue_name}: {e}")
            return None
    
    def mark_completed(self, task):
        """Mark task as completed"""
        try:
            task_data = json.dumps(task.to_dict())
            self.redis.lpush(self.completed_queue, task_data)
            logger.debug(f"Task {task.task_id} marked as completed")
        except Exception as e:
            logger.error(f"Failed to mark task completed: {e}")
    
    def mark_failed(self, task):
        """Mark task as failed (for manual review)"""
        try:
            task_data = json.dumps(task.to_dict())
            self.redis.lpush(self.failed_queue, task_data)
            logger.debug(f"Task {task.task_id} marked as failed")
        except Exception as e:
            logger.error(f"Failed to mark task failed: {e}")
    
    def get_queue_depth(self) -> int:
        """Get number of pending tasks in queue"""
        try:
            return self.redis.zcard(self.queue_name)
        except Exception as e:
            logger.error(f"Failed to get queue depth: {e}")
            return 0


if __name__ == "__main__":
    # Demo usage
    print("=== Mock Redis Demo ===")
    
    # Create mock Redis client
    mock_redis = from_url("redis://localhost:6379")
    
    # Test basic operations
    print("1. Testing basic operations...")
    
    # Test sorted set (priority queue)
    mock_redis.zadd("test_queue", {"task_1": 1, "task_2": 3, "task_3": 2})
    print(f"   Queue size: {mock_redis.zcard('test_queue')}")
    
    # Test blocking pop (should return highest priority)
    result = mock_redis.bzpopmax("test_queue", timeout=1)
    if result:
        key, member, score = result
        print(f"   Popped: {member} with score {score}")
    
    # Test list operations
    mock_redis.lpush("test_list", "item1", "item2", "item3")
    print(f"   List length: {mock_redis.llen('test_list')}")
    
    # Test queue interface
    print("2. Testing stage queue...")
    from stateless_pipeline import ProcessingTask, TaskType
    
    queue = MockStageQueue(mock_redis, "test_stage")
    
    # Create mock task
    task = ProcessingTask(
        task_id="test_task_1",
        task_type=TaskType.TEXT_PROCESSING,
        user_id="test_user",
        file_path="test.txt",
        file_hash="abc123",
        created_at=time.time()
    )
    
    # Test enqueue/dequeue
    success = queue.enqueue(task, priority=5)
    print(f"   Enqueue success: {success}")
    
    dequeued_task = queue.dequeue(timeout=1)
    print(f"   Dequeued task: {dequeued_task.task_id if dequeued_task else 'None'}")
    
    # Test completion
    if dequeued_task:
        queue.mark_completed(dequeued_task)
        print(f"   Task marked as completed")
    
    # Get stats
    stats = mock_redis.get_stats()
    print(f"3. Mock Redis stats: {stats}")
    
    print("✅ Mock Redis demo completed successfully!")
