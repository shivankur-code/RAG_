# Vector Store Design Analysis

## Current Implementation

The current `VectorStore` class uses FAISS with per-user indexes and metadata alignment. Here's how it works:

### Metadata Alignment
- **Embedding-Metadata Correspondence**: Each embedding vector at index `i` in the FAISS index corresponds to `metadata[user_id][i]`
- **Atomic Operations**: When adding embeddings, both the FAISS index and metadata list are updated together
- **Persistence**: Both FAISS index and metadata are saved atomically to separate files

```python
# Current alignment pattern
self.indexes[user_id].add(embeddings)  # Adds to FAISS at indices n, n+1, n+2...
self.metadata[user_id].extend(chunk_metadata)  # Appends metadata at same positions
```

### Chunk Metadata Structure
Each chunk metadata contains:
- `chunk_id`: Database primary key
- `file_id`: Reference to source file
- `user_id`: User identifier
- `file_path`: Original file path
- `file_type`: 'text' or 'image'
- `content`: Actual chunk content
- `chunk_index`: Position within file
- `start_char`/`end_char`: Character boundaries

## Scaling Strategy for Millions of Users

### Current Limitations
1. **Memory Constraints**: Loading all user indexes into memory doesn't scale
2. **File I/O Bottlenecks**: Individual .faiss/.pkl files per user create filesystem overhead
3. **Search Performance**: Linear user lookup and individual index searches

### Proposed Scaling Solutions

#### 1. Hierarchical Sharding Strategy
```
/vectors/
├── shard_000/
│   ├── users_00000-09999/
│   │   ├── batch_0000.faiss (users 0-99)
│   │   ├── batch_0000_metadata.pkl
│   │   └── batch_0001.faiss (users 100-199)
│   └── index_map.json (user_id -> batch mapping)
├── shard_001/
│   └── users_10000-19999/
└── shard_002/
    └── users_20000-29999/
```

#### 2. Distributed Vector Database
Replace FAISS with a distributed vector database:
- **Pinecone**: Managed vector database with automatic scaling
- **Weaviate**: Open-source with clustering support
- **Qdrant**: Rust-based with horizontal scaling
- **Milvus**: Purpose-built for large-scale vector search

#### 3. Hybrid Approach: Hot/Cold Storage
```python
class ScalableVectorStore:
    def __init__(self):
        self.hot_cache = {}  # Recently accessed users (LRU)
        self.cold_storage = ColdVectorStorage()  # S3/distributed storage
        self.shard_manager = ShardManager()
        
    def search(self, user_id: str, query_embedding: np.ndarray, top_k: int):
        # Check hot cache first
        if user_id in self.hot_cache:
            return self._search_hot(user_id, query_embedding, top_k)
        
        # Load from cold storage
        shard_id = self.shard_manager.get_shard(user_id)
        user_index = self.cold_storage.load_user_index(shard_id, user_id)
        
        # Cache for future use
        self.hot_cache[user_id] = user_index
        return self._search_index(user_index, query_embedding, top_k)
```

## Failure Handling Strategy

### Current Vulnerabilities
1. **Partial Writes**: FAISS and metadata files could become inconsistent
2. **Corrupted Files**: No validation or recovery mechanisms
3. **Bad Input Data**: No quarantine system for problematic files

### Proposed Robust Failure Handling

#### 1. Atomic Operations with Write-Ahead Logging
```python
class RobustVectorStore:
    def add_embeddings(self, user_id: str, embeddings: np.ndarray, chunk_metadata: List[Dict]):
        transaction_id = self._begin_transaction(user_id)
        try:
            # Write-ahead log
            self._log_operation(transaction_id, 'add_embeddings', {
                'user_id': user_id,
                'embedding_count': len(embeddings),
                'metadata_count': len(chunk_metadata)
            })
            
            # Perform operation
            self._add_embeddings_atomic(user_id, embeddings, chunk_metadata)
            
            # Commit transaction
            self._commit_transaction(transaction_id)
            
        except Exception as e:
            # Rollback on failure
            self._rollback_transaction(transaction_id)
            raise
```

#### 2. File Validation and Quarantine System
```python
class FileQuarantineManager:
    def __init__(self, quarantine_dir: str):
        self.quarantine_dir = Path(quarantine_dir)
        self.quarantine_log = {}
        
    def validate_file(self, file_path: str) -> Dict[str, Any]:
        """Validate file before processing"""
        validation_result = {
            'is_valid': True,
            'errors': [],
            'warnings': []
        }
        
        try:
            # Size checks
            file_size = os.path.getsize(file_path)
            if file_size > MAX_FILE_SIZE:
                validation_result['is_valid'] = False
                validation_result['errors'].append(f"File too large: {file_size} bytes")
            
            # Content validation
            if file_path.endswith(('.txt', '.md')):
                self._validate_text_file(file_path, validation_result)
            elif file_path.endswith(('.jpg', '.png')):
                self._validate_image_file(file_path, validation_result)
                
        except Exception as e:
            validation_result['is_valid'] = False
            validation_result['errors'].append(f"Validation error: {str(e)}")
            
        return validation_result
    
    def quarantine_file(self, file_path: str, reason: str):
        """Move problematic file to quarantine"""
        quarantine_path = self.quarantine_dir / f"quarantined_{os.path.basename(file_path)}"
        shutil.move(file_path, quarantine_path)
        
        self.quarantine_log[file_path] = {
            'quarantined_at': datetime.utcnow().isoformat(),
            'reason': reason,
            'quarantine_path': str(quarantine_path)
        }
        
        logger.warning(f"File quarantined: {file_path} -> {quarantine_path}, reason: {reason}")
```

#### 3. Health Checks and Auto-Recovery
```python
class VectorStoreHealthManager:
    def __init__(self, vector_store: VectorStore):
        self.vector_store = vector_store
        
    def health_check(self, user_id: str) -> Dict[str, Any]:
        """Comprehensive health check for user's vector data"""
        health_report = {
            'user_id': user_id,
            'status': 'healthy',
            'issues': [],
            'stats': {}
        }
        
        try:
            # Load user data
            self.vector_store.load_user_index(user_id)
            
            # Check alignment
            index_count = self.vector_store.indexes[user_id].ntotal
            metadata_count = len(self.vector_store.metadata[user_id])
            
            if index_count != metadata_count:
                health_report['status'] = 'misaligned'
                health_report['issues'].append(
                    f"Index-metadata mismatch: {index_count} embeddings vs {metadata_count} metadata"
                )
            
            # Check for corruption
            try:
                # Test search operation
                dummy_query = np.random.rand(1, self.vector_store.dimension).astype(np.float32)
                self.vector_store.search(user_id, dummy_query, 1)
            except Exception as e:
                health_report['status'] = 'corrupted'
                health_report['issues'].append(f"Search test failed: {str(e)}")
            
            health_report['stats'] = self.vector_store.get_user_stats(user_id)
            
        except Exception as e:
            health_report['status'] = 'error'
            health_report['issues'].append(f"Health check failed: {str(e)}")
            
        return health_report
    
    def auto_recover(self, user_id: str) -> bool:
        """Attempt automatic recovery for corrupted user data"""
        try:
            health = self.health_check(user_id)
            
            if health['status'] == 'misaligned':
                return self._fix_alignment(user_id)
            elif health['status'] == 'corrupted':
                return self._rebuild_from_source(user_id)
                
        except Exception as e:
            logger.error(f"Auto-recovery failed for user {user_id}: {str(e)}")
            return False
        
        return True
```

## Implementation Roadmap

### Phase 1: Immediate Improvements (1-2 weeks)
1. **Add Validation Layer**: Implement file validation and quarantine system
2. **Atomic Operations**: Add transaction logging for vector operations
3. **Health Checks**: Implement basic health monitoring

### Phase 2: Scaling Foundation (2-4 weeks)
1. **Sharding Strategy**: Implement hierarchical sharding for user indexes
2. **Hot/Cold Storage**: Add LRU cache and cold storage system
3. **Batch Operations**: Optimize for bulk embedding additions

### Phase 3: Production Scale (1-2 months)
1. **Distributed Backend**: Migrate to distributed vector database
2. **Auto-scaling**: Implement dynamic shard management
3. **Advanced Recovery**: Full automatic recovery and backup systems

### Phase 4: Enterprise Features (2-3 months)
1. **Multi-tenancy**: Isolated environments for enterprise customers
2. **Analytics**: Advanced usage analytics and optimization
3. **Global Distribution**: Geographic distribution for latency optimization

## Monitoring and Observability

### Key Metrics to Track
- **Performance**: Search latency, embedding addition time
- **Storage**: Disk usage per user, total storage growth
- **Health**: Corruption detection, alignment violations
- **Usage**: Active users, search frequency, data growth rates

### Alerting Strategy
- **Critical**: Data corruption, alignment violations
- **Warning**: High latency, storage approaching limits
- **Info**: Normal growth patterns, successful recoveries
