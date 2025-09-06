# RAG System Testing Guide

## Prerequisites

1. **Install SQLite** (for database inspection):
   ```bash
   # On macOS
   brew install sqlite
   
   # On Ubuntu/Debian
   sudo apt-get install sqlite3
   ```

2. **Start Ollama** (required for the system to work):
   ```bash
   ollama serve
   ```

3. **Pull required models** (in another terminal):
   ```bash
   ollama pull llama3.1:8b
   ollama pull llava:latest
   ollama pull nomic-embed-text
   ```

## Running with Debug Logging

To see extensive debug information including file names, line numbers, and detailed processing steps:

```bash
# Run with debug logging
python main.py --log-level DEBUG

# Or run API mode with debug logging
python main.py --mode api --log-level DEBUG --port 8000
```

**Debug logs will show:**
- File processing pipeline steps
- Queue operations
- Database interactions
- Embedding generation
- Vector store operations
- File watcher events
- Worker thread activities

## End-to-End Testing Steps

### 1. Start the System

```bash
# Terminal mode with debug logging
python main.py --log-level DEBUG

# OR API mode with debug logging
python main.py --mode api --log-level DEBUG --port 8000
```

### 2. Prepare Test Files

Create test files in the appropriate directories:

```bash
# Create user directories if they don't exist
mkdir -p data/user_d/text
mkdir -p data/user_d/images

# Create a test text file
echo "This is a test document about artificial intelligence. AI is transforming how we work and live." > data/user_d/text/test_ai.txt

# Copy an image file (you'll need to provide your own)
cp /path/to/your/image.jpg data/user_d/images/test_image.jpg
```

### 3. What Happens When You Upload a File

When you drop a file into `data/user_d/text/` or `data/user_d/images/`, here's the complete flow:

#### Step 1: File Detection
```
DEBUG - file_watcher.py:XX - File creation event: data/user_d/text/test_ai.txt
DEBUG - file_watcher.py:XX - File is valid, extracting user ID
DEBUG - file_watcher.py:XX - Found user ID: user_d
INFO  - file_watcher.py:XX - New file detected: data/user_d/text/test_ai.txt for user user_d
DEBUG - file_watcher.py:XX - Adding to processing queue
```

#### Step 2: Queue Processing
```
DEBUG - pipeline.py:XX - worker-XXXXX: Got task - user_id=user_d, file_path=data/user_d/text/test_ai.txt
INFO  - pipeline.py:XX - worker-XXXXX: Processing file data/user_d/text/test_ai.txt for user user_d
```

#### Step 3: File Processing
```
DEBUG - pipeline.py:XX - Starting file processing - user_id=user_d, file_path=data/user_d/text/test_ai.txt
DEBUG - pipeline.py:XX - Calculating hash for file
DEBUG - pipeline.py:XX - File hash calculated: abc123...
DEBUG - pipeline.py:XX - Checking if file already processed in database
DEBUG - pipeline.py:XX - No existing file record found, creating new one
DEBUG - pipeline.py:XX - Determined file type: text
DEBUG - pipeline.py:XX - Creating new processed file record
DEBUG - pipeline.py:XX - Created processed file record: id=abc123...
DEBUG - pipeline.py:XX - Updating file status to 'processing'
```

#### Step 4: Content Processing
```
DEBUG - pipeline.py:XX - Starting text processing for data/user_d/text/test_ai.txt
DEBUG - pipeline.py:XX - Using text processor
DEBUG - pipeline.py:XX - Processing completed, got 2 chunks
```

#### Step 5: Database Storage
```
DEBUG - pipeline.py:XX - Saving 2 chunks to database
DEBUG - pipeline.py:XX - Chunks saved successfully
```

#### Step 6: Embedding Generation
```
DEBUG - pipeline.py:XX - Generating embeddings for 2 chunks
DEBUG - pipeline.py:XX - Generated 2 embeddings
```

#### Step 7: Vector Store
```
DEBUG - pipeline.py:XX - Preparing metadata for vector store
DEBUG - pipeline.py:XX - Adding 2 embeddings to vector store for user user_d
DEBUG - pipeline.py:XX - Embeddings added to vector store successfully
```

#### Step 8: Completion
```
DEBUG - pipeline.py:XX - Updating file status to 'completed'
INFO  - pipeline.py:XX - Successfully processed file data/user_d/text/test_ai.txt for user user_d
DEBUG - pipeline.py:XX - File processing completed successfully: 2 chunks, 2 embeddings
```

### 4. Database Inspection

Check what was stored in the database:

```bash
# Open the database
sqlite3 rag_system.db

# Check processed files
SELECT id, user_id, file_path, file_type, status, processed_at FROM processed_files WHERE user_id = 'user_d';

# Check chunks
SELECT id, file_id, user_id, content, chunk_index FROM chunks WHERE user_id = 'user_d' LIMIT 3;

# Check embeddings count
SELECT COUNT(*) as embedding_count FROM embeddings WHERE user_id = 'user_d';

# Exit
.quit
```

### 5. Query Testing (Terminal Mode)

If running in terminal mode, you can test queries:

```
> Enter your query: What is artificial intelligence?
```

**Expected logs:**
```
DEBUG - pipeline.py:XX - Processing query for user user_d: What is artificial intelligence?
DEBUG - pipeline.py:XX - Generating query embedding
DEBUG - pipeline.py:XX - Searching vector store
DEBUG - pipeline.py:XX - Found X relevant chunks
DEBUG - pipeline.py:XX - Generating context from top results
DEBUG - pipeline.py:XX - Sending prompt to Ollama
INFO  - pipeline.py:XX - Query processed for user user_d in 2.34s
```

### 6. Query Testing (API Mode)

If running in API mode, test with curl:

```bash
# Test query
curl -X POST "http://localhost:8000/query" \
     -H "Content-Type: application/json" \
     -d '{"user_id": "user_d", "query": "What is artificial intelligence?", "debug": true}'

# Check user stats
curl "http://localhost:8000/stats/user_d"
```

### 7. Stateless Pipeline Testing

The system now supports stateless processing for distributed environments:

**Debug logs for stateless processing:**
```
DEBUG - stateless_pipeline.py:XX - StatelessPipelineOrchestrator initialized
DEBUG - stateless_pipeline.py:XX - Registered processor: TextProcessingTaskProcessor
DEBUG - stateless_pipeline.py:XX - Creating processing task: user_d_abc123_1234567890, type: text_processing
DEBUG - stateless_pipeline.py:XX - Starting pipeline processing for task: user_d_abc123_1234567890
DEBUG - stateless_pipeline.py:XX - Step 1: Content processing
DEBUG - stateless_pipeline.py:XX - Step 2: Embedding generation
DEBUG - stateless_pipeline.py:XX - Step 3: Persistence
```

## Troubleshooting

### Common Issues and Log Messages

1. **Ollama not running:**
   ```
   ERROR - pipeline.py:XX - Ollama health check failed - Ollama is not running
   ```
   Solution: Start Ollama with `ollama serve`

2. **File not found:**
   ```
   ERROR - pipeline.py:XX - File not found: /path/to/file
   ```
   Solution: Check file path and permissions

3. **Queue timeout:**
   ```
   DEBUG - pipeline.py:XX - worker-XXXXX: Queue timeout or error
   ```
   This is normal when no files are being processed

4. **Database locked:**
   ```
   ERROR - models.py:XX - Database is locked
   ```
   Solution: Ensure only one instance is running

### Log File Location

All logs are written to `rag_system.log` in the current directory. You can monitor it in real-time:

```bash
# Monitor logs in real-time
tail -f rag_system.log

# Search for specific events
grep "Successfully processed" rag_system.log
grep "ERROR" rag_system.log
```

## Performance Monitoring

Watch the debug logs to monitor:
- Processing times per file
- Queue sizes
- Worker thread activity
- Database operation timing
- Embedding generation speed

Example timing logs:
```
DEBUG - pipeline.py:XX - Completed processing test_ai.txt in 3.45s
DEBUG - pipeline.py:XX - Generated 2 embeddings in 1.23s
DEBUG - pipeline.py:XX - Query processed in 2.11s
```

## Testing Different File Types

1. **Text files (.txt):**
   - Upload to `data/user_d/text/`
   - Watch for text processing logs

2. **Image files (.jpg, .png, .jpeg):**
   - Upload to `data/user_d/images/`
   - Watch for image processing logs

3. **Multiple files:**
   - Upload several files quickly
   - Watch worker distribution in logs

## Advanced Testing

### Test Error Conditions

1. **Upload invalid file:**
   ```bash
   touch data/user_d/text/test.invalid
   # Should see: "File not valid for processing"
   ```

2. **Upload large file:**
   ```bash
   # Create a large text file
   python -c "print('Large content ' * 10000)" > data/user_d/text/large.txt
   # Watch processing time and chunk count
   ```

3. **Corrupted file:**
   ```bash
   echo -e "\x00\x01\x02" > data/user_d/text/corrupted.txt
   # Should see error handling logs
   ```

This comprehensive testing approach will help you understand exactly how the RAG system processes files from upload to query response.
