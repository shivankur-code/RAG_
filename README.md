# RAG System

A production-ready RAG (Retrieval-Augmented Generation) system for chatting with your drive files. The system supports both text files (.txt) and images (.png, .jpg) with automatic processing, embedding generation, and semantic search.

## Features

- **Multi-user Support**: Isolated processing and querying per user
- **File Type Support**: Text files (.txt) and images (.png, .jpg, .jpeg)
- **Automatic Processing**: File watching with automatic ingestion
- **Semantic Search**: Vector-based similarity search using FAISS
- **Local LLM Integration**: Uses Ollama for text generation and image description
- **Production Ready**: Horizontal scalability, error handling, persistence, and observability
- **Multiple Interfaces**: Terminal and REST API interfaces

## Architecture

```
┌─────────────────┐    ┌─────────────────┐    ┌─────────────────┐
│   File Watcher  │────│  RAG Pipeline   │────│  Vector Store   │
└─────────────────┘    └─────────────────┘    └─────────────────┘
         │                       │                       │
         ▼                       ▼                       ▼
┌─────────────────┐    ┌─────────────────┐    ┌─────────────────┐
│ Text/Image      │    │   Embeddings    │    │     FAISS       │
│ Processors      │    │    Service      │    │    Indexes      │
└─────────────────┘    └─────────────────┘    └─────────────────┘
         │                       │                       │
         ▼                       ▼                       ▼
┌─────────────────┐    ┌─────────────────┐    ┌─────────────────┐
│  Ollama Client  │    │   Database      │    │ Terminal/API    │
│  (LLM/Vision)   │    │   (SQLite)      │    │  Interfaces     │
└─────────────────┘    └─────────────────┘    └─────────────────┘
```

## Quick Start

### Prerequisites

- Python 3.8+
- Ollama installed and running

### Installation

1. **Clone and setup:**
   ```bash
   cd RAGs
   chmod +x setup.sh
   ./setup.sh
   ```

2. **Start Ollama server:**
   ```bash
   ollama serve
   ```

3. **Run the system:**
   
   **Terminal Mode:**
   ```bash
   python main.py --mode terminal
   ```
   
   **API Mode:**
   ```bash
   python main.py --mode api --port 8000
   ```

### Manual Installation

1. **Install dependencies:**
   ```bash
   # Install Ollama
   curl -fsSL https://ollama.ai/install.sh | sh
   
   # Install Python packages
   pip install -r requirements.txt
   
   # Pull Ollama models
   ollama pull llama2
   ollama pull llava
   ```

2. **Create directory structure:**
   ```bash
   mkdir -p data/user_a/{text,images}
   mkdir -p data/user_b/{text,images}
   mkdir -p data/user_c/{text,images}
   mkdir -p data/user_d/{text,images}
   mkdir -p data/user_e/{text,images}
   ```

## Usage

### Terminal Interface

```bash
python main.py --mode terminal

# Commands:
> query user_a What is the capital of France?
> stats user_a
> help
> quit
```

### API Interface

```bash
python main.py --mode api --port 8000
```

**Query endpoint:**
```bash
curl -X POST "http://localhost:8000/ask" \\
     -H "Content-Type: application/json" \\
     -d '{
       "query": "What is the capital of France?",
       "user_id": "user_a",
       "top_k": 5,
       "debug": true
     }'
```

**Health check:**
```bash
curl http://localhost:8000/health
```

### Adding Files

Simply copy files to the appropriate user directories:

```bash
# Text files
cp document.txt data/user_a/text/

# Images
cp image.png data/user_a/images/
```

The system will automatically detect and process new files.

## Configuration

Configuration can be set via environment variables (see `.env.example`) or command line arguments:

```bash
python main.py --mode api --port 8000 --log-level DEBUG --data-dir ./custom_data
```

### Key Configuration Options

- `RAG_BASE_DIR`: Base directory for user data (default: ./data)
- `RAG_DB_PATH`: SQLite database path (default: ./rag_system.db)
- `OLLAMA_BASE_URL`: Ollama server URL (default: http://localhost:11434)
- `OLLAMA_TEXT_MODEL`: Text generation model (default: llama2)
- `OLLAMA_VISION_MODEL`: Image description model (default: llava)
- `RAG_MAX_WORKERS`: Processing worker threads (default: 4)

## Testing

### Unit Tests

```bash
python -m pytest tests/unit/ -v
```

### Integration Tests

```bash
python -m pytest tests/integration/ -v
```

### Load Testing

```bash
python -m pytest tests/load/ -v
```

## Development

### Project Structure

```
RAGs/
├── __init__.py          # Package initialization
├── main.py              # Main entry point
├── config.py            # Configuration management
├── models.py            # Database models
├── utils.py             # Utility functions
├── ollama_client.py     # Ollama API client
├── text_processor.py    # Text processing
├── image_processor.py   # Image processing
├── embedding_service.py # Embedding generation
├── vector_store.py      # Vector storage (FAISS)
├── file_watcher.py      # File monitoring
├── pipeline.py          # Main processing pipeline
├── api.py               # FastAPI web interface
├── terminal.py          # Terminal interface
├── requirements.txt     # Python dependencies
├── setup.sh            # Setup script
├── .env.example        # Environment variables template
└── README.md           # This file
```

### Key Design Decisions

1. **Modular Architecture**: Each component is isolated and can be scaled independently
2. **User Isolation**: Complete separation of data and processing per user
3. **Idempotency**: File processing is idempotent based on file hashes
4. **Error Handling**: Graceful error handling with retry mechanisms
5. **Observability**: Comprehensive logging with structured metadata
6. **Persistence**: All data survives restarts using SQLite and FAISS indices

## Production Considerations

### Scaling Plan

1. **Horizontal Scaling**:
   - Separate file processing workers
   - Distributed vector stores (e.g., Pinecone, Weaviate)
   - Load balancer for API instances

2. **Database Scaling**:
   - PostgreSQL for metadata
   - Redis for caching
   - Separate embedding storage

3. **File Storage**:
   - S3/GCS for file storage
   - CDN for fast access
   - Distributed file processing

### Extending to Real Drive APIs

1. **Authentication**: OAuth2 integration for Google Drive/Dropbox
2. **Incremental Sync**: Webhook-based or polling-based file synchronization
3. **Rate Limiting**: Respect API rate limits with exponential backoff
4. **Delta Updates**: Only process changed files using API change tokens

### Performance Optimizations

- **Batch Processing**: Process multiple files in batches
- **Async Processing**: Use async/await for I/O operations
- **Caching**: Cache embeddings and frequently accessed data
- **Indexing**: Optimize database queries with proper indexing

## Monitoring and Observability

- **Logs**: Structured logging with user_id, file_id, and operation metadata
- **Metrics**: Processing times, success rates, error rates
- **Health Checks**: System health monitoring endpoints
- **Alerts**: Failed processing notifications

## License

This project is licensed under the MIT License.

## Contributing

1. Fork the repository
2. Create a feature branch
3. Add tests for new functionality
4. Submit a pull request

## Support

For issues and questions, please create an issue in the repository.
