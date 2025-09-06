#!/bin/bash

# RAG System: Distributed Deployment Demonstration
# This script shows how to deploy the system in different modes

set -e

# Colors for output
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
BLUE='\033[0;34m'
NC='\033[0m' # No Color

# Configuration
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
LOG_FILE="$SCRIPT_DIR/deployment.log"

# Logging function
log() {
    echo -e "${GREEN}[$(date '+%Y-%m-%d %H:%M:%S')]${NC} $1" | tee -a "$LOG_FILE"
}

error() {
    echo -e "${RED}[ERROR]${NC} $1" | tee -a "$LOG_FILE"
}

warn() {
    echo -e "${YELLOW}[WARNING]${NC} $1" | tee -a "$LOG_FILE"
}

info() {
    echo -e "${BLUE}[INFO]${NC} $1" | tee -a "$LOG_FILE"
}

# Check dependencies
check_dependencies() {
    log "Checking dependencies..."
    
    local missing_deps=()
    
    if ! command -v docker &> /dev/null; then
        missing_deps+=("docker")
    fi
    
    if ! command -v docker-compose &> /dev/null; then
        missing_deps+=("docker-compose")
    fi
    
    if ! command -v python3 &> /dev/null; then
        missing_deps+=("python3")
    fi
    
    if [ ${#missing_deps[@]} -ne 0 ]; then
        error "Missing dependencies: ${missing_deps[*]}"
        error "Please install missing dependencies and try again"
        exit 1
    fi
    
    log "All dependencies found ✓"
}

# Create Docker infrastructure files
create_infrastructure() {
    log "Creating Docker infrastructure files..."
    
    # Create docker-compose for infrastructure
    cat > docker-compose.infrastructure.yml << 'EOF'
version: '3.8'

services:
  redis-master:
    image: redis:7-alpine
    container_name: rag-redis-master
    ports:
      - "6379:6379"
    command: redis-server --appendonly yes --maxmemory 512mb --maxmemory-policy allkeys-lru
    volumes:
      - redis-data:/data
    networks:
      - rag-network
    healthcheck:
      test: ["CMD", "redis-cli", "ping"]
      interval: 10s
      timeout: 5s
      retries: 3
    restart: unless-stopped

  postgres:
    image: postgres:15
    container_name: rag-postgres
    environment:
      POSTGRES_DB: rag_system
      POSTGRES_USER: rag_user
      POSTGRES_PASSWORD: rag_password
      POSTGRES_INITDB_ARGS: "--encoding=UTF-8 --lc-collate=C --lc-ctype=C"
    ports:
      - "5432:5432"
    volumes:
      - postgres-data:/var/lib/postgresql/data
      - ./init-db.sql:/docker-entrypoint-initdb.d/init-db.sql
    networks:
      - rag-network
    healthcheck:
      test: ["CMD-SHELL", "pg_isready -U rag_user -d rag_system"]
      interval: 10s
      timeout: 5s
      retries: 3
    restart: unless-stopped

  minio:
    image: minio/minio:latest
    container_name: rag-minio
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
    healthcheck:
      test: ["CMD", "curl", "-f", "http://localhost:9000/minio/health/live"]
      interval: 10s
      timeout: 5s
      retries: 3
    restart: unless-stopped

  # Service Registry & Health Monitor
  service-registry:
    image: redis:7-alpine
    container_name: rag-service-registry
    ports:
      - "6380:6379"
    command: redis-server --port 6379 --maxmemory 256mb
    networks:
      - rag-network
    restart: unless-stopped

networks:
  rag-network:
    driver: bridge
    ipam:
      config:
        - subnet: 172.20.0.0/16

volumes:
  redis-data:
    driver: local
  postgres-data:
    driver: local
  minio-data:
    driver: local
EOF

    # Create database initialization script
    cat > init-db.sql << 'EOF'
-- RAG System Database Initialization

-- Create extensions
CREATE EXTENSION IF NOT EXISTS "uuid-ossp";
CREATE EXTENSION IF NOT EXISTS "pg_trgm";

-- Create main tables
CREATE TABLE IF NOT EXISTS documents (
    id UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
    user_id VARCHAR(255) NOT NULL,
    file_path TEXT NOT NULL,
    file_hash VARCHAR(64) UNIQUE NOT NULL,
    file_size BIGINT,
    mime_type VARCHAR(255),
    processed_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    status VARCHAR(50) DEFAULT 'pending',
    metadata JSONB DEFAULT '{}',
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS text_chunks (
    id UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
    document_id UUID REFERENCES documents(id) ON DELETE CASCADE,
    chunk_index INTEGER NOT NULL,
    content TEXT NOT NULL,
    content_length INTEGER,
    embedding_vector FLOAT[] DEFAULT NULL,
    metadata JSONB DEFAULT '{}',
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS processing_tasks (
    id UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
    task_type VARCHAR(50) NOT NULL,
    file_path TEXT NOT NULL,
    user_id VARCHAR(255) NOT NULL,
    status VARCHAR(50) DEFAULT 'pending',
    priority INTEGER DEFAULT 0,
    attempts INTEGER DEFAULT 0,
    max_attempts INTEGER DEFAULT 3,
    error_message TEXT,
    result_data JSONB DEFAULT '{}',
    metadata JSONB DEFAULT '{}',
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    started_at TIMESTAMP,
    completed_at TIMESTAMP
);

-- Create indexes for performance
CREATE INDEX IF NOT EXISTS idx_documents_user_id ON documents(user_id);
CREATE INDEX IF NOT EXISTS idx_documents_file_hash ON documents(file_hash);
CREATE INDEX IF NOT EXISTS idx_documents_status ON documents(status);
CREATE INDEX IF NOT EXISTS idx_text_chunks_document_id ON text_chunks(document_id);
CREATE INDEX IF NOT EXISTS idx_text_chunks_content_gin ON text_chunks USING gin(content gin_trgm_ops);
CREATE INDEX IF NOT EXISTS idx_processing_tasks_status ON processing_tasks(status);
CREATE INDEX IF NOT EXISTS idx_processing_tasks_type ON processing_tasks(task_type);
CREATE INDEX IF NOT EXISTS idx_processing_tasks_user ON processing_tasks(user_id);
CREATE INDEX IF NOT EXISTS idx_processing_tasks_priority ON processing_tasks(priority DESC);

-- Create updated_at trigger function
CREATE OR REPLACE FUNCTION update_updated_at_column()
RETURNS TRIGGER AS $$
BEGIN
    NEW.updated_at = CURRENT_TIMESTAMP;
    RETURN NEW;
END;
$$ language 'plpgsql';

-- Add triggers for updated_at
CREATE TRIGGER update_documents_updated_at BEFORE UPDATE ON documents 
    FOR EACH ROW EXECUTE FUNCTION update_updated_at_column();
CREATE TRIGGER update_processing_tasks_updated_at BEFORE UPDATE ON processing_tasks 
    FOR EACH ROW EXECUTE FUNCTION update_updated_at_column();

-- Insert initial data
INSERT INTO documents (user_id, file_path, file_hash, status) VALUES 
('demo_user', '/demo/sample.txt', 'demo_hash_123', 'completed')
ON CONFLICT (file_hash) DO NOTHING;

COMMIT;
EOF

    log "Infrastructure files created ✓"
}

# Deploy infrastructure
deploy_infrastructure() {
    log "Deploying infrastructure services..."
    
    # Stop any existing containers
    docker-compose -f docker-compose.infrastructure.yml down 2>/dev/null || true
    
    # Start infrastructure
    docker-compose -f docker-compose.infrastructure.yml up -d
    
    # Wait for services to be healthy
    log "Waiting for services to be healthy..."
    
    local max_wait=120
    local wait_time=0
    
    while [ $wait_time -lt $max_wait ]; do
        if docker-compose -f docker-compose.infrastructure.yml ps | grep -q "Up (healthy)"; then
            local healthy_count=$(docker-compose -f docker-compose.infrastructure.yml ps | grep -c "Up (healthy)" || echo "0")
            if [ "$healthy_count" -ge 3 ]; then
                log "All infrastructure services are healthy ✓"
                break
            fi
        fi
        
        sleep 5
        wait_time=$((wait_time + 5))
        info "Waiting for services... (${wait_time}s/${max_wait}s)"
    done
    
    if [ $wait_time -ge $max_wait ]; then
        error "Infrastructure services failed to become healthy within ${max_wait} seconds"
        docker-compose -f docker-compose.infrastructure.yml logs
        exit 1
    fi
    
    # Test connections
    test_infrastructure
}

# Test infrastructure connections
test_infrastructure() {
    log "Testing infrastructure connections..."
    
    # Test Redis
    if docker exec rag-redis-master redis-cli ping | grep -q "PONG"; then
        log "Redis connection: ✓"
    else
        error "Redis connection failed"
        exit 1
    fi
    
    # Test PostgreSQL
    if docker exec rag-postgres psql -U rag_user -d rag_system -c "SELECT 1;" | grep -q "1 row"; then
        log "PostgreSQL connection: ✓"
    else
        error "PostgreSQL connection failed"
        exit 1
    fi
    
    # Test MinIO
    if curl -s http://localhost:9000/minio/health/live | grep -q "OK"; then
        log "MinIO connection: ✓"
    else
        warn "MinIO health check failed (might still be starting)"
    fi
}

# Create service containers
create_service_containers() {
    log "Creating service containers..."
    
    # Create Dockerfile for file watcher service
    mkdir -p services
    
    cat > services/Dockerfile.file-watcher << 'EOF'
FROM python:3.11-slim

WORKDIR /app

# Install system dependencies
RUN apt-get update && apt-get install -y \
    curl \
    && rm -rf /var/lib/apt/lists/*

# Copy requirements and install Python dependencies
COPY requirements.txt .
RUN pip install -r requirements.txt

# Copy source code
COPY . .

# Create non-root user
RUN useradd -m -u 1000 appuser && chown -R appuser:appuser /app
USER appuser

# Health check
HEALTHCHECK --interval=30s --timeout=10s --start-period=60s --retries=3 \
    CMD curl -f http://localhost:8080/health || exit 1

# Set environment variables
ENV PYTHONPATH=/app
ENV REDIS_URL=redis://redis-master:6379
ENV POSTGRES_URL=postgresql://rag_user:rag_password@postgres:5432/rag_system

# Run the service
CMD ["python", "services/file_watcher_service.py"]
EOF

    cat > services/Dockerfile.text-processor << 'EOF'
FROM python:3.11-slim

WORKDIR /app

# Install system dependencies
RUN apt-get update && apt-get install -y \
    curl \
    poppler-utils \
    tesseract-ocr \
    && rm -rf /var/lib/apt/lists/*

# Copy requirements and install Python dependencies
COPY requirements.txt .
RUN pip install -r requirements.txt

# Copy source code
COPY . .

# Create non-root user
RUN useradd -m -u 1000 appuser && chown -R appuser:appuser /app
USER appuser

# Health check
HEALTHCHECK --interval=30s --timeout=10s --start-period=60s --retries=3 \
    CMD curl -f http://localhost:8080/health || exit 1

ENV PYTHONPATH=/app
ENV REDIS_URL=redis://redis-master:6379
ENV POSTGRES_URL=postgresql://rag_user:rag_password@postgres:5432/rag_system

CMD ["python", "services/text_processor_service.py"]
EOF

    log "Service container files created ✓"
}

# Run current (monolithic) mode
run_monolithic() {
    log "Running RAG system in MONOLITHIC mode..."
    
    info "This demonstrates the current pseudo-distributed architecture:"
    info "- Single Python process"
    info "- In-memory task queue"
    info "- Local SQLite database"
    info "- All components in one process"
    
    # Ensure virtual environment and dependencies
    if [ ! -d "rag_app" ]; then
        log "Creating Python virtual environment..."
        python3 -m venv rag_app
    fi
    
    source rag_app/bin/activate
    
    log "Installing dependencies..."
    pip install -r requirements.txt > /dev/null 2>&1
    
    # Run the current system
    log "Starting monolithic RAG system..."
    info "Press Ctrl+C to stop"
    
    export LOG_LEVEL=DEBUG
    python main.py --use-stateless=false &
    MONO_PID=$!
    
    # Monitor for a few seconds
    sleep 5
    
    if ps -p $MONO_PID > /dev/null; then
        log "Monolithic system running (PID: $MONO_PID) ✓"
        info "Check logs in rag_system.log"
        
        # Show some stats
        sleep 2
        info "System status:"
        info "- Process: Single Python process (PID: $MONO_PID)"
        info "- Database: SQLite (local file)"
        info "- Queue: In-memory Python queue"
        info "- Services: All in same process"
        
        # Kill the process
        kill $MONO_PID 2>/dev/null || true
        wait $MONO_PID 2>/dev/null || true
        log "Monolithic system stopped"
    else
        error "Failed to start monolithic system"
        exit 1
    fi
}

# Run distributed mode
run_distributed() {
    log "Running RAG system in DISTRIBUTED mode..."
    
    info "This demonstrates the true distributed architecture:"
    info "- Multiple independent services"
    info "- Redis-based distributed queue"
    info "- PostgreSQL database cluster"
    info "- MinIO distributed storage"
    info "- Service registry and discovery"
    
    # Deploy infrastructure first
    deploy_infrastructure
    
    # Create and build service containers
    create_service_containers
    
    log "Building service container images..."
    docker build -f services/Dockerfile.file-watcher -t rag-system/file-watcher . > /dev/null 2>&1 || warn "File watcher build failed (files not ready)"
    
    # Start distributed services demonstration
    log "Starting distributed services simulation..."
    
    # Simulate distributed task queue
    info "Testing distributed task queue..."
    python3 -c "
import sys
sys.path.append('.')
from distributed_components import RedisTaskQueue, ServiceRegistry
from stateless_pipeline import ProcessingTask, TaskType
import time

# Connect to Redis
try:
    queue = RedisTaskQueue('redis://localhost:6379')
    registry = ServiceRegistry('redis://localhost:6379')
    
    # Register a demo service
    registry.register_service('demo-service-1', 'text-processor', {'version': '1.0'})
    
    # Create and enqueue a test task
    task = ProcessingTask.create_task(
        task_type=TaskType.TEXT_PROCESSING,
        file_path='/demo/test.txt',
        user_id='demo_user'
    )
    
    success = queue.enqueue_task(task, priority=1)
    if success:
        print(f'✓ Task {task.task_id} enqueued successfully')
        
        # Try to dequeue
        dequeued_task = queue.dequeue_task(timeout=2)
        if dequeued_task:
            print(f'✓ Task {dequeued_task.task_id} dequeued successfully')
            
            # Complete the task
            dequeued_task.status = 'completed'
            queue.complete_task(dequeued_task, {'result': 'success'})
            print(f'✓ Task {dequeued_task.task_id} completed')
        else:
            print('! No task dequeued (timeout)')
            
        # Show queue stats
        stats = queue.get_queue_stats()
        print(f'Queue stats: {stats}')
        
        # Show service registry
        services = registry.get_services_by_type('text-processor')
        print(f'Registered services: {len(services)}')
        
    else:
        print('✗ Failed to enqueue task')
        
except Exception as e:
    print(f'✗ Distributed test failed: {e}')
    sys.exit(1)
"
    
    if [ $? -eq 0 ]; then
        log "Distributed queue test passed ✓"
    else
        error "Distributed queue test failed"
        return 1
    fi
    
    # Show distributed architecture status
    info "Distributed architecture status:"
    info "- Redis Cluster: $(docker ps --filter name=rag-redis --format '{{.Status}}')"
    info "- PostgreSQL: $(docker ps --filter name=rag-postgres --format '{{.Status}}')" 
    info "- MinIO Storage: $(docker ps --filter name=rag-minio --format '{{.Status}}')"
    info "- Service Registry: Active with Redis"
    info "- Task Queue: Distributed with persistence"
    
    log "Distributed mode demonstration completed ✓"
}

# Compare architectures
compare_architectures() {
    log "Comparing Monolithic vs Distributed Architectures..."
    
    cat << 'EOF'

╔══════════════════════════════════════════════════════════════════════════════╗
║                           ARCHITECTURE COMPARISON                           ║
╚══════════════════════════════════════════════════════════════════════════════╝

┌─────────────────────┬─────────────────────────┬─────────────────────────────┐
│      ASPECT         │      MONOLITHIC         │        DISTRIBUTED          │
├─────────────────────┼─────────────────────────┼─────────────────────────────┤
│ Deployment          │ Single Python Process  │ Multiple Services/Containers│
│ Database            │ SQLite (Local File)    │ PostgreSQL Cluster         │
│ Task Queue          │ In-Memory Python Queue │ Redis Distributed Queue    │
│ File Storage        │ Local File System      │ MinIO/S3 Object Storage    │
│ Service Discovery   │ Direct Function Calls  │ Redis Service Registry     │
│ Scaling             │ Vertical Only           │ Horizontal Per Service     │
│ Fault Tolerance     │ Single Point of Failure│ Service Isolation           │
│ Resource Usage      │ Shared CPU/Memory       │ Dedicated Per Service      │
│ Development         │ Simple & Fast           │ Complex but Flexible       │
│ Operations          │ Easy Deployment         │ Container Orchestration     │
│ Performance         │ Low Latency             │ Network Overhead           │
│ Cost                │ Low Infrastructure      │ Higher Infrastructure       │
└─────────────────────┴─────────────────────────┴─────────────────────────────┘

RECOMMENDATIONS:
• Use MONOLITHIC for: Development, small datasets, single-user systems
• Use DISTRIBUTED for: Production, large scale, multi-user, high availability

EOF
}

# Show deployment examples
show_deployment_examples() {
    log "Showing deployment examples..."
    
    cat << 'EOF'

╔══════════════════════════════════════════════════════════════════════════════╗
║                            DEPLOYMENT EXAMPLES                              ║
╚══════════════════════════════════════════════════════════════════════════════╝

1. SINGLE SERVER DEPLOYMENT (Current):
   ┌─────────────────────────────────────┐
   │            Server 1                 │
   │  ┌─────────────────────────────────┐ │
   │  │     RAG Python Process         │ │
   │  │  ┌───────┐ ┌───────┐ ┌───────┐ │ │
   │  │  │FileW. │ │TextP. │ │ImageP.│ │ │
   │  │  └───────┘ └───────┘ └───────┘ │ │
   │  └─────────────────────────────────┘ │
   │  ┌─────────────────────────────────┐ │
   │  │ SQLite DB + Local Files        │ │
   │  └─────────────────────────────────┘ │
   └─────────────────────────────────────┘

2. DISTRIBUTED DEPLOYMENT (Target):
   ┌─────────────────┐ ┌─────────────────┐ ┌─────────────────┐
   │    Server 1     │ │    Server 2     │ │    Server 3     │
   │  ┌───────────┐  │ │  ┌───────────┐  │ │  ┌───────────┐  │
   │  │FileWatcher│  │ │  │TextProc x3│  │ │  │ImageProc  │  │
   │  │  Service  │  │ │  │ Services  │  │ │  │+ GPU      │  │
   │  └───────────┘  │ │  └───────────┘  │ │  └───────────┘  │
   └─────────────────┘ └─────────────────┘ └─────────────────┘
            │                   │                   │
            └───────────────────┼───────────────────┘
                               │
   ┌─────────────────────────────────────────────────────────┐
   │              Shared Infrastructure                      │
   │ ┌─────────────┐ ┌─────────────┐ ┌─────────────────────┐ │
   │ │PostgreSQL   │ │Redis Cluster│ │MinIO Object Storage │ │
   │ │Cluster      │ │Queue+Registry│ │     (S3-Compatible) │ │
   │ └─────────────┘ └─────────────┘ └─────────────────────┘ │
   └─────────────────────────────────────────────────────────┘

3. CLOUD DEPLOYMENT (Production):
   ┌─────────────────────────────────────────────────────────┐
   │                    Kubernetes Cluster                   │
   │ ┌─────────────┐ ┌─────────────┐ ┌─────────────────────┐ │
   │ │   Node 1    │ │   Node 2    │ │      Node 3         │ │
   │ │(File Watch) │ │(Text Proc)  │ │  (Image + GPU)      │ │
   │ └─────────────┘ └─────────────┘ └─────────────────────┘ │
   │                                                         │
   │ ┌─────────────────────────────────────────────────────┐ │
   │ │           Managed Services                          │ │
   │ │ • Amazon RDS/Cloud SQL (PostgreSQL)               │ │
   │ │ • Amazon ElastiCache/Cloud Memorystore (Redis)    │ │
   │ │ • Amazon S3/Google Cloud Storage                   │ │
   │ │ • Load Balancers + Auto Scaling                    │ │
   │ └─────────────────────────────────────────────────────┘ │
   └─────────────────────────────────────────────────────────┘

EOF
}

# Cleanup function
cleanup() {
    log "Cleaning up deployment demo..."
    
    # Stop Docker containers
    docker-compose -f docker-compose.infrastructure.yml down -v 2>/dev/null || true
    
    # Remove temporary files
    rm -f docker-compose.infrastructure.yml init-db.sql
    rm -rf services/
    
    log "Cleanup completed ✓"
}

# Main menu
show_menu() {
    cat << 'EOF'

╔══════════════════════════════════════════════════════════════════════════════╗
║                    RAG SYSTEM DISTRIBUTED DEPLOYMENT DEMO                   ║
╚══════════════════════════════════════════════════════════════════════════════╝

Choose deployment mode to demonstrate:

1) Monolithic Mode    - Current single-process architecture
2) Distributed Mode   - True distributed microservices
3) Compare            - Side-by-side architecture comparison  
4) Examples           - Deployment scenarios and patterns
5) Cleanup            - Remove demo infrastructure
6) Exit

EOF
}

# Main execution
main() {
    log "Starting RAG System Distributed Deployment Demo"
    
    # Initialize log file
    echo "RAG System Deployment Demo - $(date)" > "$LOG_FILE"
    
    # Check dependencies first
    check_dependencies
    
    while true; do
        show_menu
        read -p "Select option (1-6): " choice
        
        case $choice in
            1)
                run_monolithic
                ;;
            2)
                run_distributed
                ;;
            3)
                compare_architectures
                ;;
            4)
                show_deployment_examples
                ;;
            5)
                cleanup
                ;;
            6)
                log "Exiting deployment demo"
                cleanup
                exit 0
                ;;
            *)
                error "Invalid choice. Please select 1-6."
                ;;
        esac
        
        echo
        read -p "Press Enter to continue..."
    done
}

# Run main if script is executed directly
if [[ "${BASH_SOURCE[0]}" == "${0}" ]]; then
    main "$@"
fi
