#!/bin/bash

# Redis Setup Script for RAG System
# This script installs Redis and verifies the distributed pipeline functionality

set -e

# Colors for output
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
BLUE='\033[0;34m'
NC='\033[0m' # No Color

# Function to print colored output
print_status() {
    echo -e "${GREEN}[INFO]${NC} $1"
}

print_warning() {
    echo -e "${YELLOW}[WARN]${NC} $1"
}

print_error() {
    echo -e "${RED}[ERROR]${NC} $1"
}

print_step() {
    echo -e "${BLUE}[STEP]${NC} $1"
}

# Check if Redis is already installed and running
check_redis_status() {
    print_step "Checking Redis status..."
    
    if command -v redis-cli >/dev/null 2>&1; then
        print_status "Redis CLI found"
        
        if redis-cli ping >/dev/null 2>&1; then
            print_status "Redis server is running"
            return 0
        else
            print_warning "Redis CLI found but server not running"
            return 1
        fi
    else
        print_warning "Redis not installed"
        return 1
    fi
}

# Install Redis based on OS
install_redis() {
    print_step "Installing Redis..."
    
    if [[ "$OSTYPE" == "darwin"* ]]; then
        # macOS
        if command -v brew >/dev/null 2>&1; then
            print_status "Installing Redis using Homebrew..."
            brew install redis
            print_status "Starting Redis service..."
            brew services start redis
        else
            print_error "Homebrew not found. Please install Homebrew first: https://brew.sh/"
            exit 1
        fi
    elif [[ "$OSTYPE" == "linux-gnu"* ]]; then
        # Linux
        if command -v apt-get >/dev/null 2>&1; then
            print_status "Installing Redis using apt..."
            sudo apt update
            sudo apt install -y redis-server
            sudo systemctl start redis-server
            sudo systemctl enable redis-server
        elif command -v yum >/dev/null 2>&1; then
            print_status "Installing Redis using yum..."
            sudo yum install -y redis
            sudo systemctl start redis
            sudo systemctl enable redis
        else
            print_error "Package manager not found. Please install Redis manually."
            exit 1
        fi
    else
        print_error "Unsupported OS. Please install Redis manually."
        exit 1
    fi
}

# Install Python Redis client
install_python_redis() {
    print_step "Installing Python Redis client..."
    
    if [[ -f "requirements.txt" ]]; then
        print_status "Installing all requirements including Redis..."
        pip install -r requirements.txt
    else
        print_status "Installing Redis Python client directly..."
        pip install redis==5.0.1
    fi
}

# Test Redis connection
test_redis_connection() {
    print_step "Testing Redis connection..."
    
    # Test with redis-cli
    if redis-cli ping | grep -q "PONG"; then
        print_status "Redis CLI test: ✅ PONG received"
    else
        print_error "Redis CLI test failed"
        return 1
    fi
    
    # Test with Python
    if python3 -c "import redis; r=redis.Redis(); print('Redis Python test:', '✅ Connected' if r.ping() else '❌ Failed')" 2>/dev/null; then
        print_status "Python Redis test: ✅ Connection successful"
    else
        print_error "Python Redis test failed"
        return 1
    fi
}

# Test distributed pipeline
test_distributed_pipeline() {
    print_step "Testing distributed pipeline integration..."
    
    if [[ -f "test_distributed_integration.py" ]]; then
        print_status "Running distributed pipeline test..."
        python3 test_distributed_integration.py
    else
        print_warning "Distributed integration test not found"
    fi
}

# Configure Redis for optimal performance
configure_redis() {
    print_step "Configuring Redis for RAG system..."
    
    # Set basic memory configuration
    redis-cli config set maxmemory 512mb
    redis-cli config set maxmemory-policy allkeys-lru
    
    print_status "Redis configured with:"
    print_status "  - Max memory: 512MB"
    print_status "  - Eviction policy: allkeys-lru"
}

# Display system status
show_status() {
    print_step "System Status Summary"
    echo
    echo "📊 Redis Server Status:"
    if redis-cli ping >/dev/null 2>&1; then
        echo "  ✅ Redis server: Running"
        echo "  📍 Host: localhost:6379"
        echo "  💾 Memory usage: $(redis-cli info memory | grep used_memory_human | cut -d: -f2)"
        echo "  🔢 Connected clients: $(redis-cli info clients | grep connected_clients | cut -d: -f2)"
    else
        echo "  ❌ Redis server: Not running"
    fi
    
    echo
    echo "🐍 Python Environment:"
    if python3 -c "import redis" 2>/dev/null; then
        echo "  ✅ Redis Python client: Installed"
        echo "  📦 Version: $(python3 -c "import redis; print(redis.__version__)" 2>/dev/null)"
    else
        echo "  ❌ Redis Python client: Not installed"
    fi
    
    echo
    echo "🚀 RAG System:"
    if [[ -f "distributed_stage_pipeline.py" ]]; then
        echo "  ✅ Distributed pipeline: Available"
    else
        echo "  ❌ Distributed pipeline: Not found"
    fi
    
    echo
    echo "📋 Quick Commands:"
    echo "  Monitor Redis: redis-cli monitor"
    echo "  Check queues: redis-cli keys 'rag:*'"
    echo "  Redis info: redis-cli info"
    echo "  Start RAG: python3 main.py --mode terminal"
}

# Main execution
main() {
    echo "🔧 Redis Setup for RAG Distributed Pipeline"
    echo "==========================================="
    echo
    
    # Check current status
    if check_redis_status; then
        print_status "Redis is already running!"
    else
        # Install Redis
        install_redis
        sleep 2
        
        # Verify installation
        if ! check_redis_status; then
            print_error "Redis installation failed"
            exit 1
        fi
    fi
    
    # Install Python client
    install_python_redis
    
    # Test connections
    test_redis_connection
    
    # Configure Redis
    configure_redis
    
    # Test distributed pipeline
    test_distributed_pipeline
    
    # Show final status
    echo
    show_status
    
    echo
    print_status "🎉 Redis setup complete! Your RAG system now supports distributed processing."
    echo
    print_status "Next steps:"
    echo "  1. Run: python3 main.py --mode terminal"
    echo "  2. Monitor logs: tail -f rag_system.log | grep -i redis"
    echo "  3. Check performance improvement with file processing"
    echo
}

# Run main function
main "$@"
