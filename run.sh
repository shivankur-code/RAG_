#!/bin/bash

# Quick run script for RAG System

echo "🚀 RAG System Quick Start"
echo "========================="

# Check if virtual environment exists
if [ ! -d "venv" ]; then
    echo "Setting up virtual environment..."
    python3 -m venv venv
fi

# Activate virtual environment
source venv/bin/activate

# Install dependencies if requirements.txt is newer than last install
if [ ! -f ".last_install" ] || [ "requirements.txt" -nt ".last_install" ]; then
    echo "Installing dependencies..."
    pip install -r requirements.txt
    touch .last_install
fi

# Check if Ollama is running
if ! curl -s http://localhost:11434/api/tags >/dev/null 2>&1; then
    echo "⚠️  Ollama is not running. Please start it with: ollama serve"
    echo "Also make sure you have the required models:"
    echo "  ollama pull llama2"
    echo "  ollama pull llava"
    exit 1
fi

# Create data directories
mkdir -p data/user_a/{text,images}
mkdir -p data/user_b/{text,images}
mkdir -p data/user_c/{text,images}
mkdir -p data/user_d/{text,images}
mkdir -p data/user_e/{text,images}

# Run the system
echo "Starting RAG System..."
python main.py "$@"
