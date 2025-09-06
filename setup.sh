#!/bin/bash

# RAG System Setup Script
echo "Setting up RAG System..."

# Create virtual environment
echo "Creating virtual environment..."
python3 -m venv venv
source venv/bin/activate

# Install Python dependencies
echo "Installing Python dependencies..."
pip install --upgrade pip
pip install -r requirements.txt

# Install Ollama (if not already installed)
echo "Checking Ollama installation..."
if ! command -v ollama &> /dev/null; then
    echo "Installing Ollama..."
    curl -fsSL https://ollama.ai/install.sh | sh
else
    echo "Ollama is already installed."
fi

# Pull required Ollama models
echo "Pulling Ollama models..."
ollama pull llama2
ollama pull llava

# Create data directory structure
echo "Creating data directory structure..."
mkdir -p data/user_a/text
mkdir -p data/user_a/images
mkdir -p data/user_b/text
mkdir -p data/user_b/images
mkdir -p data/user_c/text
mkdir -p data/user_c/images
mkdir -p data/user_d/text
mkdir -p data/user_d/images
mkdir -p data/user_e/text
mkdir -p data/user_e/images

echo "Setup complete!"
echo ""
echo "To run the system:"
echo "1. Terminal mode: python main.py --mode terminal"
echo "2. API mode: python main.py --mode api --port 8000"
echo ""
echo "Make sure Ollama is running: ollama serve"
