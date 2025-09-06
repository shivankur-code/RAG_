.PHONY: help setup install run-terminal run-api test demo clean

# Default target
help:
	@echo "RAG System - Available commands:"
	@echo "  make setup      - Run complete setup (install dependencies, pull models)"
	@echo "  make install    - Install Python dependencies only"
	@echo "  make run-terminal - Run in terminal mode"
	@echo "  make run-api    - Run in API mode"
	@echo "  make test       - Run all tests"
	@echo "  make demo       - Run demo with sample data"
	@echo "  make clean      - Clean up generated files"

# Complete setup
setup:
	@echo "Running complete setup..."
	chmod +x setup.sh
	./setup.sh

# Install dependencies only
install:
	@echo "Installing Python dependencies..."
	pip install -r requirements.txt

# Run in terminal mode
run-terminal:
	@echo "Starting RAG system in terminal mode..."
	python main.py --mode terminal

# Run in API mode
run-api:
	@echo "Starting RAG system in API mode..."
	python main.py --mode api --port 8000

# Run tests
test:
	@echo "Running tests..."
	python -m pytest tests/ -v

# Run demo
demo:
	@echo "Running demo..."
	python demo.py

# Clean up
clean:
	@echo "Cleaning up..."
	rm -rf __pycache__ RAGs/__pycache__ tests/__pycache__
	rm -rf *.pyc RAGs/*.pyc tests/*.pyc
	rm -f rag_system.log
	rm -f rag_system.db
	rm -rf data/vectors
