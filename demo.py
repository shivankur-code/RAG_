#!/usr/bin/env python3
"""
Demo script to showcase the RAG system capabilities.
"""

import os
import time
import requests
import subprocess
from pathlib import Path

def create_sample_files():
    """Create sample files for testing"""
    print("Creating sample files...")
    
    # Create sample text files
    text_files = {
        "data/user_a/text/science.txt": """
Physics is the natural science that studies matter, its motion and behavior through space and time, 
and the related entities of energy and force. Physics is one of the most fundamental scientific 
disciplines, and its main goal is to understand how the universe behaves. The speed of light in 
vacuum is approximately 299,792,458 meters per second.
        """,
        "data/user_a/text/history.txt": """
The French Revolution was a period of far-reaching social and political upheaval in France 
and its colonies beginning in 1789. The Revolution overthrew the monarchy, established a republic, 
catalyzed violent periods of political turmoil, and finally culminated in a dictatorship under Napoleon.
Paris was the center of the revolutionary activity.
        """,
        "data/user_b/text/geography.txt": """
Mount Everest is Earth's highest mountain above sea level, located in the Mahalangur Himal 
sub-range of the Himalayas. The China–Nepal border runs across its summit point. 
Its elevation of 8,848.86 m was most recently established in 2020.
        """
    }
    
    for file_path, content in text_files.items():
        Path(file_path).parent.mkdir(parents=True, exist_ok=True)
        with open(file_path, 'w') as f:
            f.write(content.strip())
    
    print(f"Created {len(text_files)} sample text files")

def test_api():
    """Test the API endpoints"""
    base_url = "http://localhost:8000"
    
    print("\\nTesting API endpoints...")
    
    # Test health endpoint
    try:
        response = requests.get(f"{base_url}/health")
        print(f"Health check: {response.status_code} - {response.json()}")
    except requests.exceptions.ConnectionError:
        print("❌ API server is not running. Start it with: python main.py --mode api")
        return False
    
    # Wait for file processing
    print("Waiting for file processing...")
    time.sleep(5)
    
    # Test query endpoint
    test_queries = [
        {
            "query": "What is the speed of light?",
            "user_id": "user_a",
            "top_k": 3,
            "debug": True
        },
        {
            "query": "Tell me about the French Revolution",
            "user_id": "user_a",
            "top_k": 3,
            "debug": True
        },
        {
            "query": "How tall is Mount Everest?",
            "user_id": "user_b",
            "top_k": 3,
            "debug": True
        }
    ]
    
    for i, query_data in enumerate(test_queries, 1):
        print(f"\\nQuery {i}: {query_data['query']}")
        try:
            response = requests.post(f"{base_url}/ask", json=query_data)
            if response.status_code == 200:
                result = response.json()
                print(f"✅ Answer: {result.get('answer', 'No answer')[:100]}...")
                print(f"📚 Sources: {len(result.get('sources', []))} found")
            else:
                print(f"❌ Error: {response.status_code} - {response.text}")
        except Exception as e:
            print(f"❌ Request failed: {e}")
    
    return True

def test_terminal():
    """Test the terminal interface"""
    print("\\n" + "="*60)
    print("TERMINAL INTERFACE TEST")
    print("="*60)
    print("To test the terminal interface, run:")
    print("python main.py --mode terminal")
    print("")
    print("Then try these commands:")
    print("query user_a What is the speed of light?")
    print("query user_a Tell me about the French Revolution")
    print("query user_b How tall is Mount Everest?")
    print("stats user_a")
    print("quit")

def main():
    """Main demo function"""
    print("🚀 RAG System Demo")
    print("=" * 50)
    
    # Create sample files
    create_sample_files()
    
    # Check if API is running
    if test_api():
        print("\\n✅ API tests completed successfully!")
    else:
        print("\\n⚠️  API tests failed. Make sure to start the API server first.")
    
    # Show terminal test instructions
    test_terminal()
    
    print("\\n" + "="*60)
    print("Demo completed! Check the logs for processing details.")
    print("="*60)

if __name__ == "__main__":
    main()
