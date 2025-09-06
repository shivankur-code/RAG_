# SQLite Database Guide

## What is SQLite?

SQLite is a lightweight, serverless database engine that stores data in a single file. Your RAG system uses SQLite, which means:

- **No server required**: SQLite runs as part of your application
- **Single file database**: All data is stored in `rag_system.db`
- **No installation needed**: SQLite is built into Python

## Viewing the Database

### Option 1: Install SQLite Command Line Tool (Recommended)

```bash
# On macOS (using Homebrew)
brew install sqlite

# On Ubuntu/Debian
sudo apt-get install sqlite3

# On Windows
# Download from https://sqlite.org/download.html
```

### Option 2: Use DB Browser for SQLite (GUI Tool)

```bash
# On macOS
brew install --cask db-browser-for-sqlite

# Or download from: https://sqlitebrowser.org/
```

### Option 3: Use Python to interact with the database

Create a simple Python script to query your database:

```python
import sqlite3

# Connect to your database
conn = sqlite3.connect('rag_system.db')
cursor = conn.cursor()

# List all tables
cursor.execute("SELECT name FROM sqlite_master WHERE type='table';")
tables = cursor.fetchall()
print("Tables:", tables)

# View processed files
cursor.execute("SELECT * FROM processed_files LIMIT 5;")
files = cursor.fetchall()
print("Processed files:", files)

# View chunks
cursor.execute("SELECT * FROM chunks LIMIT 5;")
chunks = cursor.fetchall()
print("Chunks:", chunks)

conn.close()
```

## Database Commands

Once you have SQLite installed, you can interact with your database:

```bash
# Open the database
sqlite3 rag_system.db

# View all tables
.tables

# View table structure
.schema processed_files
.schema chunks
.schema embeddings

# Query data
SELECT * FROM processed_files;
SELECT * FROM chunks WHERE user_id = 'user_d';
SELECT COUNT(*) FROM embeddings;

# Exit SQLite
.quit
```

## Database Schema

Your RAG system has these tables:

1. **processed_files**: Tracks which files have been processed
2. **chunks**: Stores text chunks from processed files
3. **embeddings**: Stores vector embeddings for similarity search

The database is automatically created when you run the application for the first time.
