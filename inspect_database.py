#!/usr/bin/env python3
"""
Simple Python script to inspect the RAG system database.
No additional dependencies required - uses built-in sqlite3.
"""

import sqlite3
import os
import sys
from datetime import datetime


def check_database_exists(db_path="rag_system.db"):
    """Check if database file exists"""
    if not os.path.exists(db_path):
        print(f"❌ Database file '{db_path}' not found.")
        print("Make sure you're in the RAG project directory and have run the system at least once.")
        return False
    return True


def get_database_info(db_path="rag_system.db"):
    """Get basic database information"""
    conn = sqlite3.connect(db_path)
    cursor = conn.cursor()
    
    # Get file size
    file_size = os.path.getsize(db_path) / (1024 * 1024)  # MB
    
    # Get table names
    cursor.execute("SELECT name FROM sqlite_master WHERE type='table' ORDER BY name")
    tables = [row[0] for row in cursor.fetchall()]
    
    conn.close()
    
    return file_size, tables


def show_processed_files(db_path="rag_system.db", limit=10):
    """Show processed files"""
    conn = sqlite3.connect(db_path)
    cursor = conn.cursor()
    
    print(f"\n📁 PROCESSED FILES (Last {limit}):")
    print("-" * 80)
    
    cursor.execute("""
        SELECT user_id, file_path, file_type, status, processed_at, error_message
        FROM processed_files 
        ORDER BY processed_at DESC 
        LIMIT ?
    """, (limit,))
    
    rows = cursor.fetchall()
    if not rows:
        print("No processed files found.")
    else:
        for row in rows:
            user_id, file_path, file_type, status, processed_at, error_message = row
            # Format file path to show last 40 characters
            short_path = file_path[-40:] if len(file_path) > 40 else file_path
            error_info = f" (Error: {error_message[:30]}...)" if error_message else ""
            
            print(f"User: {user_id:<8} | Type: {file_type:<5} | Status: {status:<10} | {short_path}{error_info}")
    
    conn.close()


def show_chunk_stats(db_path="rag_system.db"):
    """Show chunk statistics"""
    conn = sqlite3.connect(db_path)
    cursor = conn.cursor()
    
    print("\n📊 CHUNK STATISTICS:")
    print("-" * 60)
    
    cursor.execute("""
        SELECT 
            pf.user_id,
            pf.file_type,
            COUNT(*) as chunk_count,
            AVG(LENGTH(c.content)) as avg_chunk_size
        FROM processed_files pf
        JOIN chunks c ON pf.id = c.file_id
        GROUP BY pf.user_id, pf.file_type
        ORDER BY pf.user_id, pf.file_type
    """)
    
    rows = cursor.fetchall()
    if not rows:
        print("No chunks found.")
    else:
        for row in rows:
            user_id, file_type, chunk_count, avg_chunk_size = row
            print(f"User: {user_id:<8} | Type: {file_type:<5} | Chunks: {chunk_count:<6} | Avg Size: {avg_chunk_size:.0f} chars")
    
    conn.close()


def show_embedding_stats(db_path="rag_system.db"):
    """Show embedding statistics"""
    conn = sqlite3.connect(db_path)
    cursor = conn.cursor()
    
    print("\n🔢 EMBEDDING STATISTICS:")
    print("-" * 40)
    
    cursor.execute("""
        SELECT user_id, COUNT(*) as embedding_count
        FROM embeddings 
        GROUP BY user_id
        ORDER BY user_id
    """)
    
    rows = cursor.fetchall()
    if not rows:
        print("No embeddings found.")
    else:
        for row in rows:
            user_id, embedding_count = row
            print(f"User: {user_id:<8} | Embeddings: {embedding_count}")
    
    conn.close()


def show_sample_chunks(db_path="rag_system.db", limit=3):
    """Show sample chunks"""
    conn = sqlite3.connect(db_path)
    cursor = conn.cursor()
    
    print(f"\n📝 SAMPLE CHUNKS (First {limit}):")
    print("-" * 80)
    
    cursor.execute("""
        SELECT c.user_id, c.content, c.chunk_index, pf.file_path
        FROM chunks c
        JOIN processed_files pf ON c.file_id = pf.id
        ORDER BY c.id
        LIMIT ?
    """, (limit,))
    
    rows = cursor.fetchall()
    if not rows:
        print("No chunks found.")
    else:
        for i, row in enumerate(rows, 1):
            user_id, content, chunk_index, file_path = row
            short_path = os.path.basename(file_path)
            content_preview = content[:100] + "..." if len(content) > 100 else content
            print(f"{i}. User: {user_id} | File: {short_path} | Chunk #{chunk_index}")
            print(f"   Content: {content_preview}")
            print()
    
    conn.close()


def interactive_query(db_path="rag_system.db"):
    """Interactive SQL query interface"""
    conn = sqlite3.connect(db_path)
    cursor = conn.cursor()
    
    print("\n🔍 Interactive Query Mode")
    print("Type SQL queries or commands:")
    print("  - SQL: SELECT * FROM processed_files LIMIT 5;")
    print("  - Help: .help")
    print("  - Exit: .quit or exit")
    print()
    
    while True:
        try:
            query = input("SQL> ").strip()
            
            if query.lower() in ['.quit', 'exit', '.exit']:
                break
            elif query.lower() == '.help':
                print("Available tables: processed_files, chunks, embeddings")
                print("Example queries:")
                print("  SELECT * FROM processed_files;")
                print("  SELECT user_id, COUNT(*) FROM chunks GROUP BY user_id;")
                print("  SELECT * FROM embeddings LIMIT 5;")
                continue
            elif query.lower() == '.tables':
                cursor.execute("SELECT name FROM sqlite_master WHERE type='table'")
                tables = cursor.fetchall()
                print("Tables:", [table[0] for table in tables])
                continue
            elif not query:
                continue
            
            cursor.execute(query)
            
            if query.upper().startswith('SELECT'):
                rows = cursor.fetchall()
                if rows:
                    # Get column names
                    columns = [description[0] for description in cursor.description]
                    print(" | ".join(columns))
                    print("-" * (len(" | ".join(columns))))
                    
                    for row in rows:
                        print(" | ".join(str(item) for item in row))
                else:
                    print("No results found.")
            else:
                conn.commit()
                print(f"Query executed. {cursor.rowcount} rows affected.")
                
        except sqlite3.Error as e:
            print(f"SQL Error: {e}")
        except KeyboardInterrupt:
            print("\nExiting...")
            break
        except EOFError:
            break
    
    conn.close()


def main():
    """Main function"""
    db_path = "rag_system.db"
    
    print("🔍 RAG System Database Inspector")
    print("=" * 40)
    
    if not check_database_exists(db_path):
        sys.exit(1)
    
    # Get basic info
    file_size, tables = get_database_info(db_path)
    print(f"📊 Database: {db_path}")
    print(f"📁 Size: {file_size:.2f} MB")
    print(f"📋 Tables: {', '.join(tables)}")
    
    # Show statistics
    show_processed_files(db_path)
    show_chunk_stats(db_path)
    show_embedding_stats(db_path)
    show_sample_chunks(db_path)
    
    # Interactive mode
    while True:
        print("\n" + "=" * 40)
        print("Options:")
        print("1. Refresh statistics")
        print("2. Interactive SQL query")
        print("3. Exit")
        
        choice = input("\nEnter your choice (1-3): ").strip()
        
        if choice == '1':
            show_processed_files(db_path)
            show_chunk_stats(db_path)
            show_embedding_stats(db_path)
        elif choice == '2':
            interactive_query(db_path)
        elif choice == '3':
            print("Goodbye!")
            break
        else:
            print("Invalid choice. Please enter 1-3.")


if __name__ == "__main__":
    main()
