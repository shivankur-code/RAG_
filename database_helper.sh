#!/bin/bash

# SQLite Installation and Database Inspection Script for RAG System

echo "=== RAG System Database Helper ==="
echo

# Check if SQLite is installed
check_sqlite() {
  if command -v sqlite3 &> /dev/null; then
    echo "✅ SQLite3 is already installed"
    sqlite3 --version
    return 0
  else
    echo "❌ SQLite3 is not installed"
    return 1
  fi
}

# Inspect the RAG database
inspect_database() {
  local db_file="rag_system.db"
  
  if [[ ! -f "$db_file" ]]; then
    echo "❌ Database file '$db_file' not found."
    echo "Make sure you're in the RAG project directory and have run the system at least once."
    return 1
  fi
  
  echo "🔍 Inspecting RAG System Database: $db_file"
  echo
  
  sqlite3 "$db_file" << 'EOF'
.headers on
.mode column

-- Show database file info
SELECT 'Database Size: ' || ROUND(page_count * page_size / 1024.0 / 1024.0, 2) || ' MB' as info FROM pragma_page_count(), pragma_page_size();

-- Show all tables
.print "📋 TABLES:"
SELECT name as "Table Name" FROM sqlite_master WHERE type='table' ORDER BY name;

-- Check if tables have data
.print "\n📊 TABLE ROW COUNTS:"
SELECT 'processed_files' as "Table", COUNT(*) as "Rows" FROM processed_files
UNION ALL
SELECT 'chunks' as "Table", COUNT(*) as "Rows" FROM chunks
UNION ALL
SELECT 'embeddings' as "Table", COUNT(*) as "Rows" FROM embeddings;

-- Show table schemas
.print "\n🏗️ TABLE SCHEMAS:"
.print "processed_files table:"
.schema processed_files
.print "\nchunks table:"
.schema chunks
.print "\nembeddings table:"
.schema embeddings

-- Show processed files (only if data exists)
.print "\n📁 PROCESSED FILES:"
SELECT COUNT(*) FROM processed_files;
.if "SELECT COUNT(*) FROM processed_files" > 0
SELECT 
  user_id as "User ID",
  SUBSTR(file_path, -30) as "File Path (last 30 chars)",
  file_type as "Type",
  status as "Status",
  datetime(processed_at) as "Processed At"
FROM processed_files 
ORDER BY processed_at DESC 
LIMIT 10;
.else
SELECT 'No processed files found' as "Message";
.endif

-- Show chunk statistics (only if data exists)
.print "\n📊 CHUNK STATISTICS:"
SELECT 
  CASE 
    WHEN COUNT(*) = 0 THEN 'No chunks found'
    ELSE 'Found ' || COUNT(*) || ' chunks'
  END as "Status"
FROM chunks;

-- If chunks exist, show statistics
SELECT 
  pf.user_id as "User ID",
  pf.file_type as "File Type",
  COUNT(*) as "Chunk Count",
  AVG(LENGTH(c.content)) as "Avg Chunk Size"
FROM processed_files pf
JOIN chunks c ON pf.id = c.file_id
GROUP BY pf.user_id, pf.file_type
ORDER BY pf.user_id, pf.file_type;

-- Show embedding statistics
.print "\n🔢 EMBEDDING STATISTICS:"
SELECT 
  CASE 
    WHEN COUNT(*) = 0 THEN 'No embeddings found'
    ELSE 'Found ' || COUNT(*) || ' embeddings'
  END as "Status"
FROM embeddings;

-- If embeddings exist, show statistics
SELECT 
  user_id as "User ID",
  COUNT(*) as "Embedding Count"
FROM embeddings 
GROUP BY user_id
ORDER BY user_id;

EOF

  # Check if database is truly empty
  local total_rows=$(sqlite3 "$db_file" "SELECT (SELECT COUNT(*) FROM processed_files) + (SELECT COUNT(*) FROM chunks) + (SELECT COUNT(*) FROM embeddings);")
  
  if [[ "$total_rows" == "0" ]]; then
    echo
    echo "⚠️  DATABASE IS EMPTY"
    echo "   This means your RAG system hasn't processed any files yet."
    echo "   To populate the database:"
    echo "   1. Make sure your RAG application is running"
    echo "   2. Upload and process some documents"
    echo "   3. Run this inspection again"
  fi
}

# Check database content quickly
check_database_content() {
  local db_file="rag_system.db"
  
  if [[ ! -f "$db_file" ]]; then
    echo "❌ Database file '$db_file' not found."
    return 1
  fi
  
  echo "🔍 Quick Database Content Check:"
  echo
  
  local processed_count=$(sqlite3 "$db_file" "SELECT COUNT(*) FROM processed_files;")
  local chunks_count=$(sqlite3 "$db_file" "SELECT COUNT(*) FROM chunks;")
  local embeddings_count=$(sqlite3 "$db_file" "SELECT COUNT(*) FROM embeddings;")
  
  echo "📄 Processed Files: $processed_count"
  echo "📝 Chunks: $chunks_count"
  echo "🔢 Embeddings: $embeddings_count"
  echo
  
  if [[ "$processed_count" == "0" && "$chunks_count" == "0" && "$embeddings_count" == "0" ]]; then
    echo "⚠️  Database is empty - no files have been processed yet."
  else
    echo "✅ Database contains data."
  fi
}

# Interactive database query
interactive_query() {
  local db_file="rag_system.db"
  
  if [[ ! -f "$db_file" ]]; then
    echo "❌ Database file '$db_file' not found."
    return 1
  fi
  
  echo "🔍 Opening interactive SQLite session..."
  echo "Useful commands:"
  echo "  .tables                          - Show all tables"
  echo "  .schema processed_files          - Show table structure"
  echo "  SELECT COUNT(*) FROM processed_files; - Count rows"
  echo "  SELECT * FROM processed_files;   - Show all processed files"
  echo "  SELECT * FROM chunks LIMIT 5;    - Show first 5 chunks"
  echo "  .quit                           - Exit"
  echo
  
  sqlite3 "$db_file"
}

# Main menu
show_menu() {
  echo "Choose an option:"
  echo "1. Check SQLite installation"
  echo "2. Quick database content check"
  echo "3. Full database inspection"
  echo "4. Interactive database query"
  echo "5. Exit"
  echo
}

# Main script
main() {
  while true; do
    show_menu
    read -p "Enter your choice (1-5): " choice
    
    case $choice in
      1)
        check_sqlite
        echo
        ;;
      2)
        check_database_content
        echo
        ;;
      3)
        inspect_database
        echo
        ;;
      4)
        interactive_query
        echo
        ;;
      5)
        echo "Goodbye!"
        exit 0
        ;;
      *)
        echo "Invalid choice. Please enter 1-5."
        echo
        ;;
    esac
  done
}

# Run the script
main
