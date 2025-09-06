"""
Database models for the RAG system.
"""

from datetime import datetime
from sqlalchemy import create_engine, Column, String, Text, DateTime, Integer, Float, Boolean, JSON
from sqlalchemy.ext.declarative import declarative_base
from sqlalchemy.orm import sessionmaker, Session
from typing import Optional, List


Base = declarative_base()


class ProcessedFile(Base):
    __tablename__ = "processed_files"
    
    id = Column(String, primary_key=True)
    user_id = Column(String, nullable=False)
    file_path = Column(String, nullable=False)
    file_type = Column(String, nullable=False)  # 'text' or 'image'
    file_hash = Column(String, nullable=False)
    processed_at = Column(DateTime, default=datetime.utcnow)
    status = Column(String, default='pending')  # 'pending', 'processing', 'completed', 'failed'
    error_message = Column(Text, nullable=True)


class Chunk(Base):
    __tablename__ = "chunks"
    
    id = Column(String, primary_key=True)
    file_id = Column(String, nullable=False)
    user_id = Column(String, nullable=False)
    content = Column(Text, nullable=False)
    chunk_index = Column(Integer, nullable=False)
    start_char = Column(Integer, nullable=True)
    end_char = Column(Integer, nullable=True)
    chunk_metadata = Column("metadata", Text)  # JSON string



class Embedding(Base):
    __tablename__ = "embeddings"
    
    id = Column(String, primary_key=True)
    chunk_id = Column(String, nullable=False)
    user_id = Column(String, nullable=False)
    embedding_blob = Column(Text)  # Base64 encoded numpy array
    created_at = Column(DateTime, default=datetime.utcnow)


class Task(Base):
    """Task state management for finite state machine processing"""
    __tablename__ = "tasks"
    
    task_id = Column(String, primary_key=True)
    user_id = Column(String, nullable=False)
    file_path = Column(String, nullable=False)
    file_hash = Column(String, nullable=False)
    task_type = Column(String, nullable=False)  # 'text_processing' or 'image_processing'
    current_state = Column(String, nullable=False, default='pending')  # State machine state
    status = Column(String, nullable=False, default='pending')  # Overall task status
    created_at = Column(DateTime, default=datetime.utcnow)
    updated_at = Column(DateTime, default=datetime.utcnow, onupdate=datetime.utcnow)
    retry_count = Column(Integer, default=0)
    max_retries = Column(Integer, default=3)
    error_message = Column(Text, nullable=True)
    
    # Store intermediate results as JSON for each state
    content_result = Column(JSON, nullable=True)  # After content processing
    embeddings_result = Column(JSON, nullable=True)  # After embedding generation
    chunks_metadata = Column(JSON, nullable=True)  # Chunk metadata for vector store
    
    # Final processed file ID once created
    processed_file_id = Column(String, nullable=True)


class DatabaseManager:
    """Handle database operations"""
    
    def __init__(self, db_path: str):
        self.engine = create_engine(f"sqlite:///{db_path}")
        Base.metadata.create_all(self.engine)
        self.SessionLocal = sessionmaker(bind=self.engine)
    
    def get_session(self) -> Session:
        return self.SessionLocal()
    
    def get_processed_file(self, user_id: str, file_path: str) -> Optional[ProcessedFile]:
        """Get processed file record"""
        with self.get_session() as session:
            return session.query(ProcessedFile).filter(
                ProcessedFile.user_id == user_id,
                ProcessedFile.file_path == file_path
            ).first()
    
    def create_processed_file(self, user_id: str, file_path: str, file_type: str, file_hash: str) -> ProcessedFile:
        """Create new processed file record or return existing one (idempotent)"""
        from utils import generate_id
        file_id = generate_id(user_id, file_path)
        
        with self.get_session() as session:
            # First, try to get existing record
            existing_file = session.query(ProcessedFile).filter(
                ProcessedFile.id == file_id
            ).first()
            
            if existing_file:
                # Record already exists, return it
                return existing_file
            
            # Record doesn't exist, create new one
            processed_file = ProcessedFile(
                id=file_id,
                user_id=user_id,
                file_path=file_path,
                file_type=file_type,
                file_hash=file_hash
            )
            
            try:
                session.add(processed_file)
                session.commit()
                session.refresh(processed_file)
                return processed_file
            except Exception as e:
                # Handle race condition: another task might have created the record
                # between our check and insert attempt
                session.rollback()
                existing_file = session.query(ProcessedFile).filter(
                    ProcessedFile.id == file_id
                ).first()
                if existing_file:
                    return existing_file
                else:
                    # Re-raise if it's a different error
                    raise e
    
    def update_file_status(self, user_id: str, file_path: str, status: str, error_message: str = None):
      """Update file processing status for a specific user and file"""
      with self.get_session() as session:
        processed_file = session.query(ProcessedFile).filter(
          ProcessedFile.user_id == user_id,
          ProcessedFile.file_path == file_path
        ).first()
        if processed_file:
          processed_file.status = status
          processed_file.error_message = error_message
          session.commit()
    
    def save_chunks(self, file_id: str, user_id: str, chunks_data: List[dict]):
        """Save chunks to database (idempotent)"""
        import json
        from utils import generate_id
        
        with self.get_session() as session:
            # First, get all existing chunk IDs for this file
            existing_chunk_ids = set(
                chunk.id for chunk in session.query(Chunk.id).filter(
                    Chunk.file_id == file_id
                ).all()
            )
            
            # Only add chunks that don't already exist
            chunks_to_add = []
            for i, chunk_data in enumerate(chunks_data):
                chunk_id = generate_id(file_id, i)
                
                if chunk_id not in existing_chunk_ids:
                    chunk = Chunk(
                        id=chunk_id,
                        file_id=file_id,
                        user_id=user_id,
                        content=chunk_data['content'],
                        chunk_index=i,
                        start_char=chunk_data.get('start_char'),
                        end_char=chunk_data.get('end_char'),
                        metadata=json.dumps(chunk_data.get('metadata', {}))
                    )
                    chunks_to_add.append(chunk)
            
            # Add all new chunks at once
            if chunks_to_add:
                try:
                    session.add_all(chunks_to_add)
                    session.commit()
                except Exception as e:
                    # Handle race condition: another task might have added chunks
                    session.rollback()
                    # Just ignore the error if chunks already exist
                    pass
    
    def get_chunks(self, file_id: str) -> List[Chunk]:
        """Get all chunks for a file"""
        with self.get_session() as session:
            return session.query(Chunk).filter(Chunk.file_id == file_id).order_by(Chunk.chunk_index).all()
    
    # Task state management methods
    def create_task(self, task_id: str, user_id: str, file_path: str, file_hash: str, task_type: str) -> Task:
        """Create a new task record"""
        task = Task(
            task_id=task_id,
            user_id=user_id,
            file_path=file_path,
            file_hash=file_hash,
            task_type=task_type,
            current_state='pending',
            status='pending'
        )
        
        with self.get_session() as session:
            session.add(task)
            session.commit()
            session.refresh(task)
        
        return task
    
    def get_task(self, task_id: str) -> Optional[Task]:
        """Get task by ID"""
        with self.get_session() as session:
            return session.query(Task).filter(Task.task_id == task_id).first()
    
    def update_task_state(self, task_id: str, new_state: str, **kwargs) -> bool:
        """Update task state and any additional fields"""
        with self.get_session() as session:
            task = session.query(Task).filter(Task.task_id == task_id).first()
            if task:
                task.current_state = new_state
                task.updated_at = datetime.utcnow()
                
                # Update any additional fields provided
                for key, value in kwargs.items():
                    if hasattr(task, key):
                        setattr(task, key, value)
                
                session.commit()
                return True
            return False
    
    def update_task_result(self, task_id: str, result_type: str, result_data: dict) -> bool:
        """Update task with intermediate results"""
        with self.get_session() as session:
            task = session.query(Task).filter(Task.task_id == task_id).first()
            if task:
                if result_type == 'content':
                    task.content_result = result_data
                elif result_type == 'embeddings':
                    task.embeddings_result = result_data
                elif result_type == 'chunks_metadata':
                    task.chunks_metadata = result_data
                
                task.updated_at = datetime.utcnow()
                session.commit()
                return True
            return False
    
    def mark_task_failed(self, task_id: str, error_message: str) -> bool:
        """Mark task as failed with error message"""
        with self.get_session() as session:
            task = session.query(Task).filter(Task.task_id == task_id).first()
            if task:
                task.status = 'failed'
                task.error_message = error_message
                task.retry_count += 1
                task.updated_at = datetime.utcnow()
                session.commit()
                return True
            return False
    
    def mark_task_completed(self, task_id: str, processed_file_id: str = None) -> bool:
        """Mark task as completed"""
        with self.get_session() as session:
            task = session.query(Task).filter(Task.task_id == task_id).first()
            if task:
                task.status = 'completed'
                task.current_state = 'completed'
                if processed_file_id:
                    task.processed_file_id = processed_file_id
                task.updated_at = datetime.utcnow()
                session.commit()
                return True
            return False
    
    def get_pending_tasks(self, task_type: str = None) -> List[Task]:
        """Get all pending tasks, optionally filtered by type"""
        with self.get_session() as session:
            query = session.query(Task).filter(Task.status == 'pending')
            if task_type:
                query = query.filter(Task.task_type == task_type)
            return query.order_by(Task.created_at).all()
    
    def cleanup_completed_tasks(self, older_than_days: int = 7) -> int:
        """Clean up completed tasks older than specified days"""
        from datetime import timedelta
        cutoff_date = datetime.utcnow() - timedelta(days=older_than_days)
        
        with self.get_session() as session:
            deleted_count = session.query(Task).filter(
                Task.status == 'completed',
                Task.updated_at < cutoff_date
            ).delete()
            session.commit()
            return deleted_count
