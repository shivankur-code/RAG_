"""
File watcher for monitoring new files in user directories.
"""

import logging
from pathlib import Path
from queue import Queue
from typing import Optional
from watchdog.events import FileSystemEventHandler


logger = logging.getLogger(__name__)


class FileWatcher(FileSystemEventHandler):
    """Watch for new files and trigger processing"""
    
    def __init__(self, processing_queue: Queue, stateless_callback=None):
        self.processing_queue = processing_queue
        self.stateless_callback = stateless_callback  # Function to call for stateless processing
        logger.debug(f"FileWatcher initialized with queue: {id(processing_queue)}, stateless_callback: {stateless_callback is not None}")
        super().__init__()
    
    def on_created(self, event):
        """Handle file creation events"""
        logger.debug(f"File creation event: {event.src_path}, is_directory={event.is_directory}")
        
        if event.is_directory:
            logger.debug(f"Ignoring directory creation: {event.src_path}")
            return
        
        file_path = event.src_path
        logger.debug(f"Checking if file is valid for processing: {file_path}")
        
        if self._is_valid_file(file_path):
            logger.debug(f"File is valid, extracting user ID from path: {file_path}")
            user_id = self._extract_user_id(file_path)
            if user_id:
                logger.info(f"New file detected: {file_path} for user {user_id}")
                
                if self.stateless_callback:
                    logger.debug(f"Using stateless callback for processing: user_id={user_id}, file_path={file_path}")
                    self.stateless_callback(user_id, file_path)
                else:
                    logger.debug(f"Adding to processing queue: user_id={user_id}, file_path={file_path}")
                    self.processing_queue.put((user_id, file_path))
                    logger.debug(f"File added to queue successfully. Queue size: {self.processing_queue.qsize()}")
            else:
                logger.debug(f"Could not extract user ID from path: {file_path}")
        else:
            logger.debug(f"File not valid for processing: {file_path}")
    
    def on_modified(self, event):
        """Handle file modifications"""
        logger.debug(f"File modification event: {event.src_path}, is_directory={event.is_directory}")
        
        if event.is_directory:
            logger.debug(f"Ignoring directory modification: {event.src_path}")
            return
        
        file_path = event.src_path
        logger.debug(f"Checking if modified file is valid for processing: {file_path}")
        
        if self._is_valid_file(file_path):
            logger.debug(f"Modified file is valid, extracting user ID from path: {file_path}")
            user_id = self._extract_user_id(file_path)
            if user_id:
                logger.info(f"File modified: {file_path} for user {user_id}")
                
                if self.stateless_callback:
                    logger.debug(f"Using stateless callback for modified file: user_id={user_id}, file_path={file_path}")
                    self.stateless_callback(user_id, file_path)
                else:
                    logger.debug(f"Adding modified file to processing queue: user_id={user_id}, file_path={file_path}")
                    self.processing_queue.put((user_id, file_path))
                    logger.debug(f"Modified file added to queue successfully. Queue size: {self.processing_queue.qsize()}")
            else:
                logger.debug(f"Could not extract user ID from modified file path: {file_path}")
        else:
            logger.debug(f"Modified file not valid for processing: {file_path}")
    
    def _is_valid_file(self, file_path: str) -> bool:
        """Check if file is valid for processing"""
        valid_extensions = {'.txt', '.png', '.jpg', '.jpeg'}
        file_suffix = Path(file_path).suffix.lower()
        is_valid = file_suffix in valid_extensions
        logger.debug(f"File validation - path: {file_path}, suffix: {file_suffix}, valid: {is_valid}")
        return is_valid
    
    def _extract_user_id(self, file_path: str) -> Optional[str]:
        """Extract user ID from file path"""
        logger.debug(f"Extracting user ID from path: {file_path}")
        path_parts = Path(file_path).parts
        logger.debug(f"Path parts: {path_parts}")
        
        for i, part in enumerate(path_parts):
            if part.startswith('user_'):
                logger.debug(f"Found user ID: {part} at position {i}")
                return part
        
        logger.debug(f"No user ID found in path: {file_path}")
        return None
