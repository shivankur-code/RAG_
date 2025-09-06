"""
Distributed Pipeline Configuration
=================================

Configuration settings for the distributed RAG pipeline system.
Allows easy switching between real Redis and in-memory mock Redis.
"""

import os
import logging

logger = logging.getLogger(__name__)

class DistributedConfig:
    """
    Configuration for distributed pipeline operations.
    
    Environment variables:
    - USE_REAL_REDIS: Set to "true" to use real Redis, "false" for mock (default: false)
    - REDIS_URL: Redis connection string (default: redis://localhost:6379)
    - REDIS_DB: Redis database number (default: 0)
    """
    
    def __init__(self):
        # Redis configuration
        self.use_real_redis = os.getenv('USE_REAL_REDIS', 'false').lower() == 'true'
        self.redis_url = os.getenv('REDIS_URL', 'redis://localhost:6379')
        self.redis_db = int(os.getenv('REDIS_DB', '0'))
        
        # Worker configuration
        self.text_workers = int(os.getenv('TEXT_WORKERS', '2'))
        self.image_workers = int(os.getenv('IMAGE_WORKERS', '1'))
        self.embedding_workers = int(os.getenv('EMBEDDING_WORKERS', '1'))
        self.storage_workers = int(os.getenv('STORAGE_WORKERS', '1'))
        
        # Logging configuration
        self._log_config()
    
    def _log_config(self):
        """Log the current configuration"""
        redis_mode = "Real Redis" if self.use_real_redis else "Mock Redis (in-memory)"
        logger.info(f"Distributed Pipeline Configuration:")
        logger.info(f"  Redis Mode: {redis_mode}")
        logger.info(f"  Redis URL: {self.redis_url}")
        logger.info(f"  Workers: Text={self.text_workers}, Image={self.image_workers}, "
                   f"Embedding={self.embedding_workers}, Storage={self.storage_workers}")
    
    def get_redis_connection_params(self):
        """Get Redis connection parameters"""
        return {
            'redis_url': self.redis_url,
            'use_real_redis': self.use_real_redis
        }


# Global configuration instance
config = DistributedConfig()


def configure_for_development():
    """Quick setup for development with mock Redis"""
    config.use_real_redis = False
    logger.info("Configured for development with mock Redis")


def configure_for_production(redis_url: str = None):
    """Quick setup for production with real Redis"""
    config.use_real_redis = True
    if redis_url:
        config.redis_url = redis_url
    logger.info(f"Configured for production with real Redis: {config.redis_url}")


def get_orchestrator(**kwargs):
    """
    Get configured distributed orchestrator.
    
    Returns DistributedStageOrchestrator with appropriate Redis configuration.
    """
    from distributed_stage_pipeline import DistributedStageOrchestrator
    
    # Override config with any provided kwargs
    redis_params = config.get_redis_connection_params()
    redis_params.update(kwargs)
    
    return DistributedStageOrchestrator(**redis_params)
