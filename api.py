"""
FastAPI web API for the RAG system.
"""

import logging
from datetime import datetime
from typing import Optional
from fastapi import FastAPI, HTTPException
from fastapi.responses import JSONResponse
from pydantic import BaseModel

from pipeline import RAGPipeline


logger = logging.getLogger(__name__)


class AskRequest(BaseModel):
    query: str
    user_id: str
    top_k: int = 5
    debug: bool = False


class StatsRequest(BaseModel):
    user_id: str


def create_app(pipeline: RAGPipeline) -> FastAPI:
    """Create FastAPI application"""
    app = FastAPI(
        title="RAG System API",
        description="A production-ready RAG system for chat with drive files",
        version="1.0.0"
    )

    @app.post("/ask")
    async def ask(request: AskRequest):
        """Ask a question to the RAG system"""
        if not request.query or not request.user_id:
            raise HTTPException(status_code=400, detail="Query and user_id are required")
        
        try:
            result = pipeline.query(request.user_id, request.query, request.top_k, request.debug)
            return JSONResponse(content=result)
        except Exception as e:
            logger.error(f"Error in /ask endpoint: {e}")
            raise HTTPException(status_code=500, detail=str(e))

    @app.post("/stats")
    async def get_stats(request: StatsRequest):
        """Get user statistics"""
        if not request.user_id:
            raise HTTPException(status_code=400, detail="user_id is required")
        
        try:
            stats = pipeline.get_user_stats(request.user_id)
            return JSONResponse(content=stats)
        except Exception as e:
            logger.error(f"Error in /stats endpoint: {e}")
            raise HTTPException(status_code=500, detail=str(e))

    @app.get("/health")
    async def health():
        """Health check endpoint"""
        return {
            "status": "healthy", 
            "timestamp": datetime.utcnow().isoformat(),
            "ollama_status": pipeline.ollama_client.check_health()
        }

    @app.get("/")
    async def root():
        """Root endpoint"""
        return {
            "message": "RAG System API",
            "version": "1.0.0",
            "docs": "/docs"
        }

    return app
