"""
Terminal interface for the RAG system.
"""

import logging
from typing import Dict
from pipeline import RAGPipeline


logger = logging.getLogger(__name__)


class TerminalInterface:
    """Terminal interface for the RAG system"""
    
    def __init__(self, pipeline: RAGPipeline):
        self.pipeline = pipeline
    
    def start(self):
        """Start terminal interface"""
        print("\\n" + "="*60)
        print("RAG System Terminal Interface")
        print("="*60)
        print("Commands:")
        print("  query <user_id> <query>  - Ask a question")
        print("  stats <user_id>         - Get user statistics")
        print("  help                    - Show this help")
        print("  quit                    - Exit the application")
        print("="*60)
        
        while True:
            try:
                cmd = input("\\n> ").strip()
                
                if cmd.lower() in ['quit', 'exit']:
                    print("Goodbye!")
                    break
                
                if cmd.lower() in ['help', 'h']:
                    self._show_help()
                    continue
                
                if cmd.startswith('query '):
                    self._handle_query(cmd)
                elif cmd.startswith('stats '):
                    self._handle_stats(cmd)
                else:
                    print("Unknown command. Type 'help' for available commands.")
                    
            except KeyboardInterrupt:
                print("\\nGoodbye!")
                break
            except Exception as e:
                print(f"Error: {e}")
    
    def _handle_query(self, cmd: str):
        """Handle query command"""
        parts = cmd[6:].split(' ', 1)
        if len(parts) >= 2:
            user_id, query = parts[0], parts[1]
            print(f"\\nProcessing query for user '{user_id}': {query}")
            print("-" * 50)
            
            result = self.pipeline.query(user_id, query, top_k=5, debug=True)
            self._print_result(result)
        else:
            print("Usage: query <user_id> <query>")
    
    def _handle_stats(self, cmd: str):
        """Handle stats command"""
        parts = cmd.split()
        if len(parts) >= 2:
            user_id = parts[1]
            print(f"\\nGetting statistics for user '{user_id}'...")
            print("-" * 50)
            
            stats = self.pipeline.get_user_stats(user_id)
            self._print_stats(stats)
        else:
            print("Usage: stats <user_id>")
    
    def _show_help(self):
        """Show help information"""
        print("\\nAvailable Commands:")
        print("  query <user_id> <query>  - Ask a question to the RAG system")
        print("  stats <user_id>         - Get processing statistics for a user")
        print("  help                    - Show this help message")
        print("  quit                    - Exit the application")
        print("\\nExample:")
        print("  query user_a What is the capital of France?")
        print("  stats user_a")
    
    def _print_result(self, result: Dict):
        """Print query result"""
        if "error" in result:
            print(f"❌ Error: {result['error']}")
            return
        
        print(f"\\n📝 Answer:")
        print(f"{result['answer']}\\n")
        
        if result.get('sources'):
            print("📚 Sources:")
            for i, source in enumerate(result['sources'], 1):
                print(f"  {i}. {source['file_name']} (similarity: {source['similarity_score']:.3f})")
                if source.get('start_char') is not None:
                    print(f"     Characters {source['start_char']}-{source['end_char']}")
        
        if result.get('debug_info'):
            debug = result['debug_info']
            print(f"\\n🔍 Debug Info:")
            print(f"  Processing time: {debug['processing_time']:.2f}s")
            print(f"  Results found: {debug['num_results']}")
    
    def _print_stats(self, stats: Dict):
        """Print user statistics"""
        if "error" in stats:
            print(f"❌ Error: {stats['error']}")
            return
        
        print(f"\\n📊 Statistics for {stats['user_id']}:")
        print(f"  Total files processed: {stats['total_files']}")
        print(f"  Total chunks: {stats['total_chunks']}")
        print(f"  Total embeddings: {stats['total_embeddings']}")
        print(f"  Embedding dimension: {stats['embedding_dimension']}")
