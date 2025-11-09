import logging
import multiprocessing
import os
import signal
import threading
import time
import uuid
from pathlib import Path
from typing import List, Optional, Dict, Any

from queuectl.workers.worker import Worker
from queuectl.storage.job_store import JobStore


class WorkerPool:
    """Manages a pool of worker processes."""
    
    def __init__(
        self,
        num_workers: int = 1,
        job_store: Optional[JobStore] = None,
        base_delay: int = 2,
        work_dir: Optional[str] = None,
    ):
        """Initialize worker pool.
        
        Args:
            num_workers: Number of worker processes to start
            job_store: Job store instance (will create one if not provided)
            base_delay: Base delay for exponential backoff in seconds
            work_dir: Working directory for job execution
        """
        self.num_workers = max(1, num_workers)
        self.base_delay = base_delay
        self.work_dir = work_dir
        self.running = False  # Initialize running state
        
        # Store the job store for the main process
        self.job_store = job_store if job_store is not None else JobStore()
        
        # Get the database path from the job store
        self.db_path = getattr(self.job_store, 'db_path', ':memory:')
        
        # Ensure the job store is properly initialized
        if hasattr(self.job_store, 'db_path') and self.job_store.db_path == ':memory:':
            # If using in-memory DB, log a warning
            import logging
            logging.warning(
                "Using in-memory database. Jobs will be lost when the process exits. "
                "Specify a file path for persistent storage."
            )
        
        self.workers: Dict[str, WorkerProcess] = {}  # Changed to dict to store workers by ID
        self.logger = self._setup_logging()
    
    def _setup_logging(self) -> logging.Logger:
        """Set up logging for the worker pool."""
        logger = logging.getLogger("queuectl.worker_pool")
        logger.setLevel(logging.INFO)
        
        if not logger.handlers:
            handler = logging.StreamHandler()
            formatter = logging.Formatter(
                '%(asctime)s - %(name)s - %(levelname)s - %(message)s'
            )
            handler.setFormatter(formatter)
            logger.addHandler(handler)
            
        return logger
    
    def start(self, num_workers: int = 1, env: Optional[Dict[str, str]] = None, config: Optional[Dict[str, Any]] = None) -> None:
        """Start worker processes.
        
        Args:
            num_workers: Number of worker processes to start
            env: Environment variables to pass to worker processes
            config: Configuration dictionary for worker processes
            
        Raises:
            RuntimeError: If worker processes cannot be started
        """
        if self.running:
            self.logger.warning("Worker pool is already running")
            return

        self.logger.info(f"Starting {num_workers} worker(s)")
        self.running = True
        started_workers = 0

        # Use provided config or default to empty dict
        worker_config = config or {}
        
        # Start worker processes
        for i in range(num_workers):
            if self._start_worker(env=env or {}, config=worker_config):
                started_workers += 1
            else:
                self.logger.error(f"Failed to start worker {i+1}/{num_workers}")
        
        if started_workers == 0:
            self.running = False
            raise RuntimeError("Failed to start any worker processes")
        
        self.logger.info(f"Successfully started {started_workers} worker(s)")

        # Start monitoring thread
        self.monitor_thread = threading.Thread(
            target=self._monitor_workers,
            daemon=True,
            name="worker-monitor"
        )
        self.monitor_thread.start()
        
        # Set up signal handlers for graceful shutdown
        signal.signal(signal.SIGINT, self._handle_signal)
        signal.signal(signal.SIGTERM, self._handle_signal)
        
    def _start_worker(self, env: Dict[str, str] = None, config: Dict[str, Any] = None) -> bool:
        """Start a single worker process.
        
        Args:
            env: Environment variables to pass to the worker
            config: Configuration dictionary
            
        Returns:
            bool: True if worker started successfully, False otherwise
        """
        try:
            # Store the last used config and environment for worker restarts
            self._last_env = env or {}
            self._last_config = config or {}
            
            worker_id = str(uuid.uuid4())[:8]
            
            # Get database path from environment, config, or instance
            db_path = (
                os.environ.get('QUEUECTL_DB_PATH') or 
                config.get('db_path') or 
                getattr(self, 'db_path', ':memory:')
            )
            
            # Ensure we have a valid database path
            if not db_path or db_path == ':memory:':
                data_dir = config.get('data_dir', os.getcwd())
                db_path = os.path.join(data_dir, 'jobs.db')
                os.makedirs(os.path.dirname(db_path), exist_ok=True)
            
            # Create worker process with all required parameters
            worker = WorkerProcess(
                worker_id=worker_id,
                db_path=db_path,
                base_delay=config.get('base_delay', self.base_delay),
                work_dir=config.get('work_dir', self.work_dir or os.getcwd()),
                env={
                    'QUEUECTL_DB_PATH': db_path,
                    **(env or {})
                }
            )
            
            # Start the worker process
            worker.start()
            
            # Give it a moment to start up
            time.sleep(0.5)
            
            if not worker.is_alive():
                self.logger.error(f"Worker {worker_id} failed to start")
                return False
            
            self.workers[worker_id] = worker
            self.logger.info(f"Started worker {worker_id} (PID: {worker.pid})")
            self.logger.info(f"Using database: {db_path}")
            return True
            
        except Exception as e:
            self.logger.error(f"Error starting worker: {e}", exc_info=True)
            return False
    
    def stop(self) -> None:
        """Stop all worker processes."""
        if not self.running:
            self.logger.warning("Worker pool is not running")
            return
            
        self.logger.info("Stopping worker pool...")
        self.running = False
        
        # Signal workers to stop
        for worker_id, worker in list(self.workers.items()):
            try:
                if worker.is_alive():
                    self.logger.info(f"Stopping worker {worker_id}...")
                    worker.terminate()
                    worker.join(timeout=5)
                    if worker.is_alive():
                        self.logger.warning(f"Worker {worker_id} did not terminate gracefully, forcing...")
                        worker.kill()
            except Exception as e:
                self.logger.error(f"Error stopping worker {worker_id}: {e}")
        
        self.workers = {}
        self.logger.info("Worker pool stopped")
    
    def _monitor_workers(self) -> None:
        """Monitor worker status and restart any that have died."""
        while self.running:
            try:
                for worker_id, worker in list(self.workers.items()):
                    if not worker.is_alive():
                        self.logger.warning(f"Worker {worker_id} died, restarting...")
                        # Remove the dead worker
                        del self.workers[worker_id]
                        # Start a new worker with the last known config and environment
                        if self._start_worker(env=getattr(self, '_last_env', {}), 
                                          config=getattr(self, '_last_config', {})):
                            self.logger.info(f"Successfully restarted worker {worker_id}")
                        else:
                            self.logger.error(f"Failed to restart worker {worker_id}")
                
                time.sleep(1)
            except Exception as e:
                self.logger.error(f"Error in worker monitor: {e}", exc_info=True)
                time.sleep(5)  # Prevent tight loop on errors
    
    def _handle_signal(self, signum, frame) -> None:
        """Handle termination signals."""
        self.logger.info(f"Received signal {signum}, shutting down...")
        self.stop()
        
    def get_worker_status(self) -> List[Dict[str, Any]]:
        """Get status of all workers.
        
        Returns:
            List[Dict[str, Any]]: List of worker status dictionaries
        """
        status = []
        
        if not hasattr(self, 'workers') or not self.workers:
            return status
            
        for worker_id, worker in list(self.workers.items()):
            try:
                worker_status = {
                    'id': worker_id,
                    'pid': getattr(worker, 'pid', None),
                    'alive': worker.is_alive() if hasattr(worker, 'is_alive') else False,
                    'started_at': getattr(worker, 'started_at', None),
                    'processed': getattr(worker, 'processed_count', 0),
                    'current_job': None
                }
                
                # Get current job if available
                if worker_status['alive'] and hasattr(worker, 'worker') and worker.worker:
                    if hasattr(worker.worker, 'current_job') and worker.worker.current_job:
                        job = worker.worker.current_job
                        worker_status['current_job'] = {
                            'id': getattr(job, 'id', 'unknown'),
                            'command': getattr(job, 'command', 'unknown'),
                            'started_at': getattr(job, 'started_at', None),
                            'attempt': getattr(job, 'attempts', 0)
                        }
                
                status.append(worker_status)
                
            except Exception as e:
                self.logger.error(f"Error getting status for worker {worker_id}: {e}", exc_info=True)
                # Return partial status if there's an error with one worker
                status.append({
                    'id': worker_id,
                    'error': str(e),
                    'alive': False
                })
        
        return status


class WorkerProcess(multiprocessing.Process):
    """Wrapper for worker process."""
    
    def __init__(
        self,
        worker_id: str,
        db_path: str,
        base_delay: int = 2,
        work_dir: Optional[str] = None,
        env: Optional[Dict[str, str]] = None,
    ):
        # Initialize the parent class first
        super().__init__()
        
        self.worker_id = worker_id
        self.db_path = db_path
        self.base_delay = base_delay
        self.work_dir = work_dir
        self.env = env or {}
        self._stop_event = multiprocessing.Event()
        self.logger = self._setup_logging()
        
        # Ensure database directory exists for file-based databases
        if self.db_path and self.db_path != ':memory:':
            db_dir = os.path.dirname(self.db_path)
            if db_dir:  # Only create directory if path is not empty
                os.makedirs(db_dir, exist_ok=True)
    
    def _setup_logging(self) -> logging.Logger:
        """Set up logging for the worker process."""
        logger = logging.getLogger(f"queuectl.worker.{self.worker_id}")
        logger.setLevel(logging.INFO)
        
        if not logger.handlers:
            handler = logging.StreamHandler()
            formatter = logging.Formatter(
                '%(asctime)s - %(name)s - %(levelname)s - %(message)s'
            )
            handler.setFormatter(formatter)
            logger.addHandler(handler)
            
        return logger
    
    def run(self):
        """Main worker process loop."""
        # Set process name for easier identification
        try:
            import setproctitle
            setproctitle.setproctitle(f"queuectl-worker {self.worker_id}")
        except ImportError:
            pass
        
        try:
            self.logger.info(f"Starting worker {self.worker_id}")
            self.logger.info(f"Database path: {self.db_path}")
            
            # Set environment variables
            os.environ.update(self.env)
            
            # Import JobStore here to ensure it's imported in the worker process
            from queuectl.storage.job_store import JobStore
            
            # Initialize the job store with the provided path
            job_store = JobStore(self.db_path)
            self.logger.info(f"Initialized job store with path: {self.db_path}")
            
            # Create and start worker
            self.worker = Worker(
                worker_id=self.worker_id,
                job_store=job_store,
                base_delay=self.base_delay,
                work_dir=self.work_dir,
            )
            self.worker.start()
            
            self._worker_loop()
            
        except Exception as e:
            self.logger.error(f"Error in worker {self.worker_id}: {str(e)}", exc_info=True)
            raise

    def _worker_loop(self) -> None:
        """Main worker loop that processes jobs."""
        logger = logging.getLogger(f"worker-{self.worker_id}")
        logger.info(f"Worker {self.worker_id} started with PID {os.getpid()}")
        
        try:
            while not self.worker._shutdown_event.is_set():
                try:
                    # Process the next job (this will handle getting the next job and processing it)
                    self.worker._process_next_job()
                    
                    # Small delay to prevent tight loop when no jobs are available
                    time.sleep(0.1)
                    
                except Exception as e:
                    logger.error(f"Error in worker {self.worker_id}: {str(e)}", exc_info=True)
                    # Add a small delay to prevent tight error loops
                    time.sleep(1)
                    
        except KeyboardInterrupt:
            logger.info(f"Worker {self.worker_id} received interrupt, shutting down...")
        except Exception as e:
            logger.critical(f"Critical error in worker {self.worker_id}: {str(e)}", exc_info=True)
        finally:
            logger.info(f"Worker {self.worker_id} stopped")
