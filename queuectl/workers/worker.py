import json
import logging
import os
import shlex
import shutil
import signal
import subprocess
import sys
import time
import queue
import threading
from datetime import datetime, timedelta, UTC
from pathlib import Path
from typing import Optional, Dict, Any, Tuple, List, Callable

from queuectl.config import config
from queuectl.core.job import Job, JobState
from queuectl.storage.job_store import JobStore


class JobTimeoutError(Exception):
    """Raised when a job exceeds its timeout."""
    pass


class JobExecutionError(Exception):
    """Raised when a job fails to execute."""
    def __init__(self, message: str, exit_code: Optional[int] = None):
        super().__init__(message)
        self.exit_code = exit_code


class Worker:
    """Worker process that executes jobs from the queue."""
    
    def __init__(
        self,
        worker_id: str,
        job_store: JobStore,
        base_delay: int = 2,
        work_dir: Optional[str] = None,
    ):
        """Initialize worker.
        
        Args:
            worker_id: Unique identifier for this worker
            job_store: Job store instance
            base_delay: Base delay for exponential backoff in seconds
            work_dir: Working directory for job execution
        """
        self.worker_id = worker_id
        self.job_store = job_store
        self.base_delay = base_delay
        self.work_dir = Path(work_dir) if work_dir else Path.cwd() / "queuectl_work"
        self.work_dir.mkdir(exist_ok=True)
        self.running = False
        self.current_job: Optional[Job] = None
        self.logger = self._setup_logging()
    
    def _setup_logging(self) -> logging.Logger:
        """Set up logging for the worker."""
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
    
    def start(self) -> None:
        """Start the worker."""
        self.running = True
        self.logger.info(f"Worker {self.worker_id} started")
        
        try:
            while self.running:
                self._process_next_job()
        except KeyboardInterrupt:
            self.logger.info("Worker interrupted, shutting down...")
        except Exception as e:
            self.logger.error(f"Worker error: {e}", exc_info=True)
        finally:
            self.stop()
    
    def stop(self) -> None:
        """Stop the worker."""
        self.running = False
        self.logger.info(f"Worker {self.worker_id} stopped")
    
    def _process_next_job(self) -> None:
        """Process the next available job with timeout and monitoring."""
        job = None
        try:
            self.logger.debug("Looking for next job to process...")
            job = self._get_next_job()
            if not job:
                self.logger.debug("No jobs available to process")
                time.sleep(self.base_delay)
                return
            
            self.current_job = job
            self.logger.info(f"Processing job {job.id} (priority={job.priority.name}): {job.command}")
            
            try:
                # Execute the job (state is already set to PROCESSING by _get_next_job)
                self._execute_job(job)
                
                # Update job status in store
                if not self.job_store.update_job(job):
                    self.logger.error(f"Failed to update job {job.id} state after execution")
                
                self.logger.info(f"Completed processing job {job.id}, final state: {job.state}")
                
            except JobTimeoutError as e:
                error_msg = f"Job {job.id} timed out: {str(e)}"
                self.logger.error(error_msg)
                job.mark_failed(error_msg, exit_code=-1)
                if not self.job_store.update_job(job):
                    self.logger.error(f"Failed to update job {job.id} state after timeout")
                
            except JobExecutionError as e:
                error_msg = f"Job {job.id} failed: {str(e)}"
                self.logger.error(error_msg)
                job.mark_failed(error_msg, exit_code=getattr(e, 'exit_code', -1))
                if not self.job_store.update_job(job):
                    self.logger.error(f"Failed to update job {job.id} state after failure")
                
            except Exception as e:
                error_msg = f"Unexpected error processing job {job.id}: {str(e)}"
                self.logger.error(error_msg, exc_info=True)
                job.mark_failed(error_msg, exit_code=-1)
                if not self.job_store.update_job(job):
                    self.logger.error(f"Failed to update job {job.id} state after unexpected error")
                
        except Exception as e:
            self.logger.error(f"Error in _process_next_job: {str(e)}", exc_info=True)
            time.sleep(self.base_delay)  # Prevent tight loop on errors
        finally:
            if job:
                self.current_job = None
    
    def _get_next_job(self) -> Optional[Job]:
        """Get the next job to process based on priority and scheduling."""
        try:
            self.logger.debug("Fetching pending jobs from job store...")
            # Get all pending jobs, ordered by priority (descending) and creation time
            pending_jobs = self.job_store.list_jobs(
                states=[JobState.PENDING],
                order_by=["-priority", "created_at"]
            )
            self.logger.info(f"Found {len(pending_jobs)} pending jobs in the queue")
            
            if not pending_jobs:
                self.logger.debug("No pending jobs found in the queue")
                return None
            
            # Log all pending jobs for debugging
            for i, job in enumerate(pending_jobs):
                self.logger.debug(f"Pending job {i+1}: id={job.id}, priority={job.priority}, "
                               f"state={job.state}, attempts={job.attempts}, "
                               f"created_at={job.created_at}, command={job.command}")
            
            # Filter out jobs that are scheduled for the future
            now = datetime.now(UTC)
            for job in pending_jobs:
                self.logger.debug(f"Checking job {job.id} (run_at={job.run_at}, now={now}, state={job.state})")
                
                # Skip jobs that are scheduled for the future
                if job.run_at and job.run_at > now:
                    self.logger.debug(f"Skipping job {job.id} - scheduled for future time: {job.run_at}")
                    continue
                
                # Reload the job to ensure we have the latest state
                fresh_job = self.job_store.get_job(job.id)
                if not fresh_job:
                    self.logger.warning(f"Job {job.id} not found in the database")
                    continue
                    
                # Double-check the job is still pending
                if fresh_job.state != JobState.PENDING:
                    self.logger.debug(f"Skipping job {fresh_job.id} - no longer in PENDING state (current state: {fresh_job.state})")
                    continue
                
                # Mark the job as processing and update in the database
                try:
                    fresh_job.mark_processing()
                    if not self.job_store.update_job(fresh_job):
                        self.logger.error(f"Failed to update job {fresh_job.id} state to PROCESSING")
                        continue
                    
                    self.logger.info(f"Selected job {fresh_job.id} for processing")
                    return fresh_job
                    
                except Exception as e:
                    self.logger.error(f"Error updating job {fresh_job.id} state to PROCESSING: {e}", exc_info=True)
                    continue
            
            self.logger.debug("No jobs ready for processing after filtering")
            return None
            
        except Exception as e:
            self.logger.error(f"Error in _get_next_job: {e}", exc_info=True)
            return None

    def _enqueue_output(self, out, queue):
        """Helper function to enqueue output from a stream."""
        try:
            for line in iter(out.readline, ''):
                queue.put(line)
            out.close()
        except ValueError:
            # Stream was probably closed
            pass

    def _execute_job(self, job: Job) -> None:
        """Execute a job and update its status."""
        self.logger.info(f"Starting job {job.id}: {job.command}")
        
        # Mark job as processing and update in the database
        self.logger.debug(f"Marking job {job.id} as processing")
        job.mark_processing()
        if not self.job_store.update_job(job):
            self.logger.error(f"Failed to update job {job.id} state to processing")
            return
        self.logger.debug(f"Job {job.id} marked as processing in the database")
        
        # Log job details
        self.logger.info(f"Job details: id={job.id}, command='{job.command}', "
                       f"timeout={job.timeout or 'default'}, max_retries={job.max_retries}, "
                       f"priority={job.priority}, state={job.state}")

        # Create job-specific working directory
        job_work_dir = Path(self.work_dir) / str(job.id)
        job_work_dir.mkdir(exist_ok=True, parents=True)
        self.logger.info(f"Created job working directory: {job_work_dir}")
        
        # Set up log file
        log_file = job_work_dir / "output.log"
        self.logger.info(f"Logging job output to: {log_file}")
        
        # Log environment variables for debugging
        self.logger.debug(f"Environment PATH: {os.environ.get('PATH', 'Not set')}")
        
        # Prepare command
        cmd = job.command
        if not isinstance(cmd, str):
            cmd = ' '.join(cmd) if isinstance(cmd, (list, tuple)) else str(cmd)
        
        # Determine shell and command based on OS
        if os.name == 'nt':  # Windows
            shell = True
            if not cmd.strip().startswith('cmd /c'):
                cmd = f'cmd /c "{cmd}"'
        else:  # Unix-like
            shell = True
            if not any(cmd.startswith(s) for s in ('sh -c', '/bin/sh -c', '/bin/bash -c')):
                cmd = f'sh -c "{cmd}"'
        
        self.logger.info(f"Executing command: {cmd}")
        
        # Set up process creation flags
        creation_flags = 0
        if os.name == 'nt':
            creation_flags = subprocess.CREATE_NEW_PROCESS_GROUP
        
        # Execute the command
        start_time = datetime.now(UTC)
        process = None
        stdout_thread = None
        stderr_thread = None
        
        try:
            # Start the process
            process = subprocess.Popen(
                cmd,
                shell=shell,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                cwd=str(job_work_dir),
                text=True,
                bufsize=1,
                universal_newlines=True,
                creationflags=creation_flags,
                env=os.environ.copy()
            )
            self.logger.info(f"Started process with PID: {process.pid}")
            
            # Set up queues for output
            output_queue = queue.Queue()
            error_queue = queue.Queue()
            
            # Start output reader threads
            stdout_thread = threading.Thread(
                target=self._enqueue_output,
                args=(process.stdout, output_queue),
                daemon=True
            )
            stdout_thread.start()
            
            stderr_thread = threading.Thread(
                target=self._enqueue_output,
                args=(process.stderr, error_queue),
                daemon=True
            )
            stderr_thread.start()
            
            # Wait for the process to complete with timeout
            stdout_lines = []
            stderr_lines = []
            
            timeout = job.timeout or 3600  # Default to 1 hour if not specified
            end_time = time.time() + timeout
            
            while process.poll() is None:
                # Check for timeout
                if time.time() > end_time:
                    raise JobTimeoutError(f"Job {job.id} timed out after {timeout} seconds")
                
                # Process any available output
                try:
                    while True:
                        try:
                            line = output_queue.get_nowait()
                            if line:
                                stdout_lines.append(line)
                                self.logger.debug(f"Job {job.id} stdout: {line.strip()}")
                        except queue.Empty:
                            break
                            
                    while True:
                        try:
                            line = error_queue.get_nowait()
                            if line:
                                stderr_lines.append(line)
                                self.logger.error(f"Job {job.id} stderr: {line.strip()}")
                        except queue.Empty:
                            break
                            
                except Exception as e:
                    self.logger.warning(f"Error processing output: {e}")
                
                # Small sleep to prevent busy waiting
                time.sleep(0.1)
            
            # Get any remaining output
            stdout, stderr = process.communicate()
            if stdout:
                stdout_lines.append(stdout)
            if stderr:
                stderr_lines.append(stderr)
            
            # Combine output
            stdout = ''.join(stdout_lines) if stdout_lines else ""
            stderr = ''.join(stderr_lines) if stderr_lines else ""
            
            # Write output to log file
            with open(log_file, 'w') as f:
                if stdout:
                    f.write("=== STDOUT ===\n" + stdout + "\n")
                if stderr:
                    f.write("=== STDERR ===\n" + stderr + "\n")
            
            # Check return code
            return_code = process.returncode
            
            # Update job status based on return code
            if return_code == 0:
                job.mark_completed({
                    'exit_code': return_code,
                    'duration': (datetime.now(UTC) - start_time).total_seconds()
                }, output=stdout)
                self.logger.info(f"Job {job.id} completed successfully with exit code {return_code}")
                
                # Ensure the job is marked as completed in the database
                if not self.job_store.update_job(job):
                    self.logger.error(f"Failed to update job {job.id} state to completed")
            else:
                error_msg = f"Command failed with exit code {return_code}"
                if stderr:
                    error_msg += f": {stderr.strip()}"
                
                # Mark job as failed and update in the database
                job.mark_failed(error_msg, return_code, output=stderr or stdout)
                self.logger.error(f"Job {job.id} failed: {error_msg}")
                
                # Move to dead letter queue if max retries reached
                if job.attempts >= job.max_retries:
                    job.state = JobState.DEAD
                    self.logger.warning(f"Job {job.id} moved to dead letter queue after {job.attempts} attempts")
                
                # Update the job in the database
                if not self.job_store.update_job(job):
                    self.logger.error(f"Failed to update job {job.id} state to failed/dead")
            
        except subprocess.TimeoutExpired:
            if process:
                process.kill()
                try:
                    stdout, stderr = process.communicate(timeout=5)
                    output = f"{stdout or ''}\n{stderr or ''}"
                except Exception as e:
                    output = f"Error getting process output: {str(e)}"
                
                error_msg = f"Job {job.id} timed out after {job.timeout or 3600} seconds"
                job.mark_failed(error_msg, -1, output=output)
                self.logger.error(error_msg)
                
                # Move to dead letter queue if max retries reached
                if job.attempts >= job.max_retries:
                    job.state = JobState.DEAD
                    self.logger.warning(f"Job {job.id} moved to dead letter queue after timeout")
                
                # Update the job in the database
                if not self.job_store.update_job(job):
                    self.logger.error(f"Failed to update job {job.id} state after timeout")
            else:
                error_msg = f"Job {job.id} timed out before starting"
                job.mark_failed(error_msg, -1)
                self.logger.error(error_msg)
                
                # Update the job in the database
                if not self.job_store.update_job(job):
                    self.logger.error(f"Failed to update job {job.id} state after timeout")
            
        except Exception as e:
            error_msg = f"Unexpected error executing job {job.id}: {str(e)}"
            job.mark_failed(error_msg, -1, output=str(e))
            self.logger.error(error_msg, exc_info=True)
            
            # Move to dead letter queue if max retries reached
            if job.attempts >= job.max_retries:
                job.state = JobState.DEAD
                self.logger.warning(f"Job {job.id} moved to dead letter queue after unexpected error")
            
            # Update the job in the database
            if not self.job_store.update_job(job):
                self.logger.error(f"Failed to update job {job.id} state after unexpected error")
            
        finally:
            # Ensure process is terminated
            if process and process.poll() is None:
                try:
                    process.terminate()
                    process.wait(timeout=5)
                except Exception as e:
                    self.logger.warning(f"Error terminating process: {e}")
            
            # Ensure all threads are stopped
            if stdout_thread and stdout_thread.is_alive():
                stdout_thread.join(timeout=1)
            if stderr_thread and stderr_thread.is_alive():
                stderr_thread.join(timeout=1)
            
            # Ensure job status is updated in the database
            self.job_store.update_job(job)
            self.logger.info(f"Job {job.id} final state: {job.state}")
    
    def _handle_failed_job(self, job: Job, error_msg: str, output: Optional[str] = None) -> None:
        """Handle a failed job by updating its state and scheduling a retry if needed."""
        job.mark_failed(error_msg, 0, output)
        self.job_store.update_job(job)
        
        if job.attempts >= job.max_retries:
            job.state = JobState.DEAD
            self.logger.warning(f"Job {job.id} moved to dead letter queue after {job.attempts} attempts")
            self.job_store.update_job(job)
    
    def _cleanup_job(self, job_id: str) -> None:
        """Clean up job working directory."""
        job_dir = self.work_dir / str(job_id)
        if job_dir.exists():
            self._cleanup_work_dir(job_dir)
    
    def _cleanup_work_dir(self, work_dir: Path, max_retries: int = 3) -> None:
        """Clean up working directory with retries on Windows."""
        if not work_dir.exists():
            return
            
        for attempt in range(max_retries):
            try:
                if work_dir.is_dir():
                    shutil.rmtree(work_dir, ignore_errors=True)
                else:
                    work_dir.unlink(missing_ok=True)
                break
            except Exception as e:
                if attempt == max_retries - 1:
                    self.logger.error(f"Failed to clean up directory {work_dir} after {max_retries} attempts: {e}")
                else:
                    time.sleep(1)  # Wait before retrying
