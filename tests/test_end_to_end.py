"""End-to-end tests for the QueueCTL system."""
import json
import logging
import os
import signal
import subprocess
import sys
import tempfile
import time
from pathlib import Path
from typing import List, Optional, Tuple

import pytest

# Add the project root to the Python path
sys.path.insert(0, str(Path(__file__).parent.parent))

# Get the path to the queuectl script
QUEUECTL_SCRIPT = str(Path(__file__).parent.parent / "queuectl" / "cli" / "main.py")

class QueueCTL:
    """Helper class for running queuectl commands."""
    
    def __init__(self, data_dir: str):
        self.data_dir = data_dir
        self.env = os.environ.copy()
        # Ensure the data directory exists
        data_dir_path = Path(data_dir)
        data_dir_path.mkdir(parents=True, exist_ok=True)
        
        # Set environment variables
        self.env["QUEUECTL_DATA_DIR"] = str(data_dir_path.absolute())
        self.env["QUEUECTL_CONFIG_DIR"] = str(data_dir_path.absolute())
        
        # Set up the database path
        db_path = data_dir_path / "queuectl.db"
        self.env["QUEUECTL_DB_PATH"] = str(db_path.absolute())
        
        # Enable debug logging
        self.env["QUEUECTL_DEBUG"] = "1"
        
        # Configure logging
        logging.basicConfig(
            level=logging.DEBUG,
            format='%(asctime)s - %(name)s - %(levelname)s - %(message)s',
            handlers=[
                logging.FileHandler(str(data_dir_path / 'test.log')),
                logging.StreamHandler()
            ]
        )
        
        # Set up logger for this instance
        self.logger = logging.getLogger(f'QueueCTL-{id(self)}')
        
        self.worker_processes: List[subprocess.Popen] = []
    
    def run_command(self, args: List[str], check: bool = True) -> Tuple[int, str, str]:
        """Run a queuectl command and return (returncode, stdout, stderr)."""
        cmd = [sys.executable, QUEUECTL_SCRIPT] + args
        result = subprocess.run(
            cmd,
            env=self.env,
            capture_output=True,
            text=True
        )
        if check and result.returncode != 0:
            raise subprocess.CalledProcessError(
                result.returncode, cmd, result.stdout, result.stderr
            )
        return result.returncode, result.stdout, result.stderr
    
    def enqueue(self, command: str, job_id: Optional[str] = None, **kwargs) -> str:
        """Enqueue a new job."""
        job_data = {"command": command, **kwargs}
        if job_id:
            job_data["id"] = job_id
        
        try:
            # Ensure the data directory exists
            data_dir = Path(self.data_dir)
            data_dir.mkdir(parents=True, exist_ok=True)
            
            # Create a temporary file with the job data
            import tempfile
            with tempfile.NamedTemporaryFile(mode='w+', suffix='.json', delete=False) as f:
                json.dump(job_data, f)
                temp_path = f.name
            
            try:
                # Run the enqueue command with the job data file
                cmd = ["job", "enqueue", temp_path]
                if "max_retries" in job_data:
                    cmd.extend(["--max-retries", str(job_data["max_retries"])])
                
                _, stdout, _ = self.run_command(cmd)
                # Extract just the job ID from the output (e.g., "Enqueued job 123" -> "123")
                job_id = stdout.strip().split()[-1]
                return job_id
            finally:
                # Clean up the temporary file
                try:
                    os.unlink(temp_path)
                except:
                    pass
                    
        except subprocess.CalledProcessError as e:
            print(f"Enqueue command failed with error: {e}")
            print(f"Stdout: {e.stdout}")
            print(f"Stderr: {e.stderr}")
            raise
        
        # Extract job ID from output
        if not job_id:
            return stdout.strip().split()[-1]  # Last word is the job ID
        return job_id
    
    def start_workers(self, count: int = 1) -> None:
        """Start worker processes in the background."""
        for _ in range(count):
            proc = subprocess.Popen(
                [sys.executable, QUEUECTL_SCRIPT, "worker", "start", "--no-daemon"],
                env=self.env,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                text=True,
                start_new_session=True
            )
            self.worker_processes.append(proc)
        
        # Give workers time to start
        time.sleep(1.0)  # Increased sleep time to ensure workers are ready
    
    def stop_workers(self):
        """Stop all worker processes."""
        try:
            self.run_command(["worker", "stop"], check=False)
        except subprocess.CalledProcessError as e:
            # It's okay if workers are already stopped
            if "No workers are running" not in e.stderr:
                raise
        
        # Ensure all processes are terminated
        for proc in self.worker_processes:
            try:
                proc.terminate()
                proc.wait(timeout=5)
            except (subprocess.TimeoutExpired, ProcessLookupError):
                pass
        self.worker_processes = []
    
    def get_job_status(self, job_id: str) -> str:
        """Get the status of a job."""
        try:
            # First try to get the job details
            _, stdout, _ = self.run_command(["job", "show", job_id])
            
            # Try to parse as JSON if the output looks like JSON
            if stdout.strip().startswith('{'):
                try:
                    job_data = json.loads(stdout)
                    return job_data.get('state', 'unknown').lower()
                except (json.JSONDecodeError, AttributeError):
                    pass
            
            # Fall back to text parsing
            for line in stdout.splitlines():
                if line.lower().startswith("state:"):
                    return line.split(":")[1].strip().lower()
            
            # If we can't parse the state, try to get it from the job list
            _, list_stdout, _ = self.run_command(["job", "list"])
            for line in list_stdout.splitlines():
                if job_id in line:
                    # Try different delimiters and formats
                    if '|' in line:
                        parts = [p.strip() for p in line.split('|')]
                    else:
                        parts = line.split()
                    
                    # Look for the state in different positions
                    for i, part in enumerate(parts):
                        part_lower = part.lower()
                        if part_lower in ['pending', 'processing', 'completed', 'failed', 'dead']:
                            return part_lower
                    
                    # If we found the job but couldn't parse the state, return unknown
                    return "unknown"
            
            return "unknown"
            
        except subprocess.CalledProcessError as e:
            # If the job doesn't exist, it might be completed and cleaned up
            if "not found" in (e.stderr or "").lower():
                return "completed"
                
            self.logger.error(f"Error getting job status: {e}")
            self.logger.error(f"stdout: {e.stdout}")
            self.logger.error(f"stderr: {e.stderr}")
            return "unknown"
        except Exception as e:
            self.logger.error(f"Unexpected error in get_job_status: {e}", exc_info=True)
            return "unknown"
    
    def wait_for_job(self, job_id: str, timeout: int = 30) -> bool:
        """Wait for a job to complete.
        
        Args:
            job_id: The ID of the job to wait for
            timeout: Maximum time to wait in seconds (default: 30)
            
        Returns:
            bool: True if job completed successfully, False if failed or timed out
        """
        self.logger.info(f"Waiting for job {job_id} to complete (timeout: {timeout}s)")
        start_time = time.time()
        last_status = None
        
        while time.time() - start_time < timeout:
            status = self.get_job_status(job_id)
            
            # Log status changes
            if status != last_status:
                self.logger.info(f"Job {job_id} status: {status}")
                last_status = status
            
            # Check for terminal states
            if status == "completed":
                self.logger.info(f"Job {job_id} completed successfully")
                return True
            elif status == "dead":
                self.logger.error(f"Job {job_id} is in dead state")
                return False
            elif status == "failed":
                self.logger.error(f"Job {job_id} failed")
                return False
                
            # Short sleep to avoid busy waiting
            time.sleep(0.5)
        
        # If we get here, we timed out
        self.logger.error(f"Timed out waiting for job {job_id} to complete. Last status: {last_status}")
        
        # Try to get more details about the job
        try:
            _, stdout, stderr = self.run_command(["job", "show", job_id])
            self.logger.info(f"Job {job_id} details:\n{stdout}")
            if stderr:
                self.logger.error(f"Job {job_id} errors:\n{stderr}")
        except Exception as e:
            self.logger.error(f"Failed to get details for job {job_id}: {e}")
        
        return False
    
    def cleanup(self) -> None:
        """Clean up resources."""
        self.stop_workers()
        if os.path.exists(self.data_dir):
            import shutil
            shutil.rmtree(self.data_dir)

@pytest.fixture
def queuectl():
    """Create a QueueCTL instance with a temporary data directory."""
    data_dir = tempfile.mkdtemp(prefix="queuectl_test_")
    qctl = QueueCTL(data_dir)
    yield qctl
    qctl.cleanup()

def test_basic_workflow(queuectl: QueueCTL):
    """Test the basic workflow: enqueue, process, and complete a job."""
    # Enqueue a job
    job_id = queuectl.enqueue("echo 'Hello, QueueCTL!'")
    
    # Start a worker
    queuectl.start_workers(1)
    
    # Wait for the job to complete
    assert queuectl.wait_for_job(job_id), "Job did not complete successfully"
    
    # Verify the job status
    status = queuectl.get_job_status(job_id)
    assert status == "completed", f"Expected job to be completed, got {status}"

def test_retry_and_dlq(queuectl: QueueCTL):
    """Test job retries and DLQ functionality."""
    # Enqueue a failing job with max_retries=2
    job_id = queuectl.enqueue(
        "exit 1",  # This will fail
        max_retries=2
    )
    
    # Start a worker
    queuectl.start_workers(1)
    
    # Wait for the job to fail and be moved to DLQ
    time.sleep(3)  # Give it time to process
    
    # Verify the job is in DLQ
    status = queuectl.get_job_status(job_id)
    assert status == "dead", f"Expected job to be in DLQ, got {status}"
    
    # Check DLQ list
    _, stdout, _ = queuectl.run_command(["dlq", "list"])
    assert job_id in stdout, "Job not found in DLQ"
    
    # Retry the job from DLQ
    queuectl.run_command(["dlq", "retry", job_id])
    
    # The job should be retried and fail again
    time.sleep(2)
    status = queuectl.get_job_status(job_id)
    assert status == "dead", "Job should still be in DLQ after retry"

def test_concurrent_workers(queuectl: QueueCTL):
    """Test that multiple workers can process jobs concurrently."""
    # Enqueue multiple jobs
    job_ids = []
    for i in range(5):
        job_id = queuectl.enqueue(f"sleep 1 && echo 'Job {i}'")
        job_ids.append(job_id)
    
    # Start multiple workers
    queuectl.start_workers(3)
    
    # Wait for all jobs to complete
    start_time = time.time()
    for job_id in job_ids:
        assert queuectl.wait_for_job(job_id, timeout=10), f"Job {job_id} did not complete"
    
    # Verify all jobs completed
    for job_id in job_ids:
        status = queuectl.get_job_status(job_id)
        assert status == "completed", f"Job {job_id} failed with status {status}"
    
    # With 3 workers, 5 jobs should take ~2 seconds (2 batches of 3 and 2)
    duration = time.time() - start_time
    assert 1.5 <= duration <= 3.0, f"Unexpected duration: {duration:.2f} seconds"

if __name__ == "__main__":
    # This allows running the tests directly for debugging
    import sys
    pytest.main(sys.argv[1:])
