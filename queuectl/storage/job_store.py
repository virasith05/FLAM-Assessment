import json
import os
import sqlite3
import tempfile
import uuid
from pathlib import Path
from typing import Dict, List, Optional, Set, Tuple, Union, Any
from urllib.parse import urlparse
from filelock import FileLock

from queuectl.core.job import Job, JobState


class JobStore:
    """Persistent storage for jobs using either SQLite or file-based storage."""
    
    def __init__(self, data_dir_or_url: str = "~/.queuectl"):
        """Initialize job store with data directory or SQLite URL.
        
        Args:
            data_dir_or_url: Either a filesystem path, SQLite URL (sqlite:///path/to/db),
                           or ':memory:' for in-memory database
        """
        # Check for in-memory database
        if data_dir_or_url == ':memory:':
            # Create a temporary directory for job data
            temp_dir = Path(tempfile.mkdtemp(prefix="queuectl_"))
            self.data_dir = temp_dir / "data"
            self.jobs_dir = temp_dir / "jobs"
            self.lock_file = temp_dir / "queue.lock"
            
            # Create directories if they don't exist
            self.data_dir.mkdir(parents=True, exist_ok=True)
            self.jobs_dir.mkdir(parents=True, exist_ok=True)
            
            # Initialize SQLite in-memory database
            self._init_sqlite(':memory:')
            self._use_sqlite = True
        # Check if this is an SQLite URL
        elif data_dir_or_url.startswith('sqlite:///'):
            # Extract the path from the URL
            db_path = data_dir_or_url[10:]  # Remove 'sqlite:///'
            # Handle Windows paths if needed
            if db_path.startswith('/'):
                db_path = db_path[1:]
            
            # Create a temporary directory for job data
            temp_dir = Path(tempfile.mkdtemp(prefix="queuectl_"))
            self.data_dir = temp_dir / "data"
            self.jobs_dir = temp_dir / "jobs"
            self.lock_file = temp_dir / "queue.lock"
            
            # Create directories if they don't exist
            self.data_dir.mkdir(parents=True, exist_ok=True)
            self.jobs_dir.mkdir(parents=True, exist_ok=True)
            
            # Initialize SQLite database
            self._init_sqlite(db_path)
            self._use_sqlite = True
        else:
            # Use file-based storage
            self.data_dir = Path(data_dir_or_url).expanduser().absolute()
            self.jobs_dir = self.data_dir / "jobs"
            self.lock_file = self.data_dir / "queue.lock"
            
            # Create directories if they don't exist
            self.jobs_dir.mkdir(parents=True, exist_ok=True)
            self._use_sqlite = False
        
        # In-memory index of job IDs by state
        self._state_index: Dict[JobState, Set[str]] = {
            state: set() for state in JobState
        }
        
        if not self._use_sqlite:
            self._load_index()
    
    def __del__(self):
        try:
            self.close()
        except Exception:
            # Ignore any errors during cleanup
            pass
    
    def _setup_database(self):
        """Set up the database tables if they don't exist."""
        # Ensure directory exists for file-based databases
        if self.db_path and self.db_path != ':memory:' and not self.db_path.startswith('sqlite:'):
            db_dir = os.path.dirname(self.db_path)
            if db_dir and not os.path.exists(db_dir):
                os.makedirs(db_dir, exist_ok=True)
        
        self._get_connection()
        
        with self._conn:
            self._conn.execute("""
                CREATE TABLE IF NOT EXISTS jobs (
                    id TEXT PRIMARY KEY,
                    data TEXT NOT NULL,
                    state TEXT NOT NULL,
                    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
                )
            """)
            self._conn.execute("""
                CREATE INDEX IF NOT EXISTS idx_jobs_state 
                ON jobs (state)
            """)
    
    def _get_connection(self):
        """Get a connection to the SQLite database."""
        if not self._conn:
            self._conn = sqlite3.connect(self.db_path)
    
    def close(self) -> None:
        """Close any open resources."""
        if hasattr(self, '_conn'):
            self._conn.close()
        
        # For SQLite, clean up temporary directory
        if hasattr(self, '_temp_dir') and hasattr(self, 'data_dir'):
            try:
                # Remove the temporary directory and all its contents
                import shutil
                shutil.rmtree(self.data_dir.parent, ignore_errors=True)
            except Exception as e:
                print(f"Warning: Failed to clean up temporary directory: {e}")
    
    def _load_index(self) -> None:
        """Load job index from the filesystem."""
        index_file = self.data_dir / "index.json"
        if index_file.exists():
            with open(index_file, 'r') as f:
                data = json.load(f)
                for state, job_ids in data.items():
                    self._state_index[JobState(state)] = set(job_ids)
        
        # Load existing jobs into memory
        self._load_jobs()
    
    def _load_jobs(self) -> None:
        """Load all jobs from disk into memory."""
        if self._use_sqlite:
            with self._conn:
                cursor = self._conn.execute("SELECT id, data, state FROM jobs")
                for row in cursor.fetchall():
                    job_id, job_data, state = row
                    job = Job.from_dict(json.loads(job_data))
                    self._state_index[JobState(state)].add(job_id)
        else:
            for job_file in self.jobs_dir.glob("*.json"):
                try:
                    with open(job_file, 'r') as f:
                        job_data = json.load(f)
                        job = Job.from_dict(job_data)
                        self._state_index[job.state].add(job.id)
                except (json.JSONDecodeError, KeyError, ValueError) as e:
                    # Skip invalid job files
                    print(f"Warning: Failed to load job from {job_file}: {e}")
                    continue
    
    def _save_index(self) -> None:
        """Save the job index to disk."""
        if not self._use_sqlite:
            index_file = self.data_dir / "index.json"
            with open(index_file, 'w') as f:
                json.dump(
                    {state.value: list(job_ids) for state, job_ids in self._state_index.items()},
                    f,
                    indent=2
                )
    
    def _get_job_path(self, job_id: str) -> Path:
        """Get the file path for a job."""
        return self.jobs_dir / f"{job_id}.json"
    
    def add_job(self, job: Job) -> None:
        """Add a new job to the store."""
        job_dict = job.to_dict()
        
        if self._use_sqlite:
            with self._conn:
                self._conn.execute(
                    "INSERT INTO jobs (id, data, state) VALUES (?, ?, ?)",
                    (job.id, json.dumps(job_dict), job.state.value)
                )
        else:
            job_file = self.jobs_dir / f"{job.id}.json"
            with open(job_file, 'w') as f:
                json.dump(job_dict, f, indent=2)
        
        self._state_index[job.state].add(job.id)
    
    def create_job(self, command: str, max_retries: int = 3, metadata: Optional[dict] = None) -> Job:
        """Create a new job.
        
        Args:
            command: The command to execute
            max_retries: Maximum number of retry attempts
            metadata: Optional metadata for the job
            
        Returns:
            The created job
        """
        job_id = str(uuid.uuid4())
        job = Job(
            id=job_id,
            command=command,
            max_retries=max_retries,
            metadata=metadata or {}
        )
        
        with FileLock(str(self.lock_file)):
            self.add_job(job)
        
        return job
    
    def get_job(self, job_id: str) -> Optional[Job]:
        """Get a job by ID."""
        if self._use_sqlite:
            with self._conn:
                cursor = self._conn.execute(
                    "SELECT data FROM jobs WHERE id = ?",
                    (job_id,)
                )
                row = cursor.fetchone()
                if row:
                    return Job.from_dict(json.loads(row[0]))
                return None
        else:
            job_file = self.jobs_dir / f"{job_id}.json"
            if job_file.exists():
                with open(job_file, 'r') as f:
                    return Job.from_dict(json.load(f))
            return None
    
    def update_job(self, job: Job) -> bool:
        """Update an existing job in the store.
        
        Returns:
            bool: True if the job was updated successfully, False otherwise
        """
        try:
            job_dict = job.to_dict()
            
            if self._use_sqlite:
                with self._conn:
                    # First, get the old state to update the index
                    cursor = self._conn.execute(
                        "SELECT state FROM jobs WHERE id = ?",
                        (job.id,)
                    )
                    old_state_row = cursor.fetchone()
                    
                    # Check if job exists
                    if not old_state_row:
                        # Job doesn't exist, insert it
                        self.conn.execute(
                            "INSERT INTO jobs (id, data, state) VALUES (?, ?, ?)",
                            (job.id, json.dumps(job_dict), job.state.value)
                        )
                        self.logger.info(f"Inserted new job {job.id} with state {job.state}")
                    else:
                        # Update the job data
                        self.conn.execute(
                            "UPDATE jobs SET data = ?, state = ?, updated_at = CURRENT_TIMESTAMP WHERE id = ?",
                            (json.dumps(job_dict), job.state.value, job.id)
                        )
                        self.logger.debug(f"Updated job {job.id} with state {job.state}")
                    
                    # Update the index if the state changed
                    if not old_state_row or old_state_row[0] != job.state.value:
                        if old_state_row:
                            old_state = JobState(old_state_row[0])
                            self._state_index[old_state].discard(job.id)
                        self._state_index[job.state].add(job.id)
                    
                    # Commit the transaction
                    self.conn.commit()
                    return True
            else:
                # For file-based storage, just write the updated file
                job_file = self.jobs_dir / f"{job.id}.json"
                with open(job_file, 'w') as f:
                    json.dump(job_dict, f, indent=2)
                
                # Update the index if needed
                for state, job_ids in self._state_index.items():
                    if job.id in job_ids and state != job.state:
                        job_ids.discard(job.id)
                        self._state_index[job.state].add(job.id)
                        break
                
                self._save_index()
                return True
                
        except Exception as e:
            self.logger.error(f"Failed to update job {job.id}: {e}")
            return False
    
    def delete_job(self, job_id: str) -> bool:
        """Delete a job."""
        if self._use_sqlite:
            with self.conn:
                cursor = self.conn.execute(
                    "DELETE FROM jobs WHERE id = ?",
                    (job_id,)
                )
                if cursor.rowcount > 0:
                    for state, job_ids in self._state_index.items():
                        if job_id in job_ids:
                            job_ids.discard(job_id)
                            break
                    return True
                return False
        else:
            job_file = self.jobs_dir / f"{job_id}.json"
            if job_file.exists():
                job_file.unlink()
                for state, job_ids in self._state_index.items():
                    if job_id in job_ids:
                        job_ids.discard(job_id)
                        break
                self._save_index()
                return True
            return False
    
    def get_jobs_by_state(self, state: JobState) -> List[Job]:
        """Get all jobs in the specified state."""
        if self._use_sqlite:
            with self.conn:
                cursor = self.conn.execute(
                    "SELECT data FROM jobs WHERE state = ?",
                    (state.value,)
                )
                return [Job.from_dict(json.loads(row[0])) for row in cursor.fetchall()]
        else:
            jobs = []
            for job_id in self._state_index[state]:
                job = self.get_job(job_id)
                if job:
                    jobs.append(job)
            return jobs
    
    def get_next_pending_job(self) -> Optional[Job]:
        """Get the next pending job, ordered by priority and creation time."""
        if self._use_sqlite:
            with self.conn:
                cursor = self.conn.execute("""
                    SELECT data FROM jobs 
                    WHERE state = ? 
                    ORDER BY json_extract(data, '$.priority') DESC, created_at
                    LIMIT 1
                """, (JobState.PENDING.value,))
                row = cursor.fetchone()
                if row:
                    return Job.from_dict(json.loads(row[0]))
                return None
        else:
            # For file-based storage, we need to load all pending jobs and sort them
            pending_jobs = []
            for job_id in self._state_index[JobState.PENDING]:
                job = self.get_job(job_id)
                if job:
                    pending_jobs.append(job)
            
            if not pending_jobs:
                return None
                
            # Sort by priority (descending) and creation time (ascending)
            pending_jobs.sort(key=lambda j: (-j.priority, j.created_at))
            return pending_jobs[0]
    
    def list_jobs(self, states: Optional[List[JobState]] = None, order_by: Optional[List[str]] = None) -> List[Job]:
        """List jobs with optional filtering and ordering.
        
        Args:
            states: List of job states to filter by. If None, all states are included.
            order_by: List of fields to order by. Prefix with '-' for descending order.
                    
        Returns:
            List of jobs matching the criteria.
        """
        if self._use_sqlite:
            with self.conn:
                # Build the query
                query = "SELECT data FROM jobs"
                params = []
                
                # Add state filter if provided
                if states:
                    state_values = [s.value for s in states]
                    placeholders = ",".join(["?"] * len(state_values))
                    query += f" WHERE state IN ({placeholders})"
                    params.extend(state_values)
                
                # Add ordering
                if order_by:
                    order_clauses = []
                    for field in order_by:
                        if field.startswith('-'):
                            field = field[1:]
                            order_clauses.append(f"json_extract(data, '$.{field}') DESC")
                        else:
                            order_clauses.append(f"json_extract(data, '$.{field}') ASC")
                    
                    if order_clauses:
                        query += " ORDER BY " + ", ".join(order_clauses)
                
                cursor = self.conn.execute(query, params)
                return [Job.from_dict(json.loads(row[0])) for row in cursor.fetchall()]
        else:
            # For file-based storage, we need to load all jobs and filter/sort in memory
            jobs = []
            for job_id in set().union(*[self._state_index.get(state, set()) for state in (states or list(JobState))]):
                job = self.get_job(job_id)
                if job:
                    jobs.append(job)
            
            # Apply ordering
            if order_by:
                def get_sort_key(job: Job) -> tuple:
                    key = []
                    for field in order_by:
                        reverse = False
                        if field.startswith('-'):
                            field = field[1:]
                            reverse = True
                        
                        value = getattr(job, field, None)
                        if isinstance(value, (int, float)):
                            # For numeric fields, we can sort directly
                            key.append(-value if reverse else value)
                        else:
                            # For other fields, use string representation
                            str_val = str(value or '').lower()
                            if reverse:
                                # For reverse sorting, we'll use the negative of each character code
                                reversed_str = ''.join(chr(0x10ffff - ord(c) if c.isprintable() else 0x10ffff) for c in str_val)
                                key.append(reversed_str)
                            else:
                                key.append(str_val)
                    return tuple(key)
                
                jobs.sort(key=get_sort_key)
            
            return jobs
    
    def get_retryable_jobs(self) -> List[Job]:
        """Get all jobs that are ready to be retried."""
        retryable = []
        for job_id in list(self._state_index[JobState.FAILED]):
            job = self.get_job(job_id)
            if job and job.should_retry():
                retryable.append(job)
        return retryable
    
    def cleanup_old_jobs(self, days: int = 7) -> int:
        """Clean up old completed jobs.
        
        Args:
            days: Number of days of history to keep
            
        Returns:
            Number of jobs deleted
        """
        from datetime import datetime, timedelta
        
        cutoff = datetime.utcnow() - timedelta(days=days)
        deleted = 0
        
        for job_id in list(self._state_index[JobState.COMPLETED]):
            job = self.get_job(job_id)
            if job and job.updated_at < cutoff:
                if self.delete_job(job_id):
                    deleted += 1
                    
        return deleted
