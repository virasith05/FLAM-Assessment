import json
from dataclasses import dataclass, field, asdict
from datetime import datetime, UTC
from enum import Enum, IntEnum
from typing import Optional, Dict, Any


class JobState(str, Enum):
    PENDING = "pending"
    PROCESSING = "processing"
    COMPLETED = "completed"
    FAILED = "failed"
    DEAD = "dead"


class Priority(IntEnum):
    LOW = 1
    NORMAL = 2
    HIGH = 3
    URGENT = 4

@dataclass
class Job:
    id: str
    command: str
    state: JobState = JobState.PENDING
    attempts: int = 0
    max_retries: int = 3
    priority: Priority = Priority.NORMAL
    timeout: Optional[int] = None  # in seconds
    run_at: Optional[datetime] = None  # scheduled execution time
    created_at: datetime = field(default_factory=lambda: datetime.now(UTC))
    updated_at: datetime = field(default_factory=lambda: datetime.now(UTC))
    started_at: Optional[datetime] = None
    completed_at: Optional[datetime] = None
    metadata: Dict[str, Any] = field(default_factory=dict)
    result: Optional[Dict[str, Any]] = None
    error: Optional[str] = None
    next_retry_at: Optional[datetime] = None
    output: Optional[str] = None  # Store command output

    def to_dict(self) -> Dict[str, Any]:
        """Convert job to dictionary."""
        data = asdict(self)
        data["state"] = self.state.value
        data["priority"] = self.priority.value if self.priority else None
        data["created_at"] = self.created_at.isoformat()
        data["updated_at"] = self.updated_at.isoformat()
        data["started_at"] = self.started_at.isoformat() if self.started_at else None
        data["completed_at"] = self.completed_at.isoformat() if self.completed_at else None
        data["next_retry_at"] = self.next_retry_at.isoformat() if self.next_retry_at else None
        return data
        
    def mark_processing(self):
        self.state = JobState.PROCESSING
        self.attempts += 1
        self.started_at = datetime.now(UTC)
        self.updated_at = datetime.now(UTC)
        self.next_retry_at = None
        self.error = None
        self.result = None  # Clear previous result
        # Initialize metrics if not exists
        if 'metrics' not in self.metadata:
            self.metadata['metrics'] = {
                'total_runtime': 0,
                'last_attempt_runtime': 0,
                'total_retries': 0
            }

    def mark_completed(self, result: Optional[Dict] = None, output: Optional[str] = None) -> None:
        """Mark the job as completed successfully.

        Args:
            result: Dictionary containing execution details (exit_code, duration, etc.)
            output: The output of the job (truncated to last 10KB if too large)
        """
        self.state = JobState.COMPLETED
        self.completed_at = datetime.now(UTC)
        self.updated_at = datetime.now(UTC)
        self.result = result or {}

        # Store output, but limit size to prevent DB bloat
        if output and len(output) > 10000:  # 10KB limit
            output = "[Output truncated due to size]\n" + output[-10000:]
        self.output = output

        self.error = None
        self.next_retry_at = None
        self.metadata.setdefault('completed_at', self.completed_at.isoformat())
        self.metadata.setdefault('duration',
            (self.completed_at - (self.started_at or self.created_at)).total_seconds()
        )

    def mark_failed(self, error: str, backoff_seconds: int = 0, output: Optional[str] = None) -> None:
        """Mark the job as failed and schedule a retry if applicable.

        Args:
            error: Error message describing the failure
            backoff_seconds: Number of seconds to wait before retrying
            output: Optional output from the failed job
        """
        self.state = JobState.FAILED
        self.updated_at = datetime.now(UTC)
        self.error = error

        # Store output, but limit size to prevent DB bloat
        if output and len(output) > 10000:  # 10KB limit
            output = "[Output truncated due to size]\n" + output[-10000:]
        self.output = output

        # Update metadata with failure information
        self.metadata.setdefault('failures', []).append({
            'attempt': self.attempts,
            'error': error,
            'timestamp': self.updated_at.isoformat(),
            'next_retry_at': (datetime.now(UTC) + timedelta(seconds=backoff_seconds)).isoformat()
                            if backoff_seconds > 0 else None
        })

        if self.attempts >= self.max_retries:
            self.mark_dead(error, output)
        elif backoff_seconds > 0:
            self.next_retry_at = datetime.now(UTC) + timedelta(seconds=backoff_seconds)
            self.metadata['next_retry_at'] = self.next_retry_at.isoformat()

    def mark_dead(self, error: str, output: Optional[str] = None) -> None:
        """Mark the job as dead (permanently failed).

        Args:
            error: Error message describing the final failure
            output: Optional output from the final failed attempt
        """
        self.state = JobState.DEAD
        self.completed_at = datetime.now(UTC)
        self.updated_at = datetime.now(UTC)
        self.error = error

        # Store output, but limit size to prevent DB bloat
        if output and len(output) > 10000:  # 10KB limit
            output = "[Output truncated due to size]\n" + output[-10000:]
        self.output = output

        # Update metadata with final failure information
        self.metadata.setdefault('failures', []).append({
            'attempt': self.attempts,
            'error': f"Job moved to DLQ: {error}",
            'timestamp': self.updated_at.isoformat()
        })
        self.metadata['final_state'] = 'dead'
        self.metadata['completed_at'] = self.completed_at.isoformat()

        # Calculate and store total duration of all attempts
        if self.started_at:
            # Ensure both datetimes are timezone-aware before subtraction
            completed = self.completed_at.replace(tzinfo=UTC) if self.completed_at.tzinfo is None else self.completed_at
            started = self.started_at.replace(tzinfo=UTC) if self.started_at.tzinfo is None else self.started_at
            total_duration = (completed - started).total_seconds()
            self.metadata['total_duration'] = total_duration

    def should_retry(self) -> bool:
        """Check if job should be retried."""
        if self.state != JobState.FAILED:
            return False
        if self.attempts >= self.max_retries:
            return False
        if not self.next_retry_at:
            return True
        now = datetime.now(UTC)
        next_retry = self.next_retry_at.replace(tzinfo=UTC) if self.next_retry_at and self.next_retry_at.tzinfo is None else self.next_retry_at
        return now >= next_retry

    def is_ready_to_run(self) -> bool:
        """Check if job is ready to be executed (considering scheduled time)."""
        if self.state != JobState.PENDING:
            return False
        now = datetime.now(UTC)
        run_at = self.run_at.replace(tzinfo=UTC) if self.run_at and self.run_at.tzinfo is None else self.run_at
        if run_at and now < run_at:
            return False
        return True

    def is_timed_out(self) -> bool:
        """Check if job has exceeded its timeout."""
        if not self.timeout or not self.started_at:
            return False
        return (datetime.utcnow() - self.started_at).total_seconds() > self.timeout

    def calculate_backoff(self, base_delay: int = 2) -> int:
        """Calculate backoff delay in seconds using exponential backoff."""
        return int(base_delay ** self.attempts)

    @classmethod
    def from_dict(cls, data: Dict[str, Any]) -> 'Job':
        """Create job from dictionary."""
        # Handle datetime strings
        time_fields = [
            "created_at", "updated_at", "next_retry_at",
            "started_at", "completed_at", "run_at"
        ]

        processed_data = {}
        for key, value in data.items():
            if key in time_fields and value is not None:
                if isinstance(value, str):
                    processed_data[key] = datetime.fromisoformat(value)
                elif isinstance(value, (int, float)):
                    processed_data[key] = datetime.fromtimestamp(value)
                else:
                    processed_data[key] = value
            else:
                processed_data[key] = value

        # Create job instance
        job = cls(
            id=processed_data["id"],
            command=processed_data["command"],
            state=JobState(processed_data.get("state", JobState.PENDING)),
            attempts=processed_data.get("attempts", 0),
            max_retries=processed_data.get("max_retries", 3),
            priority=Priority(processed_data.get("priority", Priority.NORMAL)),
            timeout=processed_data.get("timeout"),
            run_at=processed_data.get("run_at"),
            created_at=processed_data.get("created_at", datetime.now(UTC)),
            updated_at=processed_data.get("updated_at", datetime.now(UTC)),
            started_at=processed_data.get("started_at"),
            completed_at=processed_data.get("completed_at"),
            metadata=processed_data.get("metadata", {}),
            result=processed_data.get("result"),
            error=processed_data.get("error"),
            next_retry_at=processed_data.get("next_retry_at"),
            output=processed_data.get("output"),
        )
        return job

    def to_json(self) -> str:
        """Convert job to JSON string."""
        return json.dumps(self.to_dict(), indent=2)

    @classmethod
    def from_json(cls, json_str: str) -> 'Job':
        """Create job from JSON string."""
        return cls.from_dict(json.loads(json_str))
        
    def is_ready_to_run(self) -> bool:
        """Check if job is ready to be executed (considering scheduled time)."""
        if self.state != JobState.PENDING:
            return False
        if self.run_at and datetime.utcnow().timestamp() < self.run_at.timestamp():
            return False
        return True
        
    def is_timed_out(self) -> bool:
        """Check if job has exceeded its timeout."""
        if not self.timeout or not self.started_at:
            return False
        return (datetime.utcnow() - self.started_at).total_seconds() > self.timeout

    def calculate_backoff(self, base_delay: int = 2) -> int:
        """Calculate backoff delay in seconds using exponential backoff."""
        return int(base_delay ** self.attempts)
