"""Tests for the Job class."""
import time
from datetime import datetime, timedelta, UTC
import pytest

from queuectl.core.job import Job, JobState, Priority


def test_job_initialization():
    """Test job initialization with default values."""
    job = Job(id="test123", command="echo hello")
    
    assert job.id == "test123"
    assert job.command == "echo hello"
    assert job.state == JobState.PENDING
    assert job.attempts == 0
    assert job.max_retries == 3
    assert job.priority == Priority.NORMAL
    assert job.timeout is None
    assert job.run_at is None
    assert isinstance(job.created_at, datetime)
    assert isinstance(job.updated_at, datetime)
    assert job.started_at is None
    assert job.completed_at is None
    assert job.metadata == {}
    assert job.result is None
    assert job.error is None
    assert job.next_retry_at is None
    assert job.output is None


def test_job_mark_processing():
    """Test marking a job as processing."""
    job = Job(id="test123", command="echo hello")
    job.mark_processing()
    
    assert job.state == JobState.PROCESSING
    assert job.attempts == 1
    assert job.started_at is not None
    assert job.updated_at is not None


def test_job_mark_completed():
    """Test marking a job as completed."""
    job = Job(id="test123", command="echo hello")
    job.mark_processing()
    job.mark_completed(result={"exit_code": 0}, output="Hello, World!")
    
    assert job.state == JobState.COMPLETED
    assert job.completed_at is not None
    assert job.result == {"exit_code": 0}
    assert job.output == "Hello, World!"
    assert job.error is None
    assert job.next_retry_at is None


def test_job_mark_failed_no_retries():
    """Test marking a job as failed with no retries left."""
    job = Job(id="test123", command="echo hello", max_retries=0)
    job.mark_processing()
    job.mark_failed("Permanent failure")
    
    assert job.state == JobState.DEAD
    assert job.attempts == 1
    assert job.error == "Permanent failure"
    assert job.completed_at is not None
    assert job.next_retry_at is None


def test_job_to_dict():
    """Test converting a job to a dictionary."""
    job = Job(
        id="test123",
        command="echo hello",
        priority=Priority.HIGH,
        max_retries=5,
        timeout=300,
        metadata={"user": "test"}
    )
    
    job_dict = job.to_dict()
    
    assert job_dict["id"] == "test123"
    assert job_dict["command"] == "echo hello"
    assert job_dict["state"] == "pending"
    assert job_dict["priority"] == 3  # HIGH
    assert job_dict["max_retries"] == 5
    assert job_dict["timeout"] == 300
    assert job_dict["metadata"] == {"user": "test"}
    assert "created_at" in job_dict
    assert "updated_at" in job_dict


def test_job_from_dict():
    """Test creating a job from a dictionary."""
    now = datetime.now(UTC).isoformat()
    job_data = {
        "id": "test123",
        "command": "echo hello",
        "state": "pending",
        "attempts": 0,
        "max_retries": 3,
        "priority": 2,
        "timeout": 300,
        "created_at": now,
        "updated_at": now,
        "metadata": {"user": "test"}
    }
    
    job = Job.from_dict(job_data)
    
    assert job.id == "test123"
    assert job.command == "echo hello"
    assert job.state == JobState.PENDING
    assert job.attempts == 0
    assert job.max_retries == 3
    assert job.priority == Priority.NORMAL
    assert job.timeout == 300
    assert job.metadata == {"user": "test"}
    assert job.created_at.isoformat() == now
    assert job.updated_at.isoformat() == now
