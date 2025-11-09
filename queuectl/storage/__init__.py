"""
Storage module for queuectl.

This module provides persistent storage for jobs and the dead letter queue.
"""
from queuectl.storage.job_store import JobStore

__all__ = ["JobStore"]
