"""CLI commands for queuectl."""
import json
import logging
import os
import signal
import sys
import time
from datetime import datetime
from pathlib import Path
from typing import List, Optional, Dict, Any, Tuple, Callable

import click
from tabulate import tabulate

from queuectl.config import config
from queuectl.core.job import Job, JobState, Priority
from queuectl.storage.job_store import JobStore
from queuectl.workers.worker_pool import WorkerPool

# Set up logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger("queuectl")

# Global worker pool instance
_worker_pool = None


def get_worker_pool() -> WorkerPool:
    """Get or create worker pool instance."""
    global _worker_pool
    if _worker_pool is None:
        job_store = JobStore(config.get("db_path"))
        _worker_pool = WorkerPool(
            num_workers=1,
            job_store=job_store,
            base_delay=config.get("base_delay"),
            work_dir=config.get("work_dir")
        )
    return _worker_pool


def print_table(headers: List[str], rows: List[tuple], fmt: str = "psql") -> None:
    """Print tabular data."""
    if not rows:
        click.echo("No data to display")
        return
    click.echo(tabulate(rows, headers=headers, tablefmt=fmt))


@click.group()
@click.option('--debug/--no-debug', default=False, help='Enable debug logging')
@click.pass_context
def cli(ctx, debug):
    """QueueCTL - A CLI-based background job queue system."""
    if debug:
        logger.setLevel(logging.DEBUG)
        logging.getLogger().setLevel(logging.DEBUG)
    ctx.ensure_object(dict)
    ctx.obj['DEBUG'] = debug


# Job commands
@cli.group()
def job():
    """Job management commands."""
    pass


@job.command('enqueue')
@click.argument('command', required=False)
@click.option('--priority', type=click.Choice(['low', 'normal', 'high', 'urgent'], case_sensitive=False),
              default='normal', help='Job priority')
@click.option('--max-retries', type=int, default=None, help='Maximum number of retry attempts')
@click.option('--timeout', type=int, default=None, help='Job timeout in seconds')
@click.option('--metadata', help='JSON string of metadata')
@click.option('--file', type=click.File('r'), help='Read job definition from file')
def enqueue_job(command, priority, max_retries, timeout, metadata, file):
    """Enqueue a new job."""
    job_store = JobStore(config.get("db_path"))
    
    if file:
        # Read job from file
        try:
            job_data = json.load(file)
            command = job_data.get('command', '')
            priority = job_data.get('priority', priority)
            max_retries = job_data.get('max_retries', max_retries or config.get('max_retries'))
            timeout = job_data.get('timeout', timeout)
            metadata = job_data.get('metadata', {})
            if isinstance(metadata, str):
                try:
                    metadata = json.loads(metadata)
                except json.JSONDecodeError:
                    metadata = {'raw_metadata': metadata}
        except json.JSONDecodeError:
            click.echo(f"Error: Invalid JSON in file {file.name}", err=True)
            sys.exit(1)
    
    if not command and not file:
        click.echo("Error: Either COMMAND or --file must be provided", err=True)
        sys.exit(1)
    
    # Parse metadata if provided as string
    meta = {}
    if metadata:
        try:
            if isinstance(metadata, str):
                meta = json.loads(metadata)
            else:
                meta = metadata
        except json.JSONDecodeError:
            click.echo("Warning: Invalid JSON metadata, storing as string", err=True)
            meta = {'raw_metadata': str(metadata)}
    
    # Create and enqueue job
    job = Job(
        id=f"job_{int(time.time())}_{os.urandom(4).hex()}",
        command=command,
        priority=Priority[priority.upper()],
        max_retries=max_retries or config.get('max_retries'),
        timeout=timeout,
        metadata=meta
    )
    
    job_store.add_job(job)
    click.echo(f"Enqueued job {job.id}")


@job.command('list')
@click.option('--state', type=click.Choice([s.value for s in JobState]), help='Filter by job state')
@click.option('--limit', type=int, default=50, help='Maximum number of jobs to show')
@click.option('--all', 'show_all', is_flag=True, help='Show all jobs (including completed)')
def list_jobs(state, limit, show_all):
    """List jobs."""
    job_store = JobStore(config.get("db_path"))
    
    if state:
        jobs = job_store.get_jobs_by_state(JobState(state), limit=limit)
    elif show_all:
        jobs = job_store.get_jobs(limit=limit)
    else:
        # Show pending and processing jobs by default
        jobs = job_store.get_jobs_by_state(JobState.PENDING, limit=limit)
        jobs.extend(job_store.get_jobs_by_state(JobState.PROCESSING, limit=limit))
    
    if not jobs:
        click.echo("No jobs found")
        return
    
    headers = ["ID", "State", "Command", "Attempts", "Created At", "Updated At"]
    rows = []
    
    for job in jobs:
        # Truncate long commands for display
        cmd = job.command
        if len(cmd) > 50:
            cmd = cmd[:47] + "..."
            
        rows.append([
            job.id,
            job.state.value,
            cmd,
            f"{job.attempts}/{job.max_retries}",
            job.created_at.strftime('%Y-%m-%d %H:%M:%S'),
            job.updated_at.strftime('%Y-%m-%d %H:%M:%S') if job.updated_at else ''
        ])
    
    print_table(headers, rows)


@job.command('show')
@click.argument('job_id')
def show_job(job_id):
    """Show details of a specific job."""
    job_store = JobStore(config.get("db_path"))
    job = job_store.get_job(job_id)
    
    if not job:
        click.echo(f"Job {job_id} not found", err=True)
        sys.exit(1)
    
    # Prepare job data for display
    job_data = job.to_dict()
    
    # Format timestamps
    for time_field in ['created_at', 'updated_at', 'started_at', 'completed_at', 'next_retry_at']:
        if job_data.get(time_field):
            job_data[time_field] = job_data[time_field].strftime('%Y-%m-%d %H:%M:%S %Z')
    
    # Print job details
    click.echo(f"Job ID: {job.id}")
    click.echo(f"Command: {job.command}")
    click.echo(f"State: {job.state.value}")
    click.echo(f"Priority: {job.priority.name if job.priority else 'NORMAL'}")
    click.echo(f"Attempts: {job.attempts}/{job.max_retries}")
    
    if job.timeout:
        click.echo(f"Timeout: {job.timeout} seconds")
    if job.run_at:
        click.echo(f"Scheduled at: {job.run_at.strftime('%Y-%m-%d %H:%M:%S %Z')}")
    if job.started_at:
        click.echo(f"Started at: {job.started_at.strftime('%Y-%m-%d %H:%M:%S %Z')}")
    if job.completed_at:
        click.echo(f"Completed at: {job.completed_at.strftime('%Y-%m-%d %H:%M:%S %Z')}")
    if job.next_retry_at:
        click.echo(f"Next retry at: {job.next_retry_at.strftime('%Y-%m-%d %H:%M:%S %Z')}")
    
    if job.error:
        click.echo("\nError:")
        click.echo(f"  {job.error}")
    
    if job.output:
        click.echo("\nOutput:")
        click.echo(job.output)
    
    if job.metadata:
        click.echo("\nMetadata:")
        click.echo(json.dumps(job.metadata, indent=2))


@job.command('cancel')
@click.argument('job_id')
def cancel_job(job_id):
    """Cancel a pending or running job."""
    job_store = JobStore(config.get("db_path"))
    job = job_store.get_job(job_id)
    
    if not job:
        click.echo(f"Job {job_id} not found", err=True)
        sys.exit(1)
    
    if job.state not in (JobState.PENDING, JobState.PROCESSING):
        click.echo(f"Cannot cancel job in state {job.state.value}", err=True)
        sys.exit(1)
    
    job.state = JobState.FAILED
    job.error = "Job was canceled by user"
    job.completed_at = datetime.utcnow()
    job.updated_at = datetime.utcnow()
    
    job_store.update_job(job)
    click.echo(f"Canceled job {job_id}")


# Worker commands
@cli.group()
def worker():
    """Worker management commands."""
    pass


@worker.command('start')
@click.option('--count', type=int, default=1, help='Number of worker processes to start')
@click.option('--daemonize', is_flag=True, help='Run in background')
def start_workers(count, daemonize):
    """Start worker processes."""
    if daemonize:
        # TODO: Implement daemonization
        click.echo("Daemon mode not yet implemented", err=True)
        return
    
    worker_pool = get_worker_p()
