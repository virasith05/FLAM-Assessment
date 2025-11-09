"""Worker management commands for queuectl."""
import os
import signal
import sys
import time
from typing import List, Optional, Dict, Any

import click
from tabulate import tabulate

from queuectl.config import config
from queuectl.storage.job_store import JobStore
from queuectl.workers.worker_pool import WorkerPool, WorkerProcess

# Global worker pool instance
_worker_pool = None

def get_worker_pool(db_path: str = None) -> WorkerPool:
    """Get or create worker pool instance."""
    global _worker_pool
    if _worker_pool is None:
        # Use the provided db_path or get it from config
        db_path = db_path or config.get("db_path")
        if not db_path:
            # Default to a file in the data directory
            data_dir = config.get("data_dir", os.path.join(os.getcwd(), 'queuectl_data'))
            os.makedirs(data_dir, exist_ok=True)
            db_path = os.path.join(data_dir, 'jobs.db')
        
        job_store = JobStore(db_path)
        _worker_pool = WorkerPool(
            num_workers=1,
            job_store=job_store,
            base_delay=config.get("base_delay", 2),
            work_dir=config.get("work_dir", os.getcwd())
        )
    return _worker_pool

@click.group()
def worker():
    """Worker management commands."""
    pass

@worker.command('start')
@click.option('--count', type=int, default=1, help='Number of worker processes to start')
@click.option('--daemonize', is_flag=True, help='Run in background')
@click.option('--foreground', is_flag=True, help='Run in foreground (do not detach)')
@click.pass_context
def start_workers(ctx, count, daemonize, foreground):
    """Start worker processes."""
    from queuectl.config import config
    
    # Get or create data directory
    data_dir = ctx.obj.get("DATA_DIR") or os.path.join(os.getcwd(), 'queuectl_data')
    os.makedirs(data_dir, exist_ok=True)
    
    # Set the database path
    db_path = os.path.join(data_dir, 'jobs.db')
    
    # Update configuration
    config._config["data_dir"] = data_dir
    config._config["db_path"] = db_path
    config._config["work_dir"] = data_dir
    config.save_config()
    
    # Initialize worker pool with explicit database path
    worker_pool = get_worker_pool(db_path=db_path)
    
    # Start the workers
    try:
        worker_pool.start(count)
        
        if daemonize:
            # Write PID file
            pid_file = os.path.join(data_dir, "queuectl.pid")
            with open(pid_file, 'w') as f:
                f.write(str(os.getpid()))
            
            click.echo(f"Started {count} worker(s) in background (PID: {os.getpid()})")
            click.echo(f"Data directory: {data_dir}")
            return
            
        if foreground:
            click.echo(f"Started {count} worker(s) in foreground")
            click.echo(f"Data directory: {data_dir}")
            try:
                # Keep the main process alive
                while True:
                    time.sleep(1)
                    # Check if all workers are still alive
                    if not worker_pool.workers:
                        click.echo("All workers have stopped")
                        break
            except KeyboardInterrupt:
                click.echo("\nStopping workers...")
                worker_pool.stop()
        else:
            click.echo(f"Started {count} worker(s)")
            click.echo(f"Data directory: {data_dir}")
            
    except Exception as e:
        click.echo(f"Error starting workers: {e}", err=True)
        if hasattr(worker_pool, 'stop'):
            worker_pool.stop()
        sys.exit(1)

@worker.command('stop')
@click.option('--all', 'stop_all', is_flag=True, help='Stop all workers')
@click.option('--force', is_flag=True, help='Force stop (SIGKILL)')
@click.argument('worker_ids', nargs=-1)
def stop_workers(stop_all, force, worker_ids):
    """Stop worker processes."""
    worker_pool = get_worker_pool()
    
    if stop_all:
        worker_pool.stop_all(force=force)
        click.echo("Stopped all workers")
    elif worker_ids:
        for worker_id in worker_ids:
            if worker_pool.stop_worker(worker_id, force=force):
                click.echo(f"Stopped worker {worker_id}")
            else:
                click.echo(f"Worker {worker_id} not found", err=True)
    else:
        click.echo("Specify --all or provide worker IDs", err=True)
        sys.exit(1)

@worker.command('status')
@click.pass_context
def worker_status(ctx):
    """Show status of worker processes."""
    try:
        from tabulate import tabulate
        
        # Get the worker pool
        worker_pool = get_worker_pool()
        
        # Check if we can get worker status
        if not hasattr(worker_pool, 'get_worker_status'):
            click.echo("Worker status not available")
            return
            
        workers = worker_pool.get_worker_status()
        
        if not workers:
            click.echo("No active workers")
            return
        
        headers = ["Worker ID", "Status", "PID", "Current Job", "Started At", "Processed"]
        rows = []
        
        for worker in workers:
            current_job = worker.get('current_job', {})
            job_id = current_job.get('id', '')
            job_cmd = current_job.get('command', '')
            job_info = f"{job_id}: {job_cmd[:30]}" if job_id else 'idle'
            
            rows.append([
                worker.get('id', 'N/A'),
                'running' if worker.get('alive', False) else 'dead',
                worker.get('pid', 'N/A'),
                job_info,
                worker.get('started_at', 'N/A'),
                worker.get('processed', 0)
            ])
        
        click.echo(tabulate(rows, headers=headers, tablefmt="psql"))
        
        # Also show database status if available
        data_dir = ctx.obj.get("DATA_DIR")
        if data_dir:
            db_path = os.path.join(os.path.abspath(data_dir), "jobs.db")
            if os.path.exists(db_path):
                db_size = os.path.getsize(db_path) / (1024 * 1024)  # Size in MB
                click.echo(f"\nDatabase: {db_path} ({db_size:.2f} MB)")
        
    except Exception as e:
        click.echo(f"Error getting worker status: {e}", err=True)
        sys.exit(1)

@worker.command('scale')
@click.argument('count', type=int)
def scale_workers(count):
    """Scale the number of worker processes."""
    if count < 1:
        click.echo("Worker count must be at least 1", err=True)
        sys.exit(1)
    
    worker_pool = get_worker_pool()
    current_count = len(worker_pool.workers)
    
    if count > current_count:
        # Start more workers
        worker_pool.start(count - current_count)
        click.echo(f"Added {count - current_count} worker(s)")
    elif count < current_count:
        # Stop some workers
        for _ in range(current_count - count):
            if worker_pool.workers:
                worker = worker_pool.workers.pop()
                worker.terminate()
        click.echo(f"Removed {current_count - count} worker(s)")
    else:
        click.echo("Worker count unchanged")

# DLQ (Dead Letter Queue) commands
@click.group()
def dlq():
    """Dead Letter Queue management commands."""
    pass

@dlq.command('list')
@click.option('--limit', type=int, default=50, help='Maximum number of jobs to show')
def list_dlq(limit):
    """List jobs in the Dead Letter Queue."""
    job_store = JobStore(config.get("db_path"))
    dead_jobs = job_store.get_jobs_by_state(JobState.DEAD, limit=limit)
    
    if not dead_jobs:
        click.echo("No jobs in Dead Letter Queue")
        return
    
    headers = ["ID", "Command", "Error", "Attempts", "Failed At"]
    rows = []
    
    for job in dead_jobs:
        cmd = job.command
        if len(cmd) > 40:
            cmd = cmd[:37] + "..."
            
        error = job.error or "Unknown error"
        if len(error) > 50:
            error = error[:47] + "..."
            
        rows.append([
            job.id,
            cmd,
            error,
            f"{job.attempts}/{job.max_retries}",
            job.updated_at.strftime('%Y-%m-%d %H:%M:%S') if job.updated_at else ''
        ])
    
    print(tabulate(rows, headers=headers, tablefmt="psql"))

@dlq.command('retry')
@click.argument('job_id')
@click.option('--max-retries', type=int, default=None, help='New max retry count')
def retry_job(job_id, max_retries):
    """Retry a job from the Dead Letter Queue."""
    job_store = JobStore(config.get("db_path"))
    job = job_store.get_job(job_id)
    
    if not job:
        click.echo(f"Job {job_id} not found", err=True)
        sys.exit(1)
    
    if job.state != JobState.DEAD:
        click.echo(f"Job {job_id} is not in the Dead Letter Queue", err=True)
        sys.exit(1)
    
    # Requeue the job
    job.requeue(max_retries=max_retries)
    job_store.update_job(job)
    
    click.echo(f"Requeued job {job_id} for retry")

@dlq.command('purge')
@click.option('--older-than', type=int, help='Delete jobs older than X days')
@click.confirmation_option(prompt='Are you sure you want to purge the Dead Letter Queue?')
def purge_dlq(older_than):
    """Purge jobs from the Dead Letter Queue."""
    job_store = JobStore(config.get("db_path"))
    dead_jobs = job_store.get_jobs_by_state(JobState.DEAD)
    
    if not dead_jobs:
        click.echo("No jobs to purge")
        return
    
    count = 0
    cutoff = None
    
    if older_than:
        cutoff = datetime.utcnow() - timedelta(days=older_than)
    
    for job in dead_jobs:
        if not cutoff or job.updated_at < cutoff:
            job_store.delete_job(job.id)
            count += 1
    
    click.echo(f"Purged {count} jobs from Dead Letter Queue")
