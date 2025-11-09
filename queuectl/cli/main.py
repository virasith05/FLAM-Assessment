"""Main CLI module for queuectl."""
import json
import logging
import os
import sys
from pathlib import Path
from typing import Optional

import click

from queuectl.core.job import JobState

from queuectl.cli.commands import cli as commands_cli
from queuectl.cli.worker_commands import worker, dlq
from queuectl.config import config

# Global state
CONTEXT_SETTINGS = {
    "help_option_names": ["-h", "--help"],
    "max_content_width": 100,
}

# Main CLI group
@click.group(context_settings=CONTEXT_SETTINGS)
@click.version_option(version="0.1.0", prog_name="queuectl")
@click.option(
    "--config-dir",
    type=click.Path(file_okay=False, writable=True, resolve_path=True),
    default="~/.config/queuectl",
    help="Directory containing configuration files",
    envvar="QUEUECTL_CONFIG_DIR",
)
@click.option(
    "--data-dir",
    type=click.Path(file_okay=False, writable=True, resolve_path=True),
    default="~/.local/share/queuectl",
    help="Directory to store queue data",
    envvar="QUEUECTL_DATA_DIR",
)
@click.option(
    "--verbose", "-v",
    count=True,
    help="Increase verbosity (can be used multiple times)",
)
@click.option(
    "--debug",
    is_flag=True,
    help="Enable debug mode (overrides --verbose)",
)
@click.pass_context
def cli(
    ctx: click.Context,
    config_dir: str,
    data_dir: str,
    verbose: int,
    debug: bool,
) -> None:
    """QueueCTL - A CLI-based background job queue system.
    
    QueueCTL allows you to manage background jobs with features like:
    - Job queuing and prioritization
    - Worker process management
    - Automatic retries with exponential backoff
    - Dead Letter Queue for failed jobs
    - Persistent storage
    """
    # Set up logging
    log_level = logging.INFO
    if debug:
        log_level = logging.DEBUG
    elif verbose > 0:
        log_level = max(10, 30 - (verbose * 10))  # 30=WARNING, 20=INFO, 10=DEBUG
    
    logging.basicConfig(
        level=log_level,
        format="%(asctime)s - %(name)s - %(levelname)s - %(message)s",
    )
    
    # Ensure directories exist
    config_path = Path(config_dir).expanduser().absolute()
    data_path = Path(data_dir).expanduser().absolute()
    
    config_path.mkdir(parents=True, exist_ok=True)
    data_path.mkdir(parents=True, exist_ok=True)
    
    # Update config with paths
    config.set("work_dir", str(data_path / "work"))
    config.set("db_path", str(data_path / "jobs.db"))
    
    # Save config for future use
    config.save_config()
    
    # Initialize job store
    from queuectl.storage.job_store import JobStore
    db_path = str((data_path / "jobs.db").absolute())  # Convert to absolute path string
    job_store = JobStore(db_path)
    
    # Store in context
    ctx.ensure_object(dict)
    ctx.obj["CONFIG"] = config
    ctx.obj["DATA_DIR"] = data_path
    ctx.obj["JOB_STORE"] = job_store


# Job commands
@cli.group("job")
def job() -> None:
    """Manage jobs."""
    pass


@job.command("enqueue")
@click.argument("job_data", type=click.File('r'), default=sys.stdin)
@click.option(
    "--max-retries",
    type=int,
    default=3,
    help="Maximum number of retry attempts",
)
@click.pass_context
def enqueue_job(ctx: click.Context, job_data: click.File, max_retries: int) -> None:
    """Enqueue a new job."""
    try:
        data = json.load(job_data)
        
        # Validate required fields
        if not isinstance(data, dict):
            raise click.UsageError("Job data must be a JSON object")
            
        command = data.get("command")
        if not command or not isinstance(command, str):
            raise click.UsageError("Job must have a 'command' field")
        
        # Create job
        job_store = ctx.obj["JOB_STORE"]
        job = job_store.create_job(
            command=command,
            max_retries=max_retries,
            metadata={
                "enqueued_by": os.environ.get("USER", "unknown"),
                **data.get("metadata", {}),
            }
        )
        
        click.echo(f"Enqueued job {job.id}")
        
    except json.JSONDecodeError:
        raise click.UsageError("Invalid JSON input")
    except Exception as e:
        raise click.ClickException(str(e))


@job.command("list")
@click.option(
    "--state",
    type=click.Choice([s.value for s in JobState]),
    help="Filter jobs by state",
)
@click.option(
    "--limit",
    type=int,
    default=100,
    help="Maximum number of jobs to show",
)
@click.option(
    "--format",
    type=click.Choice(["table", "json"]),
    default="table",
    help="Output format",
)
@click.pass_context
def list_jobs(
    ctx: click.Context,
    state: Optional[str],
    limit: int,
    format: str,
) -> None:
    """List jobs."""
    job_store = ctx.obj["JOB_STORE"]
    
    if state:
        jobs = job_store.get_jobs_by_state(JobState(state))
    else:
        jobs = []
        for job_state in JobState:
            jobs.extend(job_store.get_jobs_by_state(job_state))
    
    # Sort by creation time (newest first)
    jobs.sort(key=lambda j: j.created_at, reverse=True)
    
    # Apply limit
    jobs = jobs[:limit]
    
    if format == "json":
        click.echo(json.dumps([j.to_dict() for j in jobs], indent=2))
    else:
        # Format as table
        from tabulate import tabulate
        
        table = []
        for job in jobs:
            table.append([
                job.id[:8],
                job.state.value,
                job.command[:50] + ("..." if len(job.command) > 50 else ""),
                job.attempts,
                job.max_retries,
                job.created_at.strftime("%Y-%m-%d %H:%M:%S"),
            ])
        
        headers = ["ID", "State", "Command", "Attempts", "Max Retries", "Created"]
        click.echo(tabulate(table, headers=headers, tablefmt="grid"))


@job.command("show")
@click.argument("job_id")
@click.pass_context
def show_job(ctx: click.Context, job_id: str) -> None:
    """Show details of a specific job."""
    job_store = ctx.obj["JOB_STORE"]
    job = job_store.get_job(job_id)
    
    if not job:
        raise click.ClickException(f"Job {job_id} not found")
    
    click.echo(json.dumps(job.to_dict(), indent=2, default=str))


# Import worker commands
from .worker_commands import worker as worker_commands

# Register worker commands
cli.add_command(worker_commands, name="worker")

# DLQ commands
@cli.group("dlq")
def dlq() -> None:
    """Manage Dead Letter Queue."""
    pass


@dlq.command("list")
@click.option(
    "--limit",
    type=int,
    default=50,
    help="Maximum number of jobs to show",
)
@click.pass_context
def list_dlq_jobs(ctx: click.Context, limit: int) -> None:
    """List jobs in the Dead Letter Queue."""
    job_store = ctx.obj["JOB_STORE"]
    dead_jobs = job_store.get_jobs_by_state(JobState.DEAD)
    
    # Sort by update time (newest first)
    dead_jobs.sort(key=lambda j: j.updated_at, reverse=True)
    
    # Apply limit
    dead_jobs = dead_jobs[:limit]
    
    if not dead_jobs:
        click.echo("No jobs in Dead Letter Queue")
        return
    
    # Format as table
    from tabulate import tabulate
    
    table = []
    for job in dead_jobs:
        table.append([
            job.id[:8],
            job.command[:60] + ("..." if len(job.command) > 60 else ""),
            job.attempts,
            job.error[:100] + ("..." if job.error and len(job.error) > 100 else job.error or ""),
            job.updated_at.strftime("%Y-%m-%d %H:%M:%S"),
        ])
    
    headers = ["ID", "Command", "Attempts", "Error", "Failed At"]
    click.echo(tabulate(table, headers=headers, tablefmt="grid"))


@dlq.command("retry")
@click.argument("job_id")
@click.option(
    "--max-retries",
    type=int,
    help="New max retry count (default: keep original)",
)
@click.pass_context
def retry_dlq_job(ctx: click.Context, job_id: str, max_retries: Optional[int]) -> None:
    """Retry a job from the Dead Letter Queue."""
    job_store = ctx.obj["JOB_STORE"]
    job = job_store.get_job(job_id)
    
    if not job:
        raise click.ClickException(f"Job {job_id} not found")
    
    if job.state != JobState.DEAD:
        raise click.ClickException(f"Job {job_id} is not in Dead Letter Queue")
    
    # Reset job state
    job.state = JobState.PENDING
    job.attempts = 0
    job.error = None
    job.next_retry_at = None
    
    # Update max retries if specified
    if max_retries is not None:
        job.max_retries = max_retries
    
    # Save updated job
    if job_store.update_job(job):
        click.echo(f"Job {job_id} requeued for retry")
    else:
        raise click.ClickException(f"Failed to requeue job {job_id}")


# Main entry point
def main() -> None:
    """Main entry point for the CLI."""
    try:
        cli(obj={})
    except Exception as e:
        click.echo(f"Error: {e}", err=True)
        sys.exit(1)


if __name__ == "__main__":
    import logging
    main()
