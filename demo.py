"""
QueueCTL Demo Script

This script demonstrates the main features of QueueCTL, a CLI-based background job queue system.
"""
import json
import os
import subprocess
import sys
import time
from pathlib import Path

# Configuration
DATA_DIR = "./demo_data"
WORKER_COUNT = 2

# Helper functions
def run_command(cmd, check=True, background=False, **kwargs):
    """Run a shell command and return the output or process if running in background."""
    print(f"\n$ {cmd}")
    env = os.environ.copy()
    env.update({
        "PYTHONPATH": os.path.dirname(os.path.dirname(os.path.abspath(__file__))),
        "QUEUECTL_DATA_DIR": os.path.abspath(DATA_DIR),
        "QUEUECTL_CONFIG_DIR": os.path.abspath(DATA_DIR),
        "QUEUECTL_DEBUG": "1"
    })
    
    if background:
        # For background processes, return the process object
        process = subprocess.Popen(
            cmd,
            shell=True,
            text=True,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            env=env,
            **kwargs
        )
        return process
    else:
        # For foreground processes, return the result
        result = subprocess.run(
            cmd,
            shell=True,
            text=True,
            capture_output=True,
            env=env,
            **kwargs
        )
        if check and result.returncode != 0:
            print(f"Command failed with exit code {result.returncode}")
            print(f"Error: {result.stderr}")
            sys.exit(1)
        print(result.stdout)
        return result
    if check and result.returncode != 0:
        print(f"Command failed with exit code {result.returncode}")
        print(f"Error: {result.stderr}")
        sys.exit(1)
    print(result.stdout)
    return result

def create_job(command, max_retries=3, priority="normal"):
    """Create a job JSON file."""
    job = {
        "command": command,
        "max_retries": max_retries,
        "priority": priority,
        "metadata": {
            "demo": "true",
            "created_at": time.strftime("%Y-%m-%d %H:%M:%S")
        }
    }
    with open("demo_job.json", "w") as f:
        json.dump(job, f, indent=2)
    return "demo_job.json"

def print_header(text):
    """Print a formatted header."""
    print("\n" + "=" * 80)
    print(f" {text.upper()} ".center(80, "="))
    print("=" * 80 + "\n")

def main():
    """Run the QueueCTL demo."""
    # Clean up from previous demo
    if Path(DATA_DIR).exists():
        import shutil
        shutil.rmtree(DATA_DIR)
    
    # Create data directory
    Path(DATA_DIR).mkdir(parents=True, exist_ok=True)
    
    try:
        # 1. Show help
        print_header("1. Displaying Help")
        run_command("python -m queuectl.cli.main --help")
        
        # 2. Start workers in separate processes
        print_header("2. Starting Workers")
        
        # Start workers using the module directly
        worker_processes = []
        
        # Start a single worker process that will manage multiple workers
        print("Starting worker process...")
        worker_cmd = [
            sys.executable,
            "-m", "queuectl.cli.main",
            "--data-dir", os.path.abspath(DATA_DIR),
            "--config-dir", os.path.abspath(DATA_DIR),
            "worker", "start", "--count", str(WORKER_COUNT), "--foreground"
        ]
        
        # Set up environment with proper Python path
        env = os.environ.copy()
        env["PYTHONPATH"] = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
        
        proc = subprocess.Popen(
            worker_cmd,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            env={
                **env,
                "QUEUECTL_DATA_DIR": os.path.abspath(DATA_DIR),
                "QUEUECTL_CONFIG_DIR": os.path.abspath(DATA_DIR),
                "QUEUECTL_DEBUG": "1"
            },
            cwd=os.path.dirname(os.path.abspath(__file__))
        )
        worker_processes.append(proc)
        
        # Give workers time to start up
        print("\nChecking worker status...")
        time.sleep(2)
        
        # Check if the worker process is still running
        if proc.poll() is not None:
            print("Error: Worker process failed to start")
            stdout, stderr = proc.communicate()
            print("Worker stdout:", stdout)
            print("Worker stderr:", stderr)
            sys.exit(1)
        
        # Verify workers are running by checking the database
        db_path = os.path.join(os.path.abspath(DATA_DIR), "jobs.db")
        max_attempts = 5
        workers_running = False
        
        for attempt in range(max_attempts):
            if os.path.exists(db_path):
                workers_running = True
                break
            time.sleep(1)
        
        if not workers_running:
            print("Error: Workers failed to initialize database")
            proc.terminate()
            sys.exit(1)
            
        print("\nWorkers started successfully")
        print(f"Worker process PID: {proc.pid}")
        print(f"Database path: {db_path}")
        
        # 3. Enqueue some jobs
        print_header("3. Enqueuing Jobs")
        
        # Successful job
        job1 = create_job("echo 'Hello from Job 1'")
        run_command(f"python -m queuectl.cli.main job enqueue < {job1}")
        
        # Job that will fail and retry
        job2 = create_job("exit 1", max_retries=2)
        run_command(f"python -m queuectl.cli.main job enqueue < {job2}")
        
        # High priority job
        job3 = create_job("echo 'High priority job completed'", priority="high")
        run_command(f"python -m queuectl.cli.main job enqueue < {job3}")
        
        # 4. List jobs
        print_header("4. Listing Jobs")
        run_command("python -m queuectl.cli.main job list")
        
        # 5. Monitor job status with better progress
        print_header("5. Monitoring Job Status")
        print("Waiting for jobs to complete...\n")
        
        def get_job_status():
            # First show worker status
            worker_status = run_command("python -m queuectl.cli.main worker status", check=False)
            print("\n" + "="*50)
            print("Worker Status:")
            print(worker_status.stdout)
            
            # Then show job status
            result = run_command("python -m queuectl.cli.main job list", check=False)
            print("\nJob Status:")
            print(result.stdout)
            
            # Parse jobs for monitoring
            lines = [line.strip() for line in result.stdout.split('\n') if line.strip()]
            jobs = []
            for line in lines:
                if '|' in line and not line.startswith('+') and 'ID' not in line:
                    parts = [p.strip() for p in line.split('|') if p.strip()]
                    if len(parts) >= 3:  # At least ID, State, Command
                        jobs.append({
                            'id': parts[0],
                            'state': parts[1],
                            'command': parts[2],
                            'attempts': parts[3] if len(parts) > 3 else '0',
                        })
            
            return jobs
        
        max_attempts = 60
        for attempt in range(max_attempts):
            jobs = get_job_status()
            
            # Print status
            remaining = max_attempts - (attempt + 1)
            print(f"\nAttempt {attempt + 1}/{max_attempts} (time remaining: {remaining}s)")
            print("-" * 50)
            
            # Check if all jobs are done
            if not jobs or all(job['state'].lower() in ['completed', 'failed'] for job in jobs):
                print("\nAll jobs completed!")
                break
                
            if attempt < max_attempts - 1:  # Don't sleep on last attempt
                time.sleep(1)
                # Clear the screen (works in most terminals)
                print("\n" * 5)  # Add some space before next update
        else:
            print("\nWarning: Some jobs did not complete within the time limit.")
            
        # One final status update
        run_command("python -m queuectl.cli.main job list")
        
        # 6. Show completed jobs
        print_header("6. Completed Jobs")
        run_command("python -m queuectl.cli.main job list --state=completed")
        
        # 6.1 Show failed jobs
        print_header("6.1 Failed Jobs")
        run_command("python -m queuectl.cli.main job list --state=failed")
        
        # 7. Show failed jobs in DLQ
        print_header("7. Failed Jobs in DLQ")
        run_command("python -m queuectl.cli.main dlq list")
        
        # 8. Retry failed jobs if any
        print_header("8. Retrying Failed Jobs")
        # First check if there are any failed jobs
        result = run_command("python -m queuectl.cli.main job list --state=failed", check=False)
        if "No data to display" not in result.stdout:
            # Get the list of failed job IDs
            failed_jobs = [line.split('|')[1].strip() 
                         for line in result.stdout.split('\n') 
                         if '|' in line and line.split('|')[1].strip() and 
                         not line.strip().startswith('+') and 
                         not line.split('|')[1].strip().lower() == 'id']
            
            if failed_jobs:
                for job_id in failed_jobs:
                    run_command(f"python -m queuectl.cli.main dlq retry {job_id}")
            else:
                print("No failed jobs to retry.")
        else:
            print("No failed jobs to retry.")
        
        # 9. Stop workers
        print_header("9. Stopping Workers")
        
        # Stop workers using the CLI
        stop_cmd = [
            sys.executable,
            "-m", "queuectl.cli.main",
            "--data-dir", os.path.abspath(DATA_DIR),
            "--config-dir", os.path.abspath(DATA_DIR),
            "worker", "stop", "--all"
        ]
        
        try:
            print("Stopping workers...")
            subprocess.run(
                stop_cmd,
                check=True,
                env={
                    **os.environ,
                    "PYTHONPATH": os.path.dirname(os.path.dirname(os.path.abspath(__file__))),
                    "QUEUECTL_DATA_DIR": os.path.abspath(DATA_DIR),
                    "QUEUECTL_CONFIG_DIR": os.path.abspath(DATA_DIR),
                    "QUEUECTL_DEBUG": "1"
                }
            )
            
            # Terminate any remaining worker processes
            for proc in worker_processes:
                if proc.poll() is None:  # Process is still running
                    print(f"Terminating worker process {proc.pid}")
                    proc.terminate()
                    try:
                        proc.wait(timeout=5)
                    except subprocess.TimeoutExpired:
                        print(f"Force killing worker process {proc.pid}")
                        proc.kill()
            
            # Final status check
            status_cmd = [
                sys.executable,
                "-m", "queuectl.cli.main",
                "--data-dir", os.path.abspath(DATA_DIR),
                "--config-dir", os.path.abspath(DATA_DIR),
                "worker", "status"
            ]
            
            result = subprocess.run(
                status_cmd,
                capture_output=True,
                text=True,
                env={
                    **os.environ,
                    "PYTHONPATH": os.path.dirname(os.path.dirname(os.path.abspath(__file__))),
                    "QUEUECTL_DATA_DIR": os.path.abspath(DATA_DIR),
                    "QUEUECTL_CONFIG_DIR": os.path.abspath(DATA_DIR),
                    "QUEUECTL_DEBUG": "1"
                }
            )
            
            print("\nFinal worker status:")
            print(result.stdout)
            
        except Exception as e:
            print(f"Error stopping workers: {e}")
            
        # Ensure all worker processes are terminated
        for proc in worker_processes:
            if proc.poll() is None:  # Process is still running
                proc.kill()
        
        print_header("DEMO COMPLETE!")
        
    except KeyboardInterrupt:
        print("\nDemo interrupted. Cleaning up...")
    except Exception as e:
        print(f"Error during demo: {e}")
    finally:
        # Ensure workers are stopped
        run_command("python -m queuectl.cli.main worker stop --all", check=False)

if __name__ == "__main__":
    main()
