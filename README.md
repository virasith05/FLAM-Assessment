# QueueCTL 🚀

A production-grade CLI-based background job queue system with worker processes, automatic retries, and Dead Letter Queue (DLQ) support.

[![Python Version](https://img.shields.io/badge/python-3.8+-blue.svg)](https://www.python.org/downloads/)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](https://opensource.org/licenses/MIT)

## Features ✨

- **Job Management**: Enqueue, monitor, and manage background jobs
- **Worker Processes**: Run multiple workers for parallel job processing
- **Automatic Retries**: Configurable exponential backoff for failed jobs
- **Dead Letter Queue**: Handle permanently failed jobs
- **Persistence**: Job state persists across restarts
- **Priority Queues**: Process higher priority jobs first
- **Job Timeouts**: Prevent jobs from running indefinitely
- **CLI Interface**: Easy-to-use command-line interface

## 🚀 Quick Start

### Installation

```bash
# Install from PyPI
pip install queuectl

# Or install from source
git clone https://github.com/yourusername/queuectl.git
cd queuectl
pip install -e .
```

### Basic Usage

1. **Enqueue a job**:
   ```bash
   queuectl enqueue '{"command": "echo \"Hello, World!\""}'
   ```

2. **Start workers**:
   ```bash
   queuectl worker start --count 3
   ```

3. **List jobs**:
   ```bash
   queuectl list
   ```

4. **View job details**:
   ```bash
   queuectl show <job_id>
   ```

## 📖 Documentation

### Job Lifecycle

1. **Pending**: Job is waiting to be picked up by a worker
2. **Processing**: Job is currently being executed
3. **Completed**: Job finished successfully
4. **Failed**: Job failed but can be retried
5. **Dead**: Job failed after max retries (moved to DLQ)

### Configuration

QueueCTL can be configured via:

1. **Config file** (`~/.config/queuectl/config.yaml`):
   ```yaml
   base_delay: 2  # Base delay for exponential backoff (seconds)
   max_retries: 3  # Maximum number of retry attempts
   job_timeout: 3600  # Default job timeout (seconds)
   ```

2. **Environment variables**:
   ```bash
   export QUEUECTL_BASE_DELAY=2
   export QUEUECTL_MAX_RETRIES=3
   export QUEUECTL_JOB_TIMEOUT=3600
   ```

3. **CLI arguments**:
   ```bash
   queuectl --base-delay 2 --max-retries 3 enqueue '{"command": "sleep 5"}'
   ```

### Priority Levels

Jobs can have different priority levels:

- `1` (Low)
- `2` (Normal) - Default
- `3` (High)
- `4` (Urgent)

Example:
```bash
queuectl enqueue '{"command": "process_important_data.sh", "priority": 4}'
```

## 🛠️ Advanced Usage

### Dead Letter Queue (DLQ)

List jobs in DLQ:
```bash
queuectl dlq list
```

Retry a failed job:
```bash
queuectl dlq retry <job_id>
```

Purge all DLQ jobs:
```bash
queuectl dlq purge
```

### Job Timeouts

Set a timeout for a job (in seconds):
```bash
queuectl enqueue '{"command": "long_running_script.sh", "timeout": 300}'
```

### Scheduled Jobs

Schedule a job to run at a specific time:
```bash
queuectl enqueue '{"command": "send_daily_report.sh", "run_at": "2025-01-01T09:00:00Z"}'
```

## 🧪 Testing

Run the test suite:

```bash
# Install test dependencies
pip install -e '.[test]'

# Run all tests
pytest -v

# Run with coverage report
pytest --cov=queuectl --cov-report=term-missing
```

## 🏗️ Architecture

### Components

1. **Job**: Represents a unit of work with state and metadata
2. **Worker**: Executes jobs in separate processes
3. **JobStore**: Persistent storage for jobs (SQLite)
4. **CLI**: Command-line interface for managing jobs and workers

### Data Flow

1. User enqueues a job via CLI
2. Job is stored in the JobStore with 'pending' state
3. Available worker picks up the job and marks it as 'processing'
4. Worker executes the job command
5. On success, job is marked as 'completed'
6. On failure, job is retried with exponential backoff
7. After max retries, job is moved to DLQ

## 🤝 Contributing

Contributions are welcome! Please read our [Contributing Guidelines](CONTRIBUTING.md) for details.

## 📄 License

This project is licensed under the MIT License - see the [LICENSE](LICENSE) file for details.

---

<div align="center">
  Made with ❤️ by Your Name
</div>

## ✨ Features

- **Job Management**
  - Enqueue and manage background jobs with priorities
  - Job status tracking (pending, processing, completed, failed, dead)
  - Job metadata and result storage
  - Job timeouts and resource limits

- **Worker System**
  - Multiple worker processes with process isolation
  - Graceful startup and shutdown
  - Automatic process recovery
  - Worker scaling and monitoring

- **Reliability**
  - Automatic retries with exponential backoff
  - Configurable maximum retry attempts
  - Dead Letter Queue for failed jobs
  - Persistent job storage using SQLite

- **CLI Interface**
  - Intuitive command structure
  - JSON input/output support
  - Comprehensive help system
  - Configurable logging

## 🚀 Installation

### Prerequisites
- Python 3.8+
- pip (Python package manager)

### Install from source

1. Clone the repository:
   ```bash
   git clone https://github.com/yourusername/queuectl.git
   cd queuectl
   ```

2. Install the package in development mode:
   ```bash
   pip install -e .
   ```

### Install via pip

```bash
pip install queuectl
```

## 🛠️ Configuration

QueueCTL uses a YAML configuration file located at `~/.config/queuectl/config.yaml`. The following options are available:

```yaml
# Base configuration for QueueCTL
max_retries: 3          # Default maximum number of retry attempts
base_delay: 2           # Base delay for exponential backoff (seconds)
max_delay: 300          # Maximum delay between retries (seconds)
job_timeout: 3600       # Default job timeout in seconds (1 hour)
work_dir: ~/.local/share/queuectl/work  # Working directory for job execution
db_path: ~/.local/share/queuectl/jobs.db  # SQLite database path
log_level: INFO        # Logging level (DEBUG, INFO, WARNING, ERROR, CRITICAL)
```

## 📚 Usage

### Basic Commands

```bash
# Show help
queuectl --help

# Show version
queuectl --version

# Enable debug output
queuectl --debug [command]
```

### Job Management

#### Enqueue a Job

```bash
# Enqueue a simple command
queuectl enqueue '{"command": "echo \"Hello, World!\""}'

# With custom options
queuectl enqueue \
  --priority high \
  --max-retries 5 \
  --timeout 300 \
  '{"command": "process_data.sh"}'

# From a JSON file
cat job.json | queuectl enqueue

# With metadata
queuectl enqueue '{"command": "backup.sh", "metadata": {"type": "nightly"}}'
```

#### List Jobs

```bash
# List all jobs
queuectl list

# Filter by state
queuectl list --state pending
queuectl list --state failed
queuectl list --state dead

# Show more details
queuectl list --verbose

# Limit number of results
queuectl list --limit 10
```

#### View Job Details

```bash
# Show job details
queuectl show JOB_ID

# Show job output
queuectl show JOB_ID --output

# Show job metadata
queuectl show JOB_ID --metadata
```

#### Cancel a Job

```bash
queuectl cancel JOB_ID
```

### Worker Management

#### Start Workers

```bash
# Start a single worker
queuectl worker start

# Start multiple workers
queuectl worker start --count 4

# Run in foreground with debug output
queuectl --debug worker start --foreground

# Run as a daemon (background process)
queuectl worker start --daemonize
```

#### Monitor Workers

```bash
# Show worker status
queuectl worker status

# Scale workers up or down
queuectl worker scale 5

# Stop all workers
queuectl worker stop --all

# Stop a specific worker
queuectl worker stop WORKER_ID
```

### Dead Letter Queue (DLQ)

#### List Failed Jobs

```bash
# List all dead jobs
queuectl dlq list

# Show more details
queuectl dlq list --verbose
```

#### Retry Failed Jobs

```bash
# Retry a specific job
queuectl dlq retry JOB_ID

# Retry with more attempts
queuectl dlq retry JOB_ID --max-retries 5

# Retry all dead jobs
queuectl dlq retry --all
```

#### Purge DLQ

```bash
# Remove all dead jobs
queuectl dlq purge

# Remove jobs older than 7 days
queuectl dlq purge --older-than 7
```

## 🔧 Advanced Usage

### Job Priorities

Jobs can have different priority levels:
- `low`: Low priority (processed last)
- `normal`: Default priority
- `high`: High priority (processed before normal)
- `urgent`: Highest priority (processed first)

```bash
queuectl enqueue --priority high '{"command": "critical_task.sh"}'
```

### Job Timeouts

Set a maximum execution time for jobs:

```bash
# Timeout after 5 minutes (300 seconds)
queuectl enqueue --timeout 300 '{"command": "long_running_task.sh"}'
```

### Job Metadata

Add custom metadata to jobs for tracking:

```bash
queuectl enqueue '{
  "command": "generate_report.sh",
  "metadata": {
    "type": "monthly",
    "user": "alice",
    "notify": "alice@example.com"
  }
}'
```

## 🐛 Troubleshooting

### View Logs

```bash
# View system logs
cat ~/.local/share/queuectl/queuectl.log

# Enable debug logging
QUEUECTL_DEBUG=1 queuectl [command]
```

### Common Issues

1. **Workers not starting**
   - Check if another instance is already running
   - Verify write permissions in the data directory
   - Check system logs for errors

2. **Jobs stuck in processing**
   - Workers might have crashed
   - Check system resources (CPU, memory)
   - Manually reset stuck jobs if needed

3. **Database issues**
   - Check if the SQLite database is not corrupted
   - Make sure the process has write permissions

## 🤝 Contributing

Contributions are welcome! Please follow these steps:

1. Fork the repository
2. Create a feature branch
3. Commit your changes
4. Push to the branch
5. Create a pull request

## 📄 License

This project is licensed under the MIT License - see the [LICENSE](LICENSE) file for details.

## 📧 Contact

For questions or support, please open an issue on GitHub.

---

<div align="center">
  Made with ❤️ by Your Name
</div>
## 📦 Installation (Alternative)

### Using pipx (recommended for CLI tools)

```bash
pipx install queuectl
```

### Development Setup

1. Clone the repository:
   ```bash
   git clone https://github.com/yourusername/queuectl.git
   cd queuectl
   ```

2. Create a virtual environment:
   ```bash
   python -m venv venv
   source venv/bin/activate  # On Windows: .\venv\Scripts\activate
   ```

3. Install in development mode with all dependencies:
   ```bash
   pip install -e '.[dev]'
   ```

## 🧪 Testing

Run the test suite:

```bash
# Run all tests
pytest

# Run with coverage report
pytest --cov=queuectl --cov-report=term-missing
```

## 🚀 Deployment

### Building the Package

```bash
# Build source and wheel distributions
python -m build

# Install the built package
pip install dist/queuectl-*.whl
```

### Publishing to PyPI

1. Build the package:
   ```bash
   python -m build
   ```

2. Upload to TestPyPI (for testing):
   ```bash
   python -m twine upload --repository testpypi dist/*
   ```

3. Upload to PyPI (production):
   ```bash
   python -m twine upload dist/*
   ```

```bash
# List jobs in DLQ
queuectl dlq list

# Retry a failed job
queuectl dlq retry JOB_ID

# Retry with new max retries
queuectl dlq retry JOB_ID --max-retries 5
```

### Get job details

```bash
queuectl job show JOB_ID
```

## Job Lifecycle

1. `pending`: Job is waiting to be picked up by a worker
2. `processing`: Job is being executed
3. `completed`: Job completed successfully
4. `failed`: Job failed but can be retried
5. `dead`: Job failed after max retries (moved to DLQ)

## Configuration

### Environment Variables

- `QUEUECTL_DATA_DIR`: Directory to store queue data (default: `~/.queuectl`)

## Development

### Setup

1. Install development dependencies:
   ```bash
   pip install -r requirements.txt
   ```

2. Install pre-commit hooks:
   ```bash
   pre-commit install
   ```

### Running Tests

```bash
pytest tests/
```

### Building the Package

```bash
python setup.py sdist bdist_wheel
```

## License

MIT

## Contributing

Contributions are welcome! Please open an issue or submit a pull request.

## Demo

[Link to demo video]
