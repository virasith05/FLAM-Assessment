import json
import time
from datetime import datetime
from pathlib import Path
from typing import Dict, List, Optional, Any

from flask import Flask, render_template, jsonify, Response
from flask_socketio import SocketIO, emit

from queuectl.core.job import Job, JobState, Priority
from queuectl.storage.job_store import JobStore


class Dashboard:
    """Web dashboard for monitoring queuectl."""
    
    def __init__(self, job_store: JobStore, host: str = '0.0.0.0', port: int = 5000, debug: bool = False):
        """Initialize the dashboard.
        
        Args:
            job_store: Job store instance
            host: Host to bind to
            port: Port to listen on
            debug: Enable debug mode
        """
        self.job_store = job_store
        self.host = host
        self.port = port
        self.debug = debug
        
        # Initialize Flask app
        self.app = Flask(__name__)
        self.app.config['SECRET_KEY'] = 'queuectl-dashboard-secret'
        self.socketio = SocketIO(self.app, async_mode='threading')
        
        # Set up routes
        self._setup_routes()
        
    def _setup_routes(self) -> None:
        """Set up Flask routes."""
        @self.app.route('/')
        def index():
            return render_template('index.html')
            
        @self.app.route('/api/jobs')
        def get_jobs():
            jobs = []
            for state in JobState:
                jobs.extend(self.job_store.get_jobs_by_state(state))
            
            # Convert jobs to dicts
            jobs_data = [job.to_dict() for job in jobs]
            return jsonify(jobs_data)
            
        @self.app.route('/api/stats')
        def get_stats():
            stats = {
                'total_jobs': 0,
                'by_state': {state.value: 0 for state in JobState},
                'by_priority': {p.name.lower(): 0 for p in Priority},
                'avg_runtime': 0,
                'success_rate': 0,
            }
            
            total_runtime = 0
            completed_jobs = 0
            successful_jobs = 0
            
            for state in JobState:
                state_jobs = self.job_store.get_jobs_by_state(state)
                stats['by_state'][state.value] = len(state_jobs)
                stats['total_jobs'] += len(state_jobs)
                
                for job in state_jobs:
                    if job.priority:
                        stats['by_priority'][job.priority.name.lower()] += 1
                    
                    # Calculate metrics for completed jobs
                    if state == JobState.COMPLETED:
                        completed_jobs += 1
                        successful_jobs += 1
                        if 'metrics' in job.metadata and 'total_runtime' in job.metadata['metrics']:
                            total_runtime += job.metadata['metrics']['total_runtime']
                    elif state == JobState.FAILED or state == JobState.DEAD:
                        completed_jobs += 1
            
            # Calculate averages
            if completed_jobs > 0:
                stats['avg_runtime'] = total_runtime / completed_jobs
                stats['success_rate'] = (successful_jobs / completed_jobs) * 100
            
            return jsonify(stats)
            
        @self.socketio.on('connect')
        def handle_connect():
            self.socketio.start_background_task(self._update_clients)
            
    def _update_clients(self) -> None:
        """Send updates to connected clients."""
        while True:
            try:
                # Get current stats
                stats = self.get_stats().get_json()
                jobs = self.job_store.get_jobs_by_state(JobState.PROCESSING)
                
                # Send update
                self.socketio.emit('update', {
                    'stats': stats,
                    'active_jobs': [job.to_dict() for job in jobs],
                    'timestamp': datetime.utcnow().isoformat()
                })
                
                # Wait before next update
                time.sleep(5)
                
            except Exception as e:
                print(f"Error in update loop: {e}")
                time.sleep(5)
    
    def run(self) -> None:
        """Run the dashboard server."""
        # Create templates directory if it doesn't exist
        templates_dir = Path(__file__).parent / 'templates'
        templates_dir.mkdir(exist_ok=True)
        
        # Create default template if it doesn't exist
        index_template = templates_dir / 'index.html'
        if not index_template.exists():
            self._create_default_template(index_template)
        
        # Run the app
        self.socketio.run(
            self.app,
            host=self.host,
            port=self.port,
            debug=self.debug,
            use_reloader=False
        )
    
    def _create_default_template(self, path: Path) -> None:
        """Create a default HTML template for the dashboard."""
        template = """<!DOCTYPE html>
<html lang="en">
<head>
    <meta charset="UTF-8">
    <meta name="viewport" content="width=device-width, initial-scale=1.0">
    <title>queuectl Dashboard</title>
    <script src="https://cdn.jsdelivr.net/npm/chart.js"></script>
    <script src="https://cdn.jsdelivr.net/npm/socket.io-client@4.0.0/dist/socket.io.min.js"></script>
    <link href="https://cdn.jsdelivr.net/npm/tailwindcss@2.2.19/dist/tailwind.min.css" rel="stylesheet">
    <style>
        .job-pending { background-color: #fef3c7; }
        .job-processing { background-color: #dbeafe; }
        .job-completed { background-color: #d1fae5; }
        .job-failed { background-color: #fee2e2; }
        .job-dead { background-color: #f3f4f6; }
        .priority-low { opacity: 0.7; }
        .priority-normal { opacity: 0.9; }
        .priority-high { font-weight: bold; }
        .priority-urgent { font-weight: bold; color: #dc2626; }
    </style>
</head>
<body class="bg-gray-100">
    <div class="container mx-auto px-4 py-8">
        <header class="mb-8">
            <h1 class="text-3xl font-bold text-gray-800">queuectl Dashboard</h1>
            <p class="text-gray-600">Real-time monitoring of background jobs</p>
        </header>
        
        <div class="grid grid-cols-1 md:grid-cols-2 lg:grid-cols-4 gap-6 mb-8">
            <div class="bg-white rounded-lg shadow p-6">
                <h3 class="text-lg font-semibold text-gray-700 mb-2">Total Jobs</h3>
                <p class="text-3xl font-bold text-gray-900" id="total-jobs">0</p>
            </div>
            <div class="bg-white rounded-lg shadow p-6">
                <h3 class="text-lg font-semibold text-gray-700 mb-2">Active</h3>
                <p class="text-3xl font-bold text-blue-600" id="active-jobs">0</p>
            </div>
            <div class="bg-white rounded-lg shadow p-6">
                <h3 class="text-lg font-semibold text-gray-700 mb-2">Success Rate</h3>
                <p class="text-3xl font-bold text-green-600" id="success-rate">0%</p>
            </div>
            <div class="bg-white rounded-lg shadow p-6">
                <h3 class="text-lg font-semibold text-gray-700 mb-2">Avg. Runtime</h3>
                <p class="text-3xl font-bold text-purple-600" id="avg-runtime">0s</p>
            </div>
        </div>
        
        <div class="grid grid-cols-1 lg:grid-cols-3 gap-6 mb-8">
            <div class="lg:col-span-2 bg-white rounded-lg shadow p-6">
                <h2 class="text-xl font-semibold mb-4">Job States</h2>
                <canvas id="jobStatesChart"></canvas>
            </div>
            <div class="bg-white rounded-lg shadow p-6">
                <h2 class="text-xl font-semibold mb-4">Job Priorities</h2>
                <canvas id="jobPrioritiesChart"></canvas>
            </div>
        </div>
        
        <div class="bg-white rounded-lg shadow overflow-hidden mb-8">
            <div class="px-6 py-4 border-b border-gray-200">
                <h2 class="text-xl font-semibold">Active Jobs</h2>
            </div>
            <div class="overflow-x-auto">
                <table class="min-w-full divide-y divide-gray-200">
                    <thead class="bg-gray-50">
                        <tr>
                            <th class="px-6 py-3 text-left text-xs font-medium text-gray-500 uppercase tracking-wider">ID</th>
                            <th class="px-6 py-3 text-left text-xs font-medium text-gray-500 uppercase tracking-wider">Command</th>
                            <th class="px-6 py-3 text-left text-xs font-medium text-gray-500 uppercase tracking-wider">Priority</th>
                            <th class="px-6 py-3 text-left text-xs font-medium text-gray-500 uppercase tracking-wider">Runtime</th>
                            <th class="px-6 py-3 text-left text-xs font-medium text-gray-500 uppercase tracking-wider">Attempt</th>
                        </tr>
                    </thead>
                    <tbody id="active-jobs-list" class="bg-white divide-y divide-gray-200">
                        <tr>
                            <td colspan="5" class="px-6 py-4 text-center text-gray-500">No active jobs</td>
                        </tr>
                    </tbody>
                </table>
            </div>
        </div>
        
        <div class="bg-white rounded-lg shadow overflow-hidden">
            <div class="px-6 py-4 border-b border-gray-200">
                <h2 class="text-xl font-semibold">Recent Jobs</h2>
            </div>
            <div class="overflow-x-auto">
                <table class="min-w-full divide-y divide-gray-200">
                    <thead class="bg-gray-50">
                        <tr>
                            <th class="px-6 py-3 text-left text-xs font-medium text-gray-500 uppercase tracking-wider">ID</th>
                            <th class="px-6 py-3 text-left text-xs font-medium text-gray-500 uppercase tracking-wider">Command</th>
                            <th class="px-6 py-3 text-left text-xs font-medium text-gray-500 uppercase tracking-wider">Status</th>
                            <th class="px-6 py-3 text-left text-xs font-medium text-gray-500 uppercase tracking-wider">Priority</th>
                            <th class="px-6 py-3 text-left text-xs font-medium text-gray-500 uppercase tracking-wider">Created</th>
                        </tr>
                    </thead>
                    <tbody id="recent-jobs-list" class="bg-white divide-y divide-gray-200">
                        <!-- Filled by JavaScript -->
                    </tbody>
                </table>
            </div>
        </div>
    </div>

    <script>
        // Connect to WebSocket
        const socket = io();
        
        // Initialize charts
        const jobStatesCtx = document.getElementById('jobStatesChart').getContext('2d');
        const jobPrioritiesCtx = document.getElementById('jobPrioritiesChart').getContext('2d');
        
        const stateColors = {
            'pending': '#fbbf24',
            'processing': '#3b82f6',
            'completed': '#10b981',
            'failed': '#ef4444',
            'dead': '#9ca3af'
        };
        
        const priorityColors = {
            'low': '#9ca3af',
            'normal': '#3b82f6',
            'high': '#f59e0b',
            'urgent': '#ef4444'
        };
        
        const jobStatesChart = new Chart(jobStatesCtx, {
            type: 'doughnut',
            data: {
                labels: [],
                datasets: [{
                    data: [],
                    backgroundColor: [],
                    borderWidth: 1
                }]
            },
            options: {
                responsive: true,
                plugins: {
                    legend: {
                        position: 'bottom'
                    }
                }
            }
        });
        
        const jobPrioritiesChart = new Chart(jobPrioritiesCtx, {
            type: 'doughnut',
            data: {
                labels: [],
                datasets: [{
                    data: [],
                    backgroundColor: [],
                    borderWidth: 1
                }]
            },
            options: {
                responsive: true,
                plugins: {
                    legend: {
                        position: 'bottom'
                    }
                }
            }
        });
        
        // Handle updates from server
        socket.on('update', function(data) {
            // Update stats
            document.getElementById('total-jobs').textContent = data.stats.total_jobs;
            document.getElementById('active-jobs').textContent = data.stats.by_state.processing || 0;
            document.getElementById('success-rate').textContent = data.stats.success_rate ? data.stats.success_rate.toFixed(1) + '%' : 'N/A';
            document.getElementById('avg-runtime').textContent = data.stats.avg_runtime ? data.stats.avg_runtime.toFixed(2) + 's' : 'N/A';
            
            // Update job states chart
            jobStatesChart.data.labels = Object.keys(data.stats.by_state).map(k => k.charAt(0).toUpperCase() + k.slice(1));
            jobStatesChart.data.datasets[0].data = Object.values(data.stats.by_state);
            jobStatesChart.data.datasets[0].backgroundColor = jobStatesChart.data.labels.map(
                label => stateColors[label.toLowerCase()] || '#9ca3af'
            );
            jobStatesChart.update();
            
            // Update priorities chart
            jobPrioritiesChart.data.labels = Object.keys(data.stats.by_priority).map(k => k.charAt(0).toUpperCase() + k.slice(1));
            jobPrioritiesChart.data.datasets[0].data = Object.values(data.stats.by_priority);
            jobPrioritiesChart.data.datasets[0].backgroundColor = jobPrioritiesChart.data.labels.map(
                label => priorityColors[label.toLowerCase()] || '#9ca3af'
            );
            jobPrioritiesChart.update();
            
            // Update active jobs
            const activeJobsList = document.getElementById('active-jobs-list');
            if (data.active_jobs && data.active_jobs.length > 0) {
                activeJobsList.innerHTML = data.active_jobs.map(job => `
                    <tr>
                        <td class="px-6 py-4 whitespace-nowrap text-sm font-medium text-gray-900">${job.id.substring(0, 8)}</td>
                        <td class="px-6 py-4 text-sm text-gray-500">${job.command.substring(0, 50)}${job.command.length > 50 ? '...' : ''}</td>
                        <td class="px-6 py-4 whitespace-nowrap text-sm text-gray-500">
                            <span class="priority-${job.priority?.toLowerCase() || 'normal'}">
                                ${job.priority || 'NORMAL'}
                            </span>
                        </td>
                        <td class="px-6 py-4 whitespace-nowrap text-sm text-gray-500">
                            ${job.metadata?.metrics?.last_attempt_runtime ? job.metadata.metrics.last_attempt_runtime.toFixed(2) + 's' : 'N/A'}
                        </td>
                        <td class="px-6 py-4 whitespace-nowrap text-sm text-gray-500">
                            ${job.attempts || 1}/${job.max_retries || 3}
                        </td>
                    </tr>
                `).join('');
            } else {
                activeJobsList.innerHTML = `
                    <tr>
                        <td colspan="5" class="px-6 py-4 text-center text-gray-500">No active jobs</td>
                    </tr>
                `;
            }
            
            // Update recent jobs (first 10)
            const recentJobs = [...data.stats.jobs || []].sort((a, b) => 
                new Date(b.created_at) - new Date(a.created_at)
            ).slice(0, 10);
            
            const recentJobsList = document.getElementById('recent-jobs-list');
            if (recentJobs.length > 0) {
                recentJobsList.innerHTML = recentJobs.map(job => {
                    const createdAt = new Date(job.created_at);
                    const timeAgo = formatTimeAgo(createdAt);
                    
                    return `
                        <tr class="job-${job.state}">
                            <td class="px-6 py-4 whitespace-nowrap text-sm font-medium text-gray-900">
                                ${job.id.substring(0, 8)}
                            </td>
                            <td class="px-6 py-4 text-sm text-gray-500">
                                ${job.command.substring(0, 40)}${job.command.length > 40 ? '...' : ''}
                            </td>
                            <td class="px-6 py-4 whitespace-nowrap">
                                <span class="px-2 inline-flex text-xs leading-5 font-semibold rounded-full 
                                    ${getStatusClass(job.state)}">
                                    ${job.state.toUpperCase()}
                                </span>
                            </td>
                            <td class="px-6 py-4 whitespace-nowrap text-sm text-gray-500">
                                <span class="priority-${job.priority?.toLowerCase() || 'normal'}">
                                    ${job.priority || 'NORMAL'}
                                </span>
                            </td>
                            <td class="px-6 py-4 whitespace-nowrap text-sm text-gray-500" title="${createdAt.toLocaleString()}">
                                ${timeAgo}
                            </td>
                        </tr>
                    `;
                }).join('');
            } else {
                recentJobsList.innerHTML = `
                    <tr>
                        <td colspan="5" class="px-6 py-4 text-center text-gray-500">No recent jobs</td>
                    </tr>
                `;
            }
        });
        
        function formatTimeAgo(date) {
            const seconds = Math.floor((new Date() - date) / 1000);
            
            let interval = Math.floor(seconds / 31536000);
            if (interval > 1) return interval + ' years ago';
            if (interval === 1) return '1 year ago';
            
            interval = Math.floor(seconds / 2592000);
            if (interval > 1) return interval + ' months ago';
            if (interval === 1) return '1 month ago';
            
            interval = Math.floor(seconds / 86400);
            if (interval > 1) return interval + ' days ago';
            if (interval === 1) return 'yesterday';
            
            interval = Math.floor(seconds / 3600);
            if (interval > 1) return interval + ' hours ago';
            if (interval === 1) return '1 hour ago';
            
            interval = Math.floor(seconds / 60);
            if (interval > 1) return interval + ' minutes ago';
            if (interval === 1) return '1 minute ago';
            
            return 'just now';
        }
        
        function getStatusClass(state) {
            const classes = {
                'pending': 'bg-yellow-100 text-yellow-800',
                'processing': 'bg-blue-100 text-blue-800',
                'completed': 'bg-green-100 text-green-800',
                'failed': 'bg-red-100 text-red-800',
                'dead': 'bg-gray-100 text-gray-800'
            };
            return classes[state.toLowerCase()] || 'bg-gray-100 text-gray-800';
        }
    </script>
</body>
</html>"""
        
        with open(path, 'w') as f:
            f.write(template)


def run_dashboard(job_store: JobStore, host: str = '0.0.0.0', port: int = 5000, debug: bool = False) -> None:
    """Run the web dashboard.
    
    Args:
        job_store: Job store instance
        host: Host to bind to
        port: Port to listen on
        debug: Enable debug mode
    """
    dashboard = Dashboard(job_store, host=host, port=port, debug=debug)
    dashboard.run()


if __name__ == '__main__':
    import argparse
    
    parser = argparse.ArgumentParser(description='Run the queuectl web dashboard')
    parser.add_argument('--host', default='0.0.0.0', help='Host to bind to')
    parser.add_argument('--port', type=int, default=5000, help='Port to listen on')
    parser.add_argument('--debug', action='store_true', help='Enable debug mode')
    parser.add_argument('--data-dir', default='~/.queuectl', help='Directory containing job data')
    
    args = parser.parse_args()
    
    # Initialize job store
    job_store = JobStore(args.data_dir)
    
    # Run the dashboard
    run_dashboard(job_store, host=args.host, port=args.port, debug=args.debug)
