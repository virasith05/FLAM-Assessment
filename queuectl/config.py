"""Configuration management for queuectl."""
import os
import yaml
from pathlib import Path
from typing import Dict, Any, Optional

DEFAULT_CONFIG = {
    "max_retries": 3,
    "base_delay": 2,  # seconds
    "max_delay": 300,  # 5 minutes
    "job_timeout": 3600,  # 1 hour
    "work_dir": str(Path.home() / ".queuectl"),
    "data_dir": str(Path.home() / ".queuectl"),
    "db_path": str(Path.home() / ".queuectl" / "jobs.db"),
    "log_level": "INFO",
}

class Config:
    """Configuration manager for queuectl."""
    
    _instance = None
    
    def __new__(cls):
        if cls._instance is None:
            cls._instance = super(Config, cls).__new__(cls)
            cls._instance._config = DEFAULT_CONFIG.copy()
            cls._instance._load_config()
        return cls._instance
    
    def _get_config_path(self) -> Path:
        """Get the path to the config file."""
        config_dir = os.environ.get(
            "QUEUECTL_CONFIG_DIR", 
            str(Path.home() / ".config" / "queuectl")
        )
        return Path(config_dir) / "config.yaml"
    
    def _load_config(self):
        """Load configuration from file if it exists."""
        config_path = self._get_config_path()
        if config_path.exists():
            try:
                with open(config_path, 'r') as f:
                    file_config = yaml.safe_load(f) or {}
                    self._config.update(file_config)
            except Exception as e:
                print(f"Warning: Failed to load config from {config_path}: {e}")
    
    def save_config(self):
        """Save current configuration to file."""
        config_path = self._get_config_path()
        config_path.parent.mkdir(parents=True, exist_ok=True)
        
        with open(config_path, 'w') as f:
            yaml.dump(self._config, f, default_flow_style=False)
    
    def get(self, key: str, default: Any = None) -> Any:
        """Get a configuration value."""
        return self._config.get(key, default)
    
    def set(self, key: str, value: Any):
        """Set a configuration value."""
        if key not in DEFAULT_CONFIG:
            raise KeyError(f"Unknown configuration key: {key}")
        self._config[key] = value
    
    def to_dict(self) -> Dict[str, Any]:
        """Return a copy of the current configuration as a dictionary."""
        return self._config.copy()

# Global config instance
config = Config()
