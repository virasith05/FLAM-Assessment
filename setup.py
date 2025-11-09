from setuptools import setup, find_packages
import pathlib

# Read the contents of README.md
this_directory = pathlib.Path(__file__).parent
long_description = (this_directory / "README.md").read_text(encoding='utf-8')

# Read requirements from requirements.txt
with open("requirements.txt") as f:
    requirements = f.read().splitlines()

# Development dependencies
extras_require = {
    'dev': [
        'pytest>=7.0.0',
        'pytest-cov>=3.0.0',
        'black>=22.0.0',
        'isort>=5.0.0',
        'mypy>=0.900',
        'flake8>=4.0.0',
        'pylint>=2.12.0',
    ],
    'test': [
        'pytest>=7.0.0',
        'pytest-cov>=3.0.0',
        'pytest-mock>=3.0.0',
    ],
    'docs': [
        'sphinx>=4.0.0',
        'sphinx-rtd-theme>=1.0.0',
        'sphinx-click>=3.0.0',
    ],
}

setup(
    name="queuectl",
    version="0.1.0",
    author="Your Name",
    author_email="your.email@example.com",
    description="A production-grade CLI-based background job queue system",
    long_description=long_description,
    long_description_content_type="text/markdown",
    url="https://github.com/yourusername/queuectl",
    project_urls={
        "Bug Tracker": "https://github.com/yourusername/queuectl/issues",
        "Documentation": "https://github.com/yourusername/queuectl#readme",
        "Source Code": "https://github.com/yourusername/queuectl",
    },
    packages=find_packages(exclude=["tests", "tests.*"]),
    package_data={
        "queuectl": ["py.typed"],
    },
    entry_points={
        'console_scripts': [
            'queuectl=queuectl.cli.main:cli',
        ],
    },
    python_requires='>=3.8',
    install_requires=requirements,
    extras_require=extras_require,
    classifiers=[
        "Development Status :: 4 - Beta",
        "Intended Audience :: Developers",
        "Intended Audience :: System Administrators",
        "License :: OSI Approved :: MIT License",
        "Operating System :: OS Independent",
        "Programming Language :: Python :: 3 :: Only",
        "Programming Language :: Python :: 3.8",
        "Programming Language :: Python :: 3.9",
        "Programming Language :: Python :: 3.10",
        "Programming Language :: Python :: 3.11",
        "Topic :: System :: Distributed Computing",
        "Topic :: System :: Systems Administration",
        "Topic :: Utilities",
        "Typing :: Typed",
    ],
    keywords=[
        "job queue",
        "background jobs",
        "task queue",
        "cli",
        "distributed",
    ],
    license="MIT",
    zip_safe=False,
)
