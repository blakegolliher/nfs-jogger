#!/usr/bin/env python3
"""Setup script for nfs-jogger Python support module."""

from setuptools import setup, find_packages

setup(
    name="nfs-jogger",
    version="0.1.0",
    description="VAST Database writer for nfs-jogger",
    packages=find_packages(),
    python_requires=">=3.10",
    install_requires=[
        "vastdb>=1.0.0",
        "pyarrow>=14.0.0",
    ],
    entry_points={
        "console_scripts": [
            "nfs-jogger-vastdb-writer=nfs_jogger.vastdb_writer:main",
        ],
    },
)
