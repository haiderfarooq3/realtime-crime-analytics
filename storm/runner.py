"""
Convenience entry point for the Storm topology.

Run with::

    python -m storm.runner
    # or with a custom config:
    python -m storm.runner --config /path/to/config.yaml

This module simply delegates to ``storm.topology.crime_topology.main()``.
"""

from __future__ import annotations

from storm.topology.crime_topology import main

if __name__ == "__main__":
    main()
