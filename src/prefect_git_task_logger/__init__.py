"""prefect-git-task-logger.

Automatically writes git metadata into every Prefect TaskRun's logs without
requiring any change to flow/task code.

This module intentionally stays import-light: it must never import prefect
itself, because it is imported very early during Python startup (via a
``.pth`` file in site-packages) in every Python process of the environment.
"""

__version__ = "0.1.0"

__all__ = ["__version__"]
