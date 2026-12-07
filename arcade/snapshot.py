"""Session snapshot and crash recovery API for Arcade.

This module is a convenience alias for :mod:`arcade.session_snapshot`. See
that module for the full feature description, the snapshot table with the
``snapshot`` / ``trigger_event`` / ``consistency_marker`` /
``recovery_result`` columns, and the performance and crash guarantees.
"""

from .session_snapshot import *  # noqa: F401,F403
from .session_snapshot import __all__ as __all__
