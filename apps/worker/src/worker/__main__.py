"""Runnable production entrypoint for ``python -m worker`` (Temporal pools & stream handlers)."""

from __future__ import annotations

from worker.runner import main

__all__ = ["main"]

if __name__ == "__main__":
    raise SystemExit(main())
