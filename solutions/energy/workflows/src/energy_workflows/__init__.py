"""Reusable Energy Utility Solution blueprints.

Submodules are imported explicitly (``energy.contracts``, ``energy.workflows``,
``energy.activities``) so Temporal's deterministic workflow sandbox can import
``energy.workflows`` without eagerly loading non-deterministic activity or I/O dependencies.
"""
