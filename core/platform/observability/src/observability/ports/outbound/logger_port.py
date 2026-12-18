"""LoggerPort — Abstract interface for structured logging."""

from __future__ import annotations

from abc import ABC, abstractmethod


class LoggerPort(ABC):
    """Port for structured logging with key-value context."""

    @abstractmethod
    def debug(self, event: str, **kwargs: object) -> None: ...

    @abstractmethod
    def info(self, event: str, **kwargs: object) -> None: ...

    @abstractmethod
    def warning(self, event: str, **kwargs: object) -> None: ...

    @abstractmethod
    def error(self, event: str, **kwargs: object) -> None: ...

    @abstractmethod
    def exception(self, event: str, **kwargs: object) -> None: ...

    @abstractmethod
    def bind(self, **kwargs: object) -> LoggerPort:
        """Return a new logger with the given fields permanently bound."""
        ...
