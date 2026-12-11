"""SSTI-safe Jinja2 SandboxedEnvironment template renderer with secret scrubbing."""

from __future__ import annotations

from collections import OrderedDict
from collections.abc import Iterator

from jinja2 import ChainableUndefined, Template, TemplateError
from jinja2.exceptions import SecurityError
from jinja2.sandbox import SandboxedEnvironment

from notification.domain import NotificationTemplateError
from security import scrub_json_dict, scrub_string_value
from seedwork import DomainError, JsonDict, Result


class _SilentUndefined(ChainableUndefined):
    """Render undefined template placeholders as empty string instead of failing delivery."""

    def __str__(self) -> str:
        return ""

    def __iter__(self) -> Iterator[object]:
        return iter(())

    def __bool__(self) -> bool:
        return False


class Jinja2TemplateRenderer:
    """Sandboxed Jinja2 template renderer preventing SSTI and credential leaks."""

    def __init__(self, *, max_cache_size: int = 512) -> None:
        self._env = SandboxedEnvironment(
            undefined=_SilentUndefined,
            autoescape=False,
        )
        self._max_cache_size = max(1, max_cache_size)
        self._cache: OrderedDict[str, Template] = OrderedDict()

    def _compile(self, template_str: str) -> Template:
        cached = self._cache.get(template_str)
        if cached is not None:
            self._cache.move_to_end(template_str)
            return cached
        compiled = self._env.from_string(template_str)
        self._cache[template_str] = compiled
        if len(self._cache) > self._max_cache_size:
            self._cache.popitem(last=False)
        return compiled

    def scrub_payload(self, payload: JsonDict) -> JsonDict:
        """Recursively redact sensitive keys and credential patterns from JSON payloads."""
        return scrub_json_dict(payload)

    def scrub_text(self, value: str) -> str:
        """Redact credential patterns (Bearer tokens, DSNs, PEM keys) from free text."""
        return scrub_string_value(value)

    def render(self, template_str: str, context: JsonDict) -> Result[str, DomainError]:
        scrubbed_context = scrub_json_dict(context)
        try:
            compiled = self._compile(template_str)
            rendered = compiled.render(**scrubbed_context)
        except (SecurityError, TemplateError, TypeError, ValueError) as exc:
            return Result.fail(
                NotificationTemplateError(
                    code="NOTIFICATION_TEMPLATE_RENDER_FAILED",
                    message=f"Template rendering failed: {scrub_string_value(str(exc))}",
                    remediation_hint=(
                        "Inspect notification template syntax and ensure no unsafe sandbox expressions."
                    ),
                )
            )
        return Result.ok(scrub_string_value(rendered))
