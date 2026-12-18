"""DRY discovery pagination, OAuth2 token-expiry gate, and bounded ring buffer helpers."""

from __future__ import annotations

import hmac
import secrets
import threading
from collections import deque
from collections.abc import Callable, Iterator, Sequence
from dataclasses import dataclass, field

from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse, Response

from energy.entities.models import HesVendor
from seedwork import JsonValue
from simulators.common.chaos import ChaosEngine
from simulators.common.http_helpers import evaluate_rest_chaos_response
from simulators.common.world import UtilityAssetRegistry, canonicalize_entity_name

DEFAULT_RING_BUFFER_CAPACITY = 2_000


class BoundedRingBuffer[T]:
    """Thread-safe O(1)-memory ring buffer paired with an exact total count for soak stability."""

    def __init__(self, *, maxlen: int = DEFAULT_RING_BUFFER_CAPACITY) -> None:
        if isinstance(maxlen, bool) or maxlen < 1:
            raise ValueError(f"maxlen must be >= 1, got {maxlen!r}")
        self._lock = threading.Lock()
        self._items: deque[T] = deque(maxlen=maxlen)
        self._total = 0

    def append(self, item: T) -> None:
        with self._lock:
            self._items.append(item)
            self._total += 1

    @property
    def total_count(self) -> int:
        with self._lock:
            return self._total

    def snapshot(self) -> tuple[T, ...]:
        with self._lock:
            return tuple(self._items)

    def clear(self) -> None:
        with self._lock:
            self._items.clear()
            self._total = 0

    def __len__(self) -> int:
        with self._lock:
            return len(self._items)

    def __getitem__(self, index: int) -> T:
        with self._lock:
            return self._items[index]

    def __iter__(self) -> Iterator[T]:
        return iter(self.snapshot())


@dataclass
class OAuthTokenState:
    """Thread-safe simulated OAuth2 client-credentials issuer supporting deterministic 401 expiry."""

    require_auth: bool = False
    expire_every_n: int = 0
    _lock: threading.Lock = field(default_factory=threading.Lock, init=False, repr=False)
    _active_token: str = field(default="", init=False, repr=False)
    _issued_count: int = field(default=0, init=False)
    _authorized_calls: int = field(default=0, init=False)
    _expired_401_count: int = field(default=0, init=False)

    def __post_init__(self) -> None:
        self._active_token = f"sim-tok-{secrets.token_hex(8)}"

    @property
    def issued_count(self) -> int:
        with self._lock:
            return self._issued_count

    @property
    def expired_401_count(self) -> int:
        with self._lock:
            return self._expired_401_count

    def set_expire_every_n(self, expire_every_n: int) -> None:
        """Update token expiry cadence without invalidating active tokens or resetting metrics."""
        with self._lock:
            self.expire_every_n = expire_every_n

    def issue_token(self) -> dict[str, JsonValue]:
        with self._lock:
            self._issued_count += 1
            self._active_token = f"sim-tok-{self._issued_count:04d}-{secrets.token_hex(6)}"
            self._authorized_calls = 0
            return {
                "access_token": self._active_token,
                "token_type": "Bearer",
                "expires_in": 3600,
            }

    def check_request(self, request: Request) -> Response | None:
        """Enforce constant-time Bearer token comparison + deterministic expiry when enabled."""
        with self._lock:
            auth_header = request.headers.get("Authorization", "").strip()
            if not self.require_auth and not auth_header.startswith("Bearer "):
                return None
            if not self.require_auth and self.expire_every_n <= 0:
                return None
            if self.require_auth and not auth_header.startswith("Bearer "):
                return JSONResponse(
                    status_code=401,
                    content={
                        "error": "MISSING_BEARER_TOKEN",
                        "message": "Authorization: Bearer <token> header is required.",
                    },
                    headers={"WWW-Authenticate": "Bearer"},
                )
            if auth_header.startswith("Bearer "):
                provided = auth_header.removeprefix("Bearer ").strip()
                if self.require_auth and not hmac.compare_digest(provided, self._active_token):
                    return JSONResponse(
                        status_code=401,
                        content={
                            "error": "INVALID_OR_EXPIRED_TOKEN",
                            "message": "Bearer token is invalid or has been rotated.",
                        },
                        headers={"WWW-Authenticate": 'Bearer error="invalid_token"'},
                    )
            self._authorized_calls += 1
            if self.expire_every_n > 0 and self._authorized_calls % self.expire_every_n == 0:
                self._expired_401_count += 1
                self._active_token = f"sim-rotated-{secrets.token_hex(8)}"
                return JSONResponse(
                    status_code=401,
                    content={
                        "error": "TOKEN_EXPIRED",
                        "message": "Simulated OAuth2 token expiry; refresh via POST /oauth/token.",
                    },
                    headers={"WWW-Authenticate": 'Bearer error="invalid_token"'},
                )
            return None

    def reset(self, *, expire_every_n: int | None = None) -> None:
        with self._lock:
            if expire_every_n is not None:
                self.expire_every_n = expire_every_n
            self._active_token = f"sim-tok-{secrets.token_hex(8)}"
            self._issued_count = 0
            self._authorized_calls = 0
            self._expired_401_count = 0


def attach_component_health_route(
    app: FastAPI,
    *,
    component_id: str,
    chaos: ChaosEngine,
) -> None:
    """Attach a chaos-gated GET /health route so Connection test_connection detects FAULTED components."""

    @app.get("/health")
    async def component_health() -> Response:
        fault = evaluate_rest_chaos_response(chaos, vendor_label=component_id.upper())
        if fault is not None:
            return fault
        return JSONResponse(status_code=200, content={"status": "ok", "component": component_id})


def attach_entity_discovery_routes(
    app: FastAPI,
    *,
    vendor_label: str,
    registry: UtilityAssetRegistry,
    chaos: ChaosEngine,
    allowed_entities: Sequence[str],
    default_page_size_fn: Callable[[], int],
    is_degraded_fn: Callable[[], bool],
    hes_vendor: HesVendor | None = None,
    oauth_state: OAuthTokenState | None = None,
    on_request_served: Callable[[int], None] | None = None,
) -> None:
    """Attach standardized GET /discovery/entities, paginated GET /discovery/entities/{name}, and /oauth/token."""
    allowed_canonical = frozenset(
        name for item in allowed_entities if (name := canonicalize_entity_name(item)) is not None
    )

    if oauth_state is not None:

        @app.post("/oauth/token")
        async def issue_oauth_token() -> Response:
            fault = evaluate_rest_chaos_response(chaos, vendor_label=f"{vendor_label}_OAUTH")
            if fault is not None:
                return fault
            return JSONResponse(status_code=200, content=oauth_state.issue_token())

    @app.get("/discovery/entities")
    async def discover_entities(request: Request) -> Response:
        if oauth_state is not None:
            auth_err = oauth_state.check_request(request)
            if auth_err is not None:
                return auth_err
        fault = evaluate_rest_chaos_response(chaos, vendor_label=vendor_label)
        if fault is not None:
            return fault
        entities: list[JsonValue] = list(registry.discover_entity_schemas(allowed_entities))
        return JSONResponse(status_code=200, content={"entities": entities})

    @app.get("/discovery/entities/{entity_name}")
    async def fetch_entity_page(
        entity_name: str,
        request: Request,
        cursor: str | None = None,
        page_size: int | None = None,
    ) -> Response:
        if oauth_state is not None:
            auth_err = oauth_state.check_request(request)
            if auth_err is not None:
                return auth_err
        fault = evaluate_rest_chaos_response(chaos, vendor_label=vendor_label)
        if fault is not None:
            return fault

        canonical = canonicalize_entity_name(entity_name)
        if canonical is None or canonical not in allowed_canonical:
            return JSONResponse(
                status_code=404,
                content={
                    "error": "ENTITY_NOT_OWNED_BY_COMPONENT",
                    "message": (
                        f"Entity '{entity_name}' is not served by {vendor_label}; "
                        f"supported entities: {sorted(allowed_canonical)}."
                    ),
                },
            )
        effective_page_size = page_size if page_size is not None else default_page_size_fn()
        slice_res = registry.slice_entity(
            canonical,
            cursor=cursor,
            page_size=effective_page_size,
            hes_vendor=hes_vendor,
            inject_dirty=is_degraded_fn(),
        )
        if slice_res.is_err:
            err = slice_res.unwrap_err()
            return JSONResponse(
                status_code=400,
                content={"error": err.code, "message": err.message},
            )
        page = slice_res.unwrap()
        if on_request_served is not None:
            on_request_served(len(page.records))
        return JSONResponse(
            status_code=200,
            content={
                "entity": page.entity_name,
                "previous_cursor": page.previous_cursor,
                "next_cursor": page.next_cursor,
                "has_more": page.has_more,
                "records": list(page.records),
            },
        )
