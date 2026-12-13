"""Optional HTTP front-end for :class:`crashflow.external.ExternalService`.

Running the simulator as a separate process is the most honest way to show that
the engine and the receiver are independent: the fencing token and the
idempotency key have to survive a real socket round-trip.

Note on fault modes: ``crash_*`` rules call ``os._exit`` in whatever process
hosts the service. In HTTP mode that is the *server*, not the worker, so the
worker observes a transport failure and retries with the same idempotency key -
which is exactly the "response lost" scenario, just produced differently.
"""

from __future__ import annotations

import json
import threading
import urllib.error
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any

from crashflow.errors import ExternalUnavailable, StaleFencingToken
from crashflow.external import ExternalService


class HttpExternalClient:
    """Client for a remote simulator instance."""

    def __init__(self, base_url: str, *, timeout: float = 30.0) -> None:
        self.base_url = base_url.rstrip("/")
        self.timeout = timeout

    def call(
        self,
        *,
        idempotency_key: str,
        fencing_token: int,
        operation: str,
        params: dict | None = None,
    ) -> dict:
        body = json.dumps(
            {
                "idempotency_key": idempotency_key,
                "fencing_token": fencing_token,
                "operation": operation,
                "params": params or {},
            }
        ).encode("utf-8")
        request = urllib.request.Request(
            f"{self.base_url}/apply",
            data=body,
            headers={"Content-Type": "application/json"},
            method="POST",
        )
        try:
            with urllib.request.urlopen(request, timeout=self.timeout) as response:
                return json.loads(response.read().decode("utf-8"))
        except urllib.error.HTTPError as exc:
            payload = _safe_json(exc.read())
            if exc.code == 409:
                raise StaleFencingToken(
                    idempotency_key,
                    fencing_token,
                    int(payload.get("seen", -1)),
                ) from exc
            if exc.code == 503:
                raise ExternalUnavailable(payload.get("detail", "service unavailable")) from exc
            raise ValueError(f"external service rejected the call: {payload}") from exc
        except (urllib.error.URLError, TimeoutError, OSError) as exc:
            # The effect may already be committed on the far side. The caller
            # must retry with the same idempotency key, so this maps to the
            # retryable error rather than to a hard failure.
            raise ExternalUnavailable(
                f"transport failure talking to external service: {exc}"
            ) from exc


def _safe_json(raw: bytes) -> dict[str, Any]:
    try:
        data = json.loads(raw.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError):
        return {"detail": raw.decode("utf-8", "replace")}
    return data if isinstance(data, dict) else {"detail": data}


class _RequestHandler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    server_version = "CrashFlowExternalSimulator/1.0"

    def log_message(self, fmt: str, *args: Any) -> None:  # noqa: A003, ARG002
        return  # keep the test output clean

    def _respond(self, status: int, payload: dict) -> None:
        raw = json.dumps(payload).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(raw)))
        self.end_headers()
        self.wfile.write(raw)

    def do_POST(self) -> None:  # noqa: N802 - BaseHTTPRequestHandler API
        if self.path.rstrip("/") != "/apply":
            self._respond(404, {"error": "not_found"})
            return
        try:
            length = int(self.headers.get("Content-Length") or 0)
        except ValueError:
            self._respond(400, {"error": "bad_request", "detail": "invalid Content-Length"})
            return
        try:
            body = json.loads(self.rfile.read(length) or b"{}")
            key = body["idempotency_key"]
            token = int(body["fencing_token"])
            operation = body["operation"]
            params = body.get("params") or {}
        except (KeyError, TypeError, ValueError, json.JSONDecodeError) as exc:
            self._respond(400, {"error": "bad_request", "detail": str(exc)})
            return

        service: ExternalService = self.server.service  # type: ignore[attr-defined]
        try:
            result = service.apply(
                idempotency_key=key,
                fencing_token=token,
                operation=operation,
                params=params,
            )
        except StaleFencingToken as exc:
            self._respond(
                409,
                {
                    "error": "stale_fencing_token",
                    "key": exc.key,
                    "token": exc.token,
                    "seen": exc.seen,
                },
            )
        except ExternalUnavailable as exc:
            self._respond(503, {"error": "unavailable", "detail": str(exc)})
        except ValueError as exc:
            self._respond(400, {"error": "bad_request", "detail": str(exc)})
        else:
            self._respond(200, result)

    def do_GET(self) -> None:  # noqa: N802 - BaseHTTPRequestHandler API
        if self.path.rstrip("/") == "/audit":
            service: ExternalService = self.server.service  # type: ignore[attr-defined]
            raw = json.dumps(service.audit()).encode("utf-8")
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(raw)))
            self.end_headers()
            self.wfile.write(raw)
            return
        self._respond(404, {"error": "not_found"})


class ExternalHTTPServer:
    """Threaded HTTP wrapper around an :class:`ExternalService`."""

    def __init__(
        self,
        service: ExternalService,
        *,
        host: str = "127.0.0.1",
        port: int = 0,
    ) -> None:
        self.service = service
        self._httpd = ThreadingHTTPServer((host, port), _RequestHandler)
        self._httpd.service = service  # type: ignore[attr-defined]
        self._httpd.daemon_threads = True
        self._thread: threading.Thread | None = None

    @property
    def url(self) -> str:
        host, port = self._httpd.server_address[:2]
        return f"http://{host}:{port}"

    def start(self) -> ExternalHTTPServer:
        self._thread = threading.Thread(
            target=self._httpd.serve_forever, name="external-http", daemon=True
        )
        self._thread.start()
        return self

    def serve_forever(self) -> None:
        self._httpd.serve_forever()

    def stop(self) -> None:
        self._httpd.shutdown()
        self._httpd.server_close()
        if self._thread is not None:
            self._thread.join(timeout=5)
            self._thread = None

    def __enter__(self) -> ExternalHTTPServer:
        return self.start()

    def __exit__(self, *exc: object) -> None:
        self.stop()
