"""极简 HTTP/JSON 框架（仅标准库）：路由、JSON 收发、故障注入与客户端。"""
from __future__ import annotations

import json
import re
import socket
import threading
import urllib.error
import urllib.request
from http.client import HTTPException
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any, Callable, Optional
from urllib.parse import parse_qs, urlparse


class HttpError(Exception):
    def __init__(self, status: int, code: str, message: str, extra: Optional[dict] = None):
        super().__init__(message)
        self.status = status
        self.code = code
        self.message = message
        self.extra = extra or {}


class TransportError(Exception):
    """跨台 HTTP 调用结果不确定（连接失败 / 响应丢失 / 超时）。"""


class Request:
    def __init__(self, method: str, path: str, query: dict[str, str], body: Any, headers: dict[str, str]):
        self.method = method
        self.path = path
        self.query = query
        self.body = body if body is not None else {}
        self.headers = headers

    def q(self, key: str, default: Optional[str] = None) -> Optional[str]:
        return self.query.get(key, default)


RouteFn = Callable[[Request, dict[str, str]], tuple[int, Any]]


class Router:
    def __init__(self) -> None:
        self._routes: list[tuple[str, re.Pattern[str], RouteFn, str]] = []

    def add(self, method: str, pattern: str, fn: RouteFn) -> None:
        regex = "^" + re.sub(r"\{(\w+)\}", r"(?P<\1>[^/]+)", pattern) + "$"
        self._routes.append((method.upper(), re.compile(regex), fn, pattern))

    def get(self, pattern: str) -> Callable[[RouteFn], RouteFn]:
        return lambda fn: (self.add("GET", pattern, fn), fn)[1]

    def post(self, pattern: str) -> Callable[[RouteFn], RouteFn]:
        return lambda fn: (self.add("POST", pattern, fn), fn)[1]

    def delete(self, pattern: str) -> Callable[[RouteFn], RouteFn]:
        return lambda fn: (self.add("DELETE", pattern, fn), fn)[1]

    def match(self, method: str, path: str) -> Optional[tuple[RouteFn, dict[str, str]]]:
        for m, rx, fn, _pat in self._routes:
            if m != method.upper():
                continue
            mt = rx.match(path)
            if mt:
                return fn, {k: v for k, v in mt.groupdict().items() if v is not None}
        return None


class FaultBoard:
    """进程内故障规则（数据模拟用）。规则可一次性消费，用于演示回执丢失。"""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self.rules: list[dict[str, Any]] = []

    def add(self, rule: dict[str, Any]) -> dict[str, Any]:
        rule.setdefault("id", f"FAULT-{len(self.rules) + 1}")
        rule.setdefault("mode", "drop_response")
        rule.setdefault("once", True)
        rule.setdefault("consumed", False)
        with self._lock:
            self.rules = [r for r in self.rules if r.get("id") != rule["id"]]
            self.rules.append(rule)
        return rule

    def list(self) -> list[dict[str, Any]]:
        with self._lock:
            return [dict(r) for r in self.rules]

    def clear(self, rule_id: Optional[str] = None) -> None:
        with self._lock:
            if rule_id:
                self.rules = [r for r in self.rules if r.get("id") != rule_id]
            else:
                self.rules.clear()

    def consume(self, method: str, path: str) -> Optional[dict[str, Any]]:
        with self._lock:
            for rule in self.rules:
                if rule.get("consumed") and rule.get("once"):
                    continue
                if rule.get("method") and rule["method"].upper() != method.upper():
                    continue
                target = rule.get("path")
                hit = False
                if target:
                    hit = target == path
                if not hit and rule.get("path_regex"):
                    hit = re.search(rule["path_regex"], path) is not None
                if hit:
                    if rule.get("once"):
                        rule["consumed"] = True
                    return dict(rule)
        return None


def make_server(router: Router, host: str, port: int, faults: Optional[FaultBoard] = None) -> ThreadingHTTPServer:
    faults = faults or FaultBoard()

    class Handler(BaseHTTPRequestHandler):
        server_version = "FilmFlow/1.0"
        protocol_version = "HTTP/1.1"

        def log_message(self, fmt: str, *args: Any) -> None:
            # 简洁日志，便于演示观察
            try:
                print(f"  [http] {self.address_string()} {fmt % args}", flush=True)
            except Exception:
                pass

        def _send_json(self, payload: Any, status: int = 200) -> None:
            data = json.dumps(payload, ensure_ascii=False).encode("utf-8")
            self.send_response(status)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(data)))
            self.send_header("Cache-Control", "no-store")
            self.end_headers()
            self.wfile.write(data)

        def _send_error(self, err: HttpError) -> None:
            self._send_json(
                {"error": {"code": err.code, "message": err.message, **err.extra}},
                status=err.status,
            )

        def _dispatch(self, method: str) -> None:
            parsed = urlparse(self.path)
            path = parsed.path
            query = {k: v[-1] for k, v in parse_qs(parsed.query, keep_blank_values=True).items()}
            try:
                length = int(self.headers.get("Content-Length") or 0)
            except ValueError:
                length = 0
            raw = self.rfile.read(length) if length > 0 else b""
            body: Any = {}
            if raw:
                try:
                    body = json.loads(raw.decode("utf-8"))
                except (UnicodeDecodeError, json.JSONDecodeError) as exc:
                    raise HttpError(400, "bad_json", f"请求体不是合法 JSON: {exc}")
            headers = {k: v for k, v in self.headers.items()}
            req = Request(method, path, query, body, headers)

            match = router.match(method, path)
            if match is None:
                raise HttpError(404, "not_found", f"没有这个接口: {method} {path}")
            fn, kwargs = match
            result = fn(req, **kwargs)
            if isinstance(result, tuple) and len(result) == 2 and isinstance(result[0], int):
                status, payload = result
            else:
                status, payload = 200, result

            # 故障注入：业务已提交，仅丢弃响应（模拟回执丢失）。
            fault = faults.consume(method, path)
            if fault and fault.get("mode") == "drop_response":
                self.close_connection = True
                try:
                    self.connection.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, b"\x01\x00\x00\x00\x00\x00\x00\x00")
                except OSError:
                    pass
                return

            self._send_json(payload, status)

        def do_GET(self) -> None:  # noqa: N802
            self._guard("GET")

        def do_POST(self) -> None:  # noqa: N802
            self._guard("POST")

        def do_DELETE(self) -> None:  # noqa: N802
            self._guard("DELETE")

        def _guard(self, method: str) -> None:
            try:
                self._dispatch(method)
            except HttpError as exc:
                try:
                    self._send_error(exc)
                except (BrokenPipeError, ConnectionResetError):
                    self.close_connection = True
            except Exception as exc:  # noqa: BLE001
                import traceback
                traceback.print_exc()
                try:
                    self._send_json(
                        {"error": {"code": "internal", "message": f"服务器内部错误: {exc}"}},
                        status=500,
                    )
                except Exception:
                    self.close_connection = True

    server = ThreadingHTTPServer((host, port), Handler)
    server.daemon_threads = True
    server.faults = faults  # type: ignore[attr-defined]
    return server


# ---------------------------------------------------------------------------
# HTTP 客户端（跨台调用 / 演示驱动）
# ---------------------------------------------------------------------------

def request_json(
    method: str,
    url: str,
    body: Any = None,
    timeout: float = 8.0,
    headers: Optional[dict[str, str]] = None,
) -> tuple[int, Any]:
    """发起 JSON 请求；HTTP 错误返回 (status, json)，传输层问题抛 TransportError。"""
    hdrs = {"Accept": "application/json"}
    if headers:
        hdrs.update(headers)
    data = None
    if body is not None:
        data = json.dumps(body, ensure_ascii=False).encode("utf-8")
        hdrs["Content-Type"] = "application/json; charset=utf-8"
    req = urllib.request.Request(url, data=data, headers=hdrs, method=method.upper())
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            raw = resp.read()
            if not raw:
                return resp.status, {}
            return resp.status, json.loads(raw.decode("utf-8"))
    except urllib.error.HTTPError as exc:
        raw = exc.read().decode("utf-8", errors="replace")
        try:
            payload = json.loads(raw) if raw else {}
        except json.JSONDecodeError:
            payload = {"error": {"code": "http_error", "message": raw[:500]}}
        return exc.code, payload
    except (urllib.error.URLError, TimeoutError, HTTPException, OSError, ConnectionError) as exc:
        raise TransportError(f"{type(exc).__name__}: {exc}") from exc


def wait_health(base_url: str, timeout: float = 20.0) -> bool:
    import time

    deadline = time.time() + timeout
    last = None
    while time.time() < deadline:
        try:
            status, payload = request_json("GET", base_url.rstrip("/") + "/api/health", timeout=2.0)
            if status == 200 and payload.get("ok"):
                return True
        except TransportError as exc:
            last = exc
        time.sleep(0.25)
    raise RuntimeError(f"服务未在 {timeout}s 内就绪: {base_url} ({last})")
