import fcntl
import json
import os
import re
import secrets
import signal
import tempfile
import threading
import time
import uuid
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlparse

ID_RE = re.compile(r"^[A-Za-z0-9_-]{1,64}$")
VALID_STATUSES = {"pending", "processing", "done", "failed"}


def env_str(key, default):
    value = os.environ.get(key)
    return value if value not in (None, "") else default


def env_int(key, default):
    try:
        return int(os.environ.get(key, "").strip())
    except ValueError:
        return default


def env_float(key, default):
    try:
        return float(os.environ.get(key, "").strip())
    except ValueError:
        return default


def env_bool(key, default):
    raw = os.environ.get(key)
    if raw is None:
        return default
    return raw.strip().lower() in {"1", "true", "yes", "on"}


class Settings:
    def __init__(self):
        cfg = {}
        config_file = env_str("CONFIG_FILE", "/etc/orders/config.json")
        if os.path.isfile(config_file):
            with open(config_file, "r", encoding="utf-8") as fh:
                cfg = json.load(fh)
        hostname = os.uname().nodename
        self.port = env_int("PORT", int(cfg.get("port", 8081)))
        self.data_dir = env_str("DATA_DIR", cfg.get("data_dir", "/data"))
        self.max_body = max(1, env_int("MAX_BODY_BYTES", int(cfg.get("max_body_bytes", 65536))))
        self.startup_delay_ms = max(0, env_int("STARTUP_DELAY_MS", int(cfg.get("startup_delay_ms", 0))))
        self.shutdown_drain_ms = max(0, env_int("SHUTDOWN_DRAIN_MS", 2000))
        self.shutdown_timeout_ms = max(1000, env_int("SHUTDOWN_TIMEOUT_MS", 5000))
        self.chaos_error_rate = min(1.0, max(0.0, env_float("CHAOS_ERROR_RATE", float(cfg.get("chaos_error_rate", 0)))))
        self.chaos_latency_ms = max(0, env_int("CHAOS_LATENCY_MS", int(cfg.get("chaos_latency_ms", 0))))
        self.write_fail_rate = min(1.0, max(0.0, env_float("WRITE_FAIL_RATE", float(cfg.get("write_fail_rate", 0)))))
        self.access_log_file = env_str("ACCESS_LOG_FILE", cfg.get("access_log_file", ""))
        self.log_format = env_str("LOG_FORMAT", cfg.get("log_format", "json")).lower()
        self.log_level = env_str("LOG_LEVEL", cfg.get("log_level", "info")).lower()
        self.instance = hostname
        self.pod_name = env_str("POD_NAME", hostname)
        self.pod_namespace = env_str("POD_NAMESPACE", "default")


class Store:
    def __init__(self, data_dir):
        self.data_dir = data_dir
        self.data_file = os.path.join(data_dir, "orders.json")
        self.lock_file = os.path.join(data_dir, "orders.lock")
        self.mu = threading.RLock()
        self.orders = {}
        self.sequence = 0
        os.makedirs(self.data_dir, mode=0o700, exist_ok=True)
        os.chmod(self.data_dir, 0o700)
        self._load()

    def _load(self):
        if not os.path.isfile(self.data_file):
            self._persist_unlocked()
            return
        with open(self.data_file, "r", encoding="utf-8") as fh:
            data = json.load(fh)
        self.orders = data.get("orders", {})
        self.sequence = int(data.get("sequence", len(self.orders)))

    def _persist_unlocked(self):
        with open(self.lock_file, "a+", encoding="utf-8") as lock:
            fcntl.flock(lock.fileno(), fcntl.LOCK_EX)
            try:
                tmp_fd, tmp_path = tempfile.mkstemp(prefix=".orders-", dir=self.data_dir)
                try:
                    os.fchmod(tmp_fd, 0o600)
                    with os.fdopen(tmp_fd, "w", encoding="utf-8") as fh:
                        json.dump({"sequence": self.sequence, "orders": self.orders}, fh)
                        fh.flush()
                        os.fsync(fh.fileno())
                    os.replace(tmp_path, self.data_file)
                except Exception:
                    try:
                        os.unlink(tmp_path)
                    except OSError:
                        pass
                    raise
            finally:
                fcntl.flock(lock.fileno(), fcntl.LOCK_UN)

    def writability_error(self):
        try:
            os.makedirs(self.data_dir, mode=0o700, exist_ok=True)
            fd, path = tempfile.mkstemp(prefix=".probe-", dir=self.data_dir)
            try:
                os.fchmod(fd, 0o600)
                os.write(fd, b"ok")
            finally:
                os.close(fd)
                os.unlink(path)
            return None
        except OSError as exc:
            return type(exc).__name__

    def create(self, payload):
        with self.mu:
            self.sequence += 1
            order_id = "ord-" + uuid.uuid4().hex[:12]
            now = datetime.now(timezone.utc).isoformat()
            order = {
                "id": order_id,
                "sequence": self.sequence,
                "item": payload["item"],
                "quantity": payload["quantity"],
                "customer": payload.get("customer", ""),
                "status": "pending",
                "created_at": now,
                "updated_at": now,
                "attempts": 0,
                "worker": "",
            }
            previous = self.orders.copy()
            self.orders[order_id] = order
            try:
                self._persist_unlocked()
            except Exception:
                self.orders = previous
                self.sequence -= 1
                raise
            return dict(order)

    def get(self, order_id):
        with self.mu:
            order = self.orders.get(order_id)
            return dict(order) if order else None

    def list(self, status=None, limit=100):
        with self.mu:
            items = [dict(o) for o in self.orders.values()]
        if status:
            items = [o for o in items if o["status"] == status]
        items.sort(key=lambda o: o["sequence"])
        return items[:limit], len(items)

    def patch(self, order_id, status, worker=""):
        with self.mu:
            current = self.orders.get(order_id)
            if current is None:
                return None, "not_found"
            if status not in VALID_STATUSES:
                return None, "invalid_status"
            if current["status"] in {"done", "failed"} and status != current["status"]:
                return None, "terminal"
            previous = dict(current)
            current["status"] = status
            current["updated_at"] = datetime.now(timezone.utc).isoformat()
            if status == "processing":
                current["attempts"] = int(current.get("attempts", 0)) + 1
            if worker:
                current["worker"] = worker[:64]
            try:
                self._persist_unlocked()
            except Exception:
                self.orders[order_id] = previous
                raise
            return dict(current), None


class App:
    def __init__(self, settings=None):
        self.settings = settings or Settings()
        self.store = Store(self.settings.data_dir)
        self.started_at = time.monotonic()
        self.ready = True
        self.lock = threading.Lock()
        self.request_counts = {}
        self.write_errors = 0
        self.last_write_error_at = 0.0
        self.access_log_mu = threading.Lock()
        self.log_mu = threading.Lock()
        self.handler_class = self._make_handler()

    def log(self, level, msg, **fields):
        if self.settings.log_level == "debug" and level == "debug":
            return
        entry = {
            "ts": datetime.now(timezone.utc).isoformat(),
            "level": level,
            "msg": msg,
            "instance": self.settings.instance,
            "pod": self.settings.pod_name,
            "namespace": self.settings.pod_namespace,
        }
        entry.update(fields)
        with self.log_mu:
            if self.settings.log_format == "json":
                print(json.dumps(entry, sort_keys=True), flush=True)
            else:
                print(" ".join(f"{k}={v}" for k, v in sorted(entry.items())), flush=True)

    def record_request(self, method, code):
        key = f"{method}|{code}"
        with self.lock:
            self.request_counts[key] = self.request_counts.get(key, 0) + 1

    def write_access_log(self, entry):
        path = self.settings.access_log_file
        if not path:
            return
        line = json.dumps(entry, sort_keys=True) + "\n"
        with self.access_log_mu:
            try:
                parent = os.path.dirname(path)
                if parent:
                    os.makedirs(parent, mode=0o750, exist_ok=True)
                with open(path, "a", encoding="utf-8") as fh:
                    os.chmod(path, 0o600)
                    fh.write(line)
            except OSError as exc:
                self.log("warn", "access log write failed", error=type(exc).__name__)

    def _make_handler(self):
        app = self

        class Handler(BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def log_message(self, fmt, *args):
                return

            def do_GET(self):
                self._dispatch("GET")

            def do_POST(self):
                self._dispatch("POST")

            def do_PATCH(self):
                self._dispatch("PATCH")

            def _send(self, code, payload, extra_headers=None):
                body = json.dumps(payload).encode("utf-8")
                self.send_response(code)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(body)))
                self.send_header("X-Instance", app.settings.instance)
                self.send_header("X-Pod-Name", app.settings.pod_name)
                for key, value in (extra_headers or {}).items():
                    self.send_header(key, value)
                self.end_headers()
                self.wfile.write(body)

            def _read_body(self):
                length = self.headers.get("Content-Length")
                if length is None:
                    if self.headers.get("Transfer-Encoding", "").lower() == "chunked":
                        return None, "unsupported_encoding"
                    return {}, None
                try:
                    size = int(length.strip())
                except ValueError:
                    return None, "bad_length"
                if size < 0:
                    return None, "bad_length"
                if size > app.settings.max_body:
                    return None, "too_large"
                raw = self.rfile.read(size) if size else b""
                if len(raw) != size:
                    return None, "bad_length"
                if not raw:
                    return {}, None
                try:
                    data = json.loads(raw.decode("utf-8"))
                except (ValueError, UnicodeDecodeError):
                    return None, "invalid_json"
                if not isinstance(data, dict):
                    return None, "invalid_json"
                return data, None

            def _dispatch(self, method):
                start = time.monotonic()
                request_id = secrets.token_hex(8)
                parsed = urlparse(self.path)
                path = parsed.path
                status_code = 500

                try:
                    if path == "/healthz" and method == "GET":
                        status_code = 200
                        self._send(200, {"status": "ok"})
                        return
                    if path == "/startupz" and method == "GET":
                        elapsed = (time.monotonic() - app.started_at) * 1000
                        if elapsed < app.settings.startup_delay_ms:
                            status_code = 503
                            self._send(503, {"status": "starting"})
                        else:
                            status_code = 200
                            self._send(200, {"status": "started"})
                        return
                    if path == "/readyz" and method == "GET":
                        elapsed = (time.monotonic() - app.started_at) * 1000
                        error = app.store.writability_error()
                        recent = (time.monotonic() - app.last_write_error_at) < 10
                        if not app.ready or elapsed < app.settings.startup_delay_ms or error or recent:
                            status_code = 503
                            self._send(503, {"status": "not_ready"})
                        else:
                            status_code = 200
                            self._send(200, {"status": "ready"})
                        return
                    if path == "/metrics" and method == "GET":
                        status_code = 200
                        self._send_metrics()
                        return
                    if path == "/info" and method == "GET":
                        status_code = 200
                        self._send(200, {
                            "instance": app.settings.instance,
                            "pod": app.settings.pod_name,
                            "namespace": app.settings.pod_namespace,
                            "persistent": True,
                        })
                        return

                    if app.settings.chaos_latency_ms > 0:
                        time.sleep(app.settings.chaos_latency_ms / 1000)
                    if app.settings.chaos_error_rate > 0 and secrets.randbelow(10000) < int(app.settings.chaos_error_rate * 10000):
                        status_code = 503
                        self._send(503, {"error": "chaos injection", "request_id": request_id})
                        return

                    if path == "/orders" and method == "GET":
                        query = parse_qs(parsed.query)
                        status_filter = query.get("status", [None])[0]
                        if status_filter and status_filter not in VALID_STATUSES:
                            status_code = 400
                            self._send(400, {"error": "invalid status filter"})
                            return
                        try:
                            limit = min(1000, max(1, int(query.get("limit", ["100"])[0])))
                        except ValueError:
                            status_code = 400
                            self._send(400, {"error": "invalid limit"})
                            return
                        items, total = app.store.list(status_filter, limit)
                        status_code = 200
                        self._send(200, {
                            "items": items,
                            "total": total,
                            "instance": app.settings.instance,
                            "pod": app.settings.pod_name,
                        })
                        return

                    if path == "/orders" and method == "POST":
                        payload, err = self._read_body()
                        if err:
                            status_code = 413 if err == "too_large" else 400
                            if err in {"too_large", "bad_length", "unsupported_encoding"}:
                                self.close_connection = True
                            self._send(status_code, {"error": err})
                            return
                        item = payload.get("item")
                        quantity = payload.get("quantity", 1)
                        customer = payload.get("customer", "")
                        if not isinstance(item, str) or not (1 <= len(item) <= 120):
                            status_code = 400
                            self._send(400, {"error": "item must be a string of 1..120 chars"})
                            return
                        if isinstance(quantity, bool) or not isinstance(quantity, int) or not (1 <= quantity <= 1000):
                            status_code = 400
                            self._send(400, {"error": "quantity must be an integer of 1..1000"})
                            return
                        if not isinstance(customer, str) or len(customer) > 80:
                            status_code = 400
                            self._send(400, {"error": "customer must be a string of at most 80 chars"})
                            return
                        if app.settings.write_fail_rate > 0 and secrets.randbelow(10000) < int(app.settings.write_fail_rate * 10000):
                            app.last_write_error_at = time.monotonic()
                            app.write_errors += 1
                            status_code = 503
                            self._send(503, {"error": "persistence unavailable"})
                            return
                        try:
                            order = app.store.create({"item": item, "quantity": quantity, "customer": customer})
                        except OSError:
                            app.last_write_error_at = time.monotonic()
                            app.write_errors += 1
                            status_code = 503
                            self._send(503, {"error": "persistence unavailable"})
                            return
                        status_code = 201
                        self._send(201, order)
                        return

                    match = re.fullmatch(r"/orders/([^/]+)", path)
                    if match:
                        order_id = match.group(1)
                        if not ID_RE.fullmatch(order_id):
                            status_code = 400
                            self._send(400, {"error": "invalid order id"})
                            return
                        if method == "GET":
                            order = app.store.get(order_id)
                            if order is None:
                                status_code = 404
                                self._send(404, {"error": "order not found"})
                            else:
                                status_code = 200
                                self._send(200, order)
                            return
                        if method == "PATCH":
                            payload, err = self._read_body()
                            if err:
                                status_code = 413 if err == "too_large" else 400
                                if err in {"too_large", "bad_length", "unsupported_encoding"}:
                                    self.close_connection = True
                                self._send(status_code, {"error": err})
                                return
                            target_status = payload.get("status")
                            if target_status not in VALID_STATUSES:
                                status_code = 400
                                self._send(400, {"error": "invalid status"})
                                return
                            if app.settings.write_fail_rate > 0 and secrets.randbelow(10000) < int(app.settings.write_fail_rate * 10000):
                                app.last_write_error_at = time.monotonic()
                                app.write_errors += 1
                                status_code = 503
                                self._send(503, {"error": "persistence unavailable"})
                                return
                            try:
                                order, problem = app.store.patch(order_id, target_status, app.settings.instance)
                            except OSError:
                                app.last_write_error_at = time.monotonic()
                                app.write_errors += 1
                                status_code = 503
                                self._send(503, {"error": "persistence unavailable"})
                                return
                            if problem == "not_found":
                                status_code = 404
                                self._send(404, {"error": "order not found"})
                            elif problem == "terminal":
                                status_code = 409
                                self._send(409, {"error": "order already finished"})
                            else:
                                status_code = 200
                                self._send(200, order)
                            return

                    status_code = 404
                    self._send(404, {"error": "not found"})
                finally:
                    duration_ms = round((time.monotonic() - start) * 1000, 3)
                    app.record_request(method, status_code)
                    app.write_access_log({
                        "ts": datetime.now(timezone.utc).isoformat(),
                        "method": method,
                        "path": path,
                        "status": status_code,
                        "duration_ms": duration_ms,
                        "request_id": request_id,
                        "instance": app.settings.instance,
                        "pod": app.settings.pod_name,
                    })
                    app.log("info", "request", request_id=request_id, method=method, path=path,
                            status=status_code, duration_ms=duration_ms)

            def _send_metrics(self):
                app = self.server.app
                lines = [
                    "# HELP orders_requests_total Total HTTP requests.",
                    "# TYPE orders_requests_total counter",
                ]
                with app.lock:
                    counts = dict(app.request_counts)
                    write_errors = app.write_errors
                for key in sorted(counts):
                    method, code = key.split("|")
                    lines.append(f'orders_requests_total{{instance="{app.settings.instance}",method="{method}",code="{code}"}} {counts[key]}')
                by_status = {s: 0 for s in VALID_STATUSES}
                with app.store.mu:
                    for order in app.store.orders.values():
                        by_status[order["status"]] = by_status.get(order["status"], 0) + 1
                lines.append("# HELP orders_items Current number of orders by status.")
                lines.append("# TYPE orders_items gauge")
                for status_name in sorted(by_status):
                    lines.append(f'orders_items{{instance="{app.settings.instance}",status="{status_name}"}} {by_status[status_name]}')
                lines.append("# TYPE orders_write_errors_total counter")
                lines.append(f"orders_write_errors_total {write_errors}")
                ready = 1 if app.ready and app.store.writability_error() is None else 0
                lines.append("# TYPE orders_ready gauge")
                lines.append(f"orders_ready {ready}")
                lines.append("# TYPE orders_uptime_seconds gauge")
                lines.append(f"orders_uptime_seconds {time.monotonic() - app.started_at:.3f}")
                body = ("\n".join(lines) + "\n").encode("utf-8")
                self.send_response(200)
                self.send_header("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

        return Handler


def create_server(app):
    server = ThreadingHTTPServer(("0.0.0.0", app.settings.port), app.handler_class)
    server.daemon_threads = True
    server.app = app
    return server


def main():
    settings = Settings()
    app = App(settings)
    server = create_server(app)
    app.log("info", "starting orders", port=settings.port, data_dir_configured=True)

    def shutdown(signum, frame):
        app.log("info", "shutdown initiated", signal=signum)
        app.ready = False
        threading.Thread(target=lambda: (time.sleep(settings.shutdown_drain_ms / 1000), server.shutdown()), daemon=True).start()

    signal.signal(signal.SIGTERM, shutdown)
    signal.signal(signal.SIGINT, shutdown)
    try:
        server.serve_forever(poll_interval=0.2)
    finally:
        server.server_close()
        app.log("info", "shutdown complete")


if __name__ == "__main__":
    main()
