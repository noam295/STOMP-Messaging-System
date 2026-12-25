#!/usr/bin/env python3
"""Local read-only trace viewer. No connection to Java or the SQL service."""
import argparse
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
from pathlib import Path
import time
from urllib.parse import parse_qs, unquote, urlsplit

try:
    from .trace_store import TraceStore
except ImportError:
    from trace_store import TraceStore

ASSETS = Path(__file__).resolve().parent


class ViewerHandler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, *_args):
        pass

    def send(self, status, data, kind="application/json; charset=utf-8"):
        payload = json.dumps(data, ensure_ascii=True).encode() if kind.startswith("application/json") else data
        self.send_response(status)
        self.send_header("Content-Type", kind)
        self.send_header("Content-Length", str(len(payload)))
        self.send_header("Cache-Control", "no-store")
        self.send_header("X-Content-Type-Options", "nosniff")
        self.send_header("Content-Security-Policy", "default-src 'self'; style-src 'self'; script-src 'self'; connect-src 'self'; img-src 'self' data:")
        self.end_headers()
        self.wfile.write(payload)

    def do_GET(self):
        try:
            parsed = urlsplit(self.path)
            path = unquote(parsed.path)
            query = parse_qs(parsed.query)
            if path in ("/", "/app.js", "/model.js", "/style.css"):
                name = "index.html" if path == "/" else path[1:]
                kind = "text/html" if name.endswith("html") else "text/css" if name.endswith("css") else "text/javascript"
                self.send(200, (ASSETS / name).read_bytes(), kind + "; charset=utf-8")
                return
            if path == "/api/runs":
                self.send(200, {"runs": self.server.store.runs()})
                return
            parts = path.strip("/").split("/")
            if len(parts) not in (3, 4) or parts[:2] != ["api", "runs"]:
                self.send(404, {"error": "Unknown endpoint"})
                return
            run_id = parts[2]
            if len(parts) == 3:
                self.send(200, self.server.store.metadata(run_id))
            elif parts[3] == "events":
                after = int(query.get("after", ["0"])[0])
                limit = int(query.get("limit", ["500"])[0])
                if after < 0 or not 1 <= limit <= 1000:
                    raise ValueError("after must be nonnegative; limit must be 1..1000")
                filters = {key: query[key][0] for key in ("connectionId", "commandId", "thread", "type", "channel") if key in query}
                self.send(200, self.server.store.page(run_id, after, limit, filters))
            elif parts[3] == "stream":
                self.stream(run_id, query)
            else:
                self.send(404, {"error": "Unknown endpoint"})
        except (BrokenPipeError, ConnectionResetError, TimeoutError):
            pass
        except FileNotFoundError:
            self.send(404, {"error": "Run is not available"})
        except (ValueError, OSError, UnicodeError):
            self.send(400, {"error": "Invalid request or unreadable run"})

    def stream(self, run_id, query):
        after = int(self.headers.get("Last-Event-ID") or query.get("after", ["0"])[0])
        if after < 0:
            raise ValueError("Invalid event position")
        self.server.store.path(run_id)
        self.send_response(200)
        self.send_header("Content-Type", "text/event-stream")
        self.send_header("Cache-Control", "no-cache")
        self.send_header("Connection", "close")
        self.end_headers()
        self.close_connection = True
        self.connection.settimeout(5)
        last_status = None
        heartbeat = 0
        try:
            while True:
                page = self.server.store.page(run_id, after, 500)
                for event in page["events"]:
                    self.wfile.write(("id: %s\ndata: %s\n\n" % (event["seq"], json.dumps(event))).encode())
                    after = event["seq"]
                status = {"run": page["run"], "warnings": page["warnings"], "partialFinalLine": page["partialFinalLine"]}
                if status != last_status:
                    self.wfile.write(("event: status\ndata: %s\n\n" % json.dumps(status)).encode())
                    last_status = status
                if time.monotonic() - heartbeat > 2:
                    self.wfile.write(b": viewer heartbeat; capture may be idle or incomplete\n\n")
                    heartbeat = time.monotonic()
                self.wfile.flush()
                # Metadata may see a terminal record appended after page() loaded
                # its events. Catch up through that record before ending the stream.
                if page["run"]["captureStatus"] == "stopped" and after >= max(page["lastSeq"], page["run"]["lastSeq"]):
                    self.wfile.write(b"event: end\ndata: {}\n\n")
                    self.wfile.flush()
                    return
                time.sleep(0.15)
        except FileNotFoundError:
            self.wfile.write(b'event: unavailable\ndata: {"error":"Run no longer available"}\n\n')
            self.wfile.flush()


def make_server(directory, host="127.0.0.1", port=8765):
    server = ThreadingHTTPServer((host, port), ViewerHandler)
    server.daemon_threads = True
    server.store = TraceStore(directory)
    return server


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--trace-dir", type=Path, default=ASSETS.parent / "trace-runs")
    parser.add_argument("--port", type=int, default=8765)
    args = parser.parse_args()
    server = make_server(args.trace_dir, port=args.port)
    print("STOMP visualizer: http://127.0.0.1:%s (traces: %s)" % (args.port, args.trace_dir.resolve()), flush=True)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()


if __name__ == "__main__":
    main()
