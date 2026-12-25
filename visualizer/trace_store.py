"""Read-only JSONL access. Cache one selected run; incrementally read its appended bytes."""
import json
from pathlib import Path
import re
import threading

RUN_ID = re.compile(r"stomp-trace-[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}\Z")
MAX_BYTES = 50 * 1024 * 1024


def decode_record(line, run_id):
    def invalid_constant(_value):
        raise ValueError("Non-JSON numeric constant")
    event = json.loads(line, parse_constant=invalid_constant)
    if not isinstance(event, dict) or event.get("schemaVersion") != 1 or event.get("runId") != run_id:
        raise ValueError("Unsupported schema or wrong run")
    if type(event.get("seq")) is not int or event["seq"] <= 0:
        raise ValueError("Invalid sequence")
    for key in ("type", "component", "thread", "timestamp"):
        if not isinstance(event.get(key), str):
            raise ValueError("Missing core field")
    if (event.get("mode") not in ("tpc", "reactor") or type(event.get("monotonicNs")) is not int
            or event["monotonicNs"] < 0 or not isinstance(event.get("details", {}), dict)):
        raise ValueError("Invalid mode, timing or details")
    return event


class TraceStore:
    def __init__(self, directory):
        self.directory = Path(directory).resolve()
        self.lock = threading.RLock()
        self.cached = None
        self.events = []
        self.warnings = []
        self.offset = 0
        self.identity = None
        self.partial = False

    def path(self, run_id):
        if not RUN_ID.fullmatch(run_id):
            raise ValueError("Invalid run ID")
        path = self.directory / (run_id + ".jsonl")
        if path.is_symlink() or path.resolve().parent != self.directory:
            raise ValueError("Run must be a regular file inside the trace directory")
        if not path.is_file():
            raise FileNotFoundError("Run is not available")
        if path.stat().st_size > MAX_BYTES:
            raise ValueError("Run exceeds the supported 50 MiB limit")
        return path

    def runs(self):
        if not self.directory.exists():
            return []
        result = []
        for path in sorted(self.directory.glob("stomp-trace-*.jsonl"), key=lambda p: p.stat().st_mtime, reverse=True):
            try:
                result.append(self.metadata(path.stem))
            except (ValueError, OSError, UnicodeError):
                continue
        return result

    def metadata(self, run_id):
        path = self.path(run_id)
        with path.open("rb") as source:
            first = source.readline(65536)
            try:
                header = decode_record(first, run_id)
            except (ValueError, UnicodeError):
                raise ValueError("Run header is incomplete or invalid")
            if (not isinstance(header, dict) or header.get("runId") != run_id or header.get("schemaVersion") != 1 or
                    header.get("details", {}).get("producer") != "stomp-visualizer-v1"):
                raise ValueError("Unrecognized run")
            source.seek(max(0, path.stat().st_size - 8192))
            tail_bytes = source.read()
            tail = tail_bytes.splitlines()
            if tail_bytes and not tail_bytes.endswith(b"\n"):
                tail = tail[:-1]
        last = None
        for line in reversed(tail):
            try:
                candidate = decode_record(line, run_id)
                if candidate.get("runId") == run_id:
                    last = candidate
                    break
            except (ValueError, UnicodeError, AttributeError):
                continue
        terminal = last if last and last.get("type") == "trace.capture_stopped" else None
        return {"runId": run_id, "mode": header.get("mode"), "bytes": path.stat().st_size,
                "startedAt": header.get("timestamp"), "endNs": (last or header).get("monotonicNs", 0),
                "lastSeq": (last or header).get("seq", 0),
                "captureStatus": "stopped" if terminal else "unknown",
                "stopReason": terminal.get("details", {}).get("reason") if terminal else None,
                "droppedTotal": terminal.get("details", {}).get("droppedTotal", 0) if terminal else None}

    def load(self, run_id):
        with self.lock:
            path = self.path(run_id)
            info = path.stat()
            identity = (info.st_dev, info.st_ino)
            if self.cached != run_id or self.identity != identity or info.st_size < self.offset:
                self.cached, self.identity = run_id, identity
                self.events, self.warnings, self.offset = [], [], 0
            self.partial = False
            with path.open("rb") as source:
                source.seek(self.offset)
                while True:
                    start = source.tell()
                    line = source.readline()
                    if not line:
                        break
                    if not line.endswith(b"\n"):
                        self.partial = True
                        break  # Re-read this last line when more bytes arrive.
                    self.offset = source.tell()
                    try:
                        event = decode_record(line, run_id)
                        if self.events and event["seq"] <= self.events[-1]["seq"]:
                            raise ValueError("non-increasing sequence")
                        self.events.append(event)
                    except (ValueError, UnicodeError, TypeError) as error:
                        if len(self.warnings) < 100:
                            self.warnings.append({"offset": start, "message": "Malformed record skipped"})
            return self.events

    def page(self, run_id, after=0, limit=500, filters=None):
        with self.lock:
            events = self.load(run_id)
            filters = filters or {}
            selected = []
            for event in events:
                if event["seq"] <= after:
                    continue
                def field(key):
                    if key == "channel":
                        return event.get(key) or event.get("details", {}).get(key, "")
                    return event.get(key, "")
                if any(str(field(key)) != value for key, value in filters.items() if value):
                    continue
                selected.append(event)
                if len(selected) >= limit:
                    break
            return {"events": selected, "nextAfter": selected[-1]["seq"] if selected else after,
                    "lastSeq": events[-1]["seq"] if events else 0,
                    "warnings": list(self.warnings), "partialFinalLine": self.partial,
                    "run": self.metadata(run_id)}
