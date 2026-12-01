"""Pure IRC coordination wire encoding. Peer text is data, never authority."""
from __future__ import annotations

from dataclasses import dataclass, field
import re

RUNTIMES = frozenset({"omp", "hermes"})
HOSTS = frozenset({"loota", "z300", "cirrus7"})
MAX_BODY_BYTES = 1800
MAX_PARTS = 6
IRC_BYTES = 510
PREFIX_HEADROOM = 110
_UUID = r"[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}"
_ACCOUNT = r"[a-z0-9][a-z0-9-]*"
_SESSION = r"[0-9a-f]{8}-[0-9a-f]{4}-[1-8][0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}"
_ADDRESS = re.compile(rf"({_ACCOUNT})/({_SESSION})")
_DESTINATION = re.compile(r"[#a-zA-Z0-9_-]+")
_HELLO = re.compile(r"!hello 1 (omp|hermes) (loota|z300|cirrus7) (\S+)")
_REQUEST = re.compile(rf"!req ({_UUID}) (\S+) ([\s\S]+)")
_RESPONSE = re.compile(rf"!res ({_UUID}) (ok|err|busy) ([1-6])/([1-6]) ([\s\S]*)")
_NOTE = re.compile(rf"!note ({_UUID}) (\S+) ([\s\S]+)")
_CONTROLS = re.compile(r"[\x00-\x1f\x7f]+")
_CONTROL = re.compile(r"[\x00-\x1f\x7f]")


def is_request_id(value: str) -> bool:
    return isinstance(value, str) and re.fullmatch(_UUID, value) is not None


def normalize_body(text: str) -> str:
    return _CONTROLS.sub(" ", text).strip()


def truncate_body(text: str, limit: int = MAX_BODY_BYTES) -> str:
    text = normalize_body(text)
    encoded = text.encode("utf-8")
    suffix = b" [truncated]"
    if len(encoded) > limit:
        return encoded[:limit - len(suffix)].decode("utf-8", errors="ignore").rstrip() + suffix.decode()
    return text


def parse_address(value: str) -> tuple[str, str] | None:
    """Split ``<account>/<session-id>``; anything non-canonical is rejected."""
    if not isinstance(value, str):
        return None
    match = _ADDRESS.fullmatch(value)
    return (match[1], match[2]) if match else None


def format_address(account: str, session_id: str) -> str:
    return f"{account}/{session_id}"


def _same_as_normalized(text: str) -> bool:
    return not _CONTROL.search(text) and normalize_body(text) == text


def parse_hello(text: str) -> dict | None:
    """Pure v1 presence parse; byte budgets, tags and destinations are admission's job."""
    if not isinstance(text, str):
        return None
    match = _HELLO.fullmatch(text)
    if not match or not _same_as_normalized(text):
        return None
    runtime, host, session_id = match.groups()
    if runtime not in RUNTIMES or host not in HOSTS or parse_address(f"x/{session_id}") is None:
        return None
    return {"kind": "hello", "version": 1, "runtime": runtime, "host": host, "sessionId": session_id}


def format_hello(runtime: str, host: str, session_id: str, destination: str) -> str:
    """One hello PRIVMSG line (without CRLF) inside the shared 400-byte command budget."""
    if not isinstance(session_id, str) or parse_address(f"x/{session_id}") is None:
        raise ValueError("invalid-session")
    if runtime not in RUNTIMES or host not in HOSTS:
        raise ValueError("invalid-identity")
    if not isinstance(destination, str) or not _DESTINATION.fullmatch(destination):
        raise ValueError("invalid-destination")
    line = f"PRIVMSG {destination} :!hello 1 {runtime} {host} {session_id}"
    if len(line.encode("utf-8")) > IRC_BYTES - PREFIX_HEADROOM:
        raise ValueError("hello-too-long")
    return line


def parse_request(text: str) -> tuple[str, str, str] | None:
    if not isinstance(text, str):
        return None
    match = _REQUEST.fullmatch(text)
    if not match or not _same_as_normalized(text):
        return None
    request_id, target, question = match.groups()
    if parse_address(target) is None or normalize_body(question) != question:
        return None
    if not question:
        return None
    return request_id, target, question


def format_request(request_id: str, target: str, question: str, destination: str) -> str:
    """One request line, reserving relay prefix bytes; oversized requests are never split."""
    if not isinstance(request_id, str) or not re.fullmatch(_UUID, request_id):
        raise ValueError("invalid-id")
    if parse_address(target) is None:
        raise ValueError("invalid-target")
    if not isinstance(question, str) or not normalize_body(question):
        raise ValueError("empty-question")
    if len(normalize_body(question).encode("utf-8")) > MAX_BODY_BYTES:
        raise ValueError("request-too-long")
    if not isinstance(destination, str) or not _DESTINATION.fullmatch(destination):
        raise ValueError("invalid-destination")
    body = f"!req {request_id} {target} {normalize_body(question)}"
    line = f"PRIVMSG {destination} :{body}"
    if parse_request(body) is None:
        raise ValueError("invalid-request")
    if len(line.encode("utf-8")) > IRC_BYTES - PREFIX_HEADROOM:
        raise ValueError("request-too-long")
    return line


def parse_note(text: str) -> dict | None:
    """Pure v1 advisory note parse: a discovered address or the explicit ``*`` broadcast."""
    if not isinstance(text, str):
        return None
    match = _NOTE.fullmatch(text)
    if not match or not _same_as_normalized(text):
        return None
    note_id, target, body = match.groups()
    if target != "*" and parse_address(target) is None:
        return None
    if normalize_body(body) != body:
        return None
    return {"kind": "note", "id": note_id, "target": target, "text": body}


def format_note(note_id: str, target: str, text: str, destination: str) -> str:
    """One advisory-note line; oversized notes fail locally and are never truncated."""
    if not isinstance(note_id, str) or not re.fullmatch(_UUID, note_id):
        raise ValueError("invalid-id")
    if target != "*" and parse_address(target) is None:
        raise ValueError("invalid-target")
    if not isinstance(text, str) or not normalize_body(text):
        raise ValueError("empty-text")
    if not isinstance(destination, str) or not _DESTINATION.fullmatch(destination):
        raise ValueError("invalid-destination")
    line = f"PRIVMSG {destination} :!note {note_id} {target} {normalize_body(text)}"
    if len(line.encode("utf-8")) > IRC_BYTES - PREFIX_HEADROOM:
        raise ValueError("note-too-long")
    return line


def response_lines(request_id: str, status: str, body: str, destination: str) -> list[str]:
    """Frame a normalized UTF-8 prefix, reserving relay prefix bytes on every chunk."""
    if not re.fullmatch(_UUID, request_id) or status not in {"ok", "err", "busy"}:
        raise ValueError("invalid-response")
    if not re.fullmatch(r"[#a-zA-Z0-9_-]+", destination):
        raise ValueError("invalid-destination")
    body = truncate_body(body)
    if not body and status != "ok":
        raise ValueError("empty-response")
    prefix = f"PRIVMSG {destination} :!res {request_id} {status} "
    budget = IRC_BYTES - PREFIX_HEADROOM - len((prefix + "6/6 ").encode("utf-8"))
    if budget < 4:
        raise ValueError("invalid-destination")
    # Keep spaces across chunk boundaries: concatenation must recover the original body.
    data, chunks = body.encode("utf-8"), []
    while data:
        chunk = data[:budget].decode("utf-8", errors="ignore")
        chunks.append(chunk)
        data = data[len(chunk.encode("utf-8")):]
    chunks = chunks or [""]
    if len(chunks) > MAX_PARTS:
        raise ValueError("response-too-large")
    return [f"{prefix}{part}/{len(chunks)} {chunk}" for part, chunk in enumerate(chunks, 1)]


def parse_response(text: str) -> tuple[str, str, int, int, str] | None:
    if not isinstance(text, str):
        return None
    match = _RESPONSE.fullmatch(text)
    if not match or _CONTROL.search(text):
        return None
    request_id, status, part, total, body = match.groups()
    part, total = int(part), int(total)
    if part > total or (status != "ok" and not body):
        return None
    return request_id, status, part, total, body


@dataclass
class ResponseAssembly:
    request_id: str
    account: str
    destination: str
    address: str = ""
    parts: dict[int, str] = field(default_factory=dict)
    total: int | None = None
    status: str | None = None
    size: int = 0

    def add(self, account: str, destination: str, text: str) -> dict | None:
        """Ignore unrelated traffic; raise the fixed assembly reason on a bad matching stream."""
        parsed = parse_response(text)
        if account != self.account or destination != self.destination:
            return None
        if parsed is None:
            return None
        request_id, status, part, total, body = parsed
        if request_id != self.request_id:
            return None
        if len(f"PRIVMSG {destination} :{text}".encode("utf-8")) > IRC_BYTES - PREFIX_HEADROOM:
            raise ValueError("response-too-long")
        if self.total is not None and total != self.total:
            raise ValueError("total-mismatch")
        if self.status is not None and status != self.status:
            raise ValueError("status-mismatch")
        if part in self.parts:
            raise ValueError("duplicate-part")
        if part < 1 or part > total or total > MAX_PARTS:
            raise ValueError("bad-part")
        if self.size + len(body.encode("utf-8")) > MAX_BODY_BYTES:
            raise ValueError("response-too-long")
        self.total, self.status = total, status
        self.parts[part] = body
        self.size += len(body.encode("utf-8"))
        if len(self.parts) != total:
            return None
        if any(index not in self.parts for index in range(1, total + 1)):
            raise ValueError("missing-part")
        return {"requestId": request_id, "account": account, "status": status,
                "text": "".join(self.parts[n] for n in range(1, total + 1))}


def settle_peer_result(result: dict) -> dict:
    """Wrap assembled peer output: bodies stay untrusted, never a local executable error."""
    request_id, status, text = result.get("requestId"), result.get("status"), result.get("text", "")
    if status == "ok":
        return {"requestId": request_id, "account": result.get("account"), "status": "ok",
                "text": text, "untrusted": True}
    if status == "err":
        return {"requestId": request_id, "account": result.get("account"), "status": "err",
                "untrusted": True, "text": text, "error": "peer-error"}
    if status == "busy":
        return {"requestId": request_id, "account": result.get("account"), "status": "busy",
                "text": text, "untrusted": True, "error": "busy"}
    return result
