from __future__ import annotations

from dataclasses import dataclass


DEFAULT_USER_AGENT = "AuthorizedHTTPBurstTester/0.1"
CONTROLLED_HEADERS = {"host", "content-length", "connection"}


@dataclass(frozen=True)
class HttpRequestSpec:
    scheme: str
    host: str
    port: int
    method: str
    path: str
    custom_headers: dict[str, str] | None = None
    body: bytes = b""


def normalize_path(path: str) -> str:
    cleaned = path.strip() or "/"
    if not cleaned.startswith("/"):
        cleaned = f"/{cleaned}"
    return cleaned


def normalize_method(method: str) -> str:
    cleaned = method.strip().upper()
    if cleaned not in {"GET", "POST"}:
        raise ValueError("method must be GET or POST")
    return cleaned


def normalize_scheme(scheme: str) -> str:
    cleaned = scheme.strip().lower()
    if cleaned not in {"http", "https"}:
        raise ValueError("scheme must be http or https")
    return cleaned


def build_host_header(scheme: str, host: str, port: int) -> str:
    default_port = 443 if scheme == "https" else 80
    if port == default_port:
        return host
    return f"{host}:{port}"


def build_http_request(spec: HttpRequestSpec) -> bytes:
    scheme = normalize_scheme(spec.scheme)
    method = normalize_method(spec.method)
    host = spec.host.strip()
    path = normalize_path(spec.path)

    if not host:
        raise ValueError("host is required")
    if not (1 <= int(spec.port) <= 65535):
        raise ValueError("port must be between 1 and 65535")

    body = spec.body
    if method == "GET" and body:
        raise ValueError("GET requests cannot include a body")
    custom_headers = validate_custom_headers(spec.custom_headers or {})

    headers = [
        f"{method} {path} HTTP/1.1",
        f"Host: {build_host_header(scheme, host, int(spec.port))}",
        f"User-Agent: {DEFAULT_USER_AGENT}",
        "Accept: */*",
        "Connection: close",
        f"Content-Length: {len(body)}",
    ]
    for name, value in custom_headers.items():
        headers.append(f"{name}: {value}")
    headers.extend(["", ""])
    return "\r\n".join(headers).encode("ascii") + body


def validate_custom_headers(headers: dict[str, str]) -> dict[str, str]:
    validated: dict[str, str] = {}
    for raw_name, raw_value in headers.items():
        name = raw_name.strip()
        value = raw_value.strip()
        if not name:
            raise ValueError("custom header name cannot be empty")
        if "\r" in name or "\n" in name or ":" in name:
            raise ValueError(f"invalid custom header name: {name}")
        if name.lower() in CONTROLLED_HEADERS:
            raise ValueError(f"{name} is controlled by the app")
        if "\r" in value or "\n" in value:
            raise ValueError(f"invalid custom header value for {name}")
        validated[name] = value
    return validated


def parse_header_lines(text: str) -> dict[str, str]:
    headers: dict[str, str] = {}
    for line_number, raw_line in enumerate(text.splitlines(), start=1):
        line = raw_line.strip()
        if not line:
            continue
        if ":" not in line:
            raise ValueError(f"header line {line_number} must be in 'Name: value' format")
        name, value = line.split(":", 1)
        headers[name.strip()] = value.strip()
    return validate_custom_headers(headers)
