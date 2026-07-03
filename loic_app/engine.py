from __future__ import annotations

import asyncio
import csv
import io
import json
import socket
import ssl
import threading
import time
from dataclasses import asdict, dataclass, field
from typing import Callable

from .request_builder import HttpRequestSpec, build_http_request, normalize_scheme


ProgressCallback = Callable[["BurstMetrics"], None]
RESPONSE_MODES = {"read_response", "headers_only", "write_and_close"}


@dataclass(frozen=True)
class BurstConfig:
    scheme: str
    host: str
    port: int
    path: str
    method: str
    total_requests: int
    interval_ms: float
    response_mode: str = "read_response"
    max_concurrent_requests: int = 10
    connect_timeout_seconds: float = 5.0
    read_timeout_seconds: float = 5.0
    ramp_up_seconds: float = 0.0
    start_interval_ms: float | None = None
    custom_headers: dict[str, str] = field(default_factory=dict)
    body: bytes = b""
    response_max_bytes: int = 65_536


@dataclass(frozen=True)
class BurstMetrics:
    scheduled: int = 0
    sent: int = 0
    responses: int = 0
    failed: int = 0
    in_flight: int = 0
    status_2xx: int = 0
    status_3xx: int = 0
    status_4xx: int = 0
    status_5xx: int = 0
    other_status: int = 0
    timeouts: int = 0
    connection_errors: int = 0
    read_errors: int = 0
    write_errors: int = 0
    latency_min_ms: float = 0.0
    latency_avg_ms: float = 0.0
    latency_max_ms: float = 0.0
    latency_p95_ms: float = 0.0
    latency_p99_ms: float = 0.0
    stopped: bool = False
    aborted: bool = False
    finished: bool = False
    last_error: str = ""
    elapsed_seconds: float = 0.0


@dataclass(frozen=True)
class SingleResponse:
    status_line: str
    raw_text: str
    bytes_read: int
    status_code: int | None = None
    truncated: bool = False


class BurstRunner:
    def __init__(self, on_progress: ProgressCallback | None = None) -> None:
        self._on_progress = on_progress
        self._thread: threading.Thread | None = None
        self._stop_event = threading.Event()
        self._abort_event = threading.Event()
        self._lock = threading.Lock()
        self._started_at = 0.0
        self._metrics = BurstMetrics()
        self._latencies_ms: list[float] = []
        self._config: BurstConfig | None = None
        self._last_report: dict[str, object] | None = None

    @property
    def running(self) -> bool:
        return self._thread is not None and self._thread.is_alive()

    def start(self, config: BurstConfig) -> None:
        if self.running:
            raise RuntimeError("runner is already running")
        validate_config(config)
        self._stop_event.clear()
        self._abort_event.clear()
        self._started_at = time.monotonic()
        self._config = config
        self._last_report = None
        with self._lock:
            self._latencies_ms = []
        self._set_metrics(BurstMetrics())
        self._thread = threading.Thread(
            target=self._run_thread,
            args=(config,),
            name="http-burst-runner",
            daemon=True,
        )
        self._thread.start()

    def stop(self) -> None:
        self._stop_event.set()

    def abort(self) -> None:
        self._abort_event.set()
        self._stop_event.set()

    def snapshot(self) -> BurstMetrics:
        with self._lock:
            return self._metrics

    def last_report(self) -> dict[str, object] | None:
        with self._lock:
            return self._last_report

    def export_report_json(self) -> str:
        report = self.last_report()
        if report is None:
            report = self._build_report()
        return json.dumps(report, indent=2, sort_keys=True)

    def export_report_csv(self) -> str:
        report = self.last_report()
        if report is None:
            report = self._build_report()
        output = io.StringIO()
        writer = csv.writer(output)
        writer.writerow(["section", "metric", "value"])
        for key, value in report["metrics"].items():
            writer.writerow(["metrics", key, value])
        for key, value in report["config"].items():
            if key == "body":
                value = f"{len(value)} bytes"
            writer.writerow(["config", key, value])
        return output.getvalue()

    def _run_thread(self, config: BurstConfig) -> None:
        try:
            asyncio.run(self._run(config))
        except Exception as exc:
            self._bump(failed=1, last_error=str(exc), finished=True)
        finally:
            with self._lock:
                self._last_report = self._build_report_locked()

    async def _run(self, config: BurstConfig) -> None:
        active: set[asyncio.Task[None]] = set()
        semaphore = asyncio.Semaphore(config.max_concurrent_requests)

        for index in range(config.total_requests):
            if self._stop_event.is_set():
                break

            self._bump(scheduled=1)
            task = asyncio.create_task(self._send_one(config, semaphore))
            active.add(task)
            task.add_done_callback(active.discard)

            elapsed_seconds = time.monotonic() - self._started_at
            interval_seconds = interval_for_request(config, elapsed_seconds) / 1000.0
            if interval_seconds > 0:
                await asyncio.sleep(interval_seconds)
            else:
                await asyncio.sleep(0)

        while active:
            if self._abort_event.is_set():
                for task in list(active):
                    task.cancel()
                await asyncio.gather(*active, return_exceptions=True)
                break
            await asyncio.sleep(0.05)

        self._bump(
            stopped=self._stop_event.is_set(),
            aborted=self._abort_event.is_set(),
            finished=True,
        )

    async def _send_one(self, config: BurstConfig, semaphore: asyncio.Semaphore) -> None:
        async with semaphore:
            if self._abort_event.is_set():
                return
            await self._send_one_locked(config)

    async def _send_one_locked(self, config: BurstConfig) -> None:
        self._bump(in_flight=1)
        writer: asyncio.StreamWriter | None = None
        started_at = time.perf_counter()
        try:
            scheme = normalize_scheme(config.scheme)
            request = build_http_request(
                HttpRequestSpec(
                    scheme=scheme,
                    host=config.host,
                    port=config.port,
                    method=config.method,
                    path=config.path,
                    custom_headers=config.custom_headers,
                    body=config.body,
                )
            )
            ssl_context = ssl.create_default_context() if scheme == "https" else None
            try:
                reader, writer = await asyncio.wait_for(
                    asyncio.open_connection(
                        host=config.host,
                        port=config.port,
                        ssl=ssl_context,
                        server_hostname=config.host if ssl_context else None,
                    ),
                    timeout=config.connect_timeout_seconds,
                )
            except asyncio.TimeoutError as exc:
                self._record_failure("connection timeout", timeout=True, connection=True)
                return
            except (OSError, socket.gaierror) as exc:
                self._record_failure(str(exc), connection=True)
                return

            try:
                writer.write(request)
                await asyncio.wait_for(writer.drain(), timeout=config.connect_timeout_seconds)
            except asyncio.TimeoutError:
                self._record_failure("write timeout", timeout=True, write=True)
                return
            except (ConnectionError, OSError) as exc:
                self._record_failure(str(exc), write=True)
                return

            self._bump(sent=1)

            if config.response_mode == "write_and_close":
                self._record_latency(started_at)
                return

            try:
                if config.response_mode == "headers_only":
                    response = await read_response_headers(reader, config)
                else:
                    response = await read_response_body(reader, config)
            except asyncio.TimeoutError:
                self._record_failure("read timeout", timeout=True, read=True)
                return
            except (asyncio.IncompleteReadError, ConnectionError, OSError) as exc:
                self._record_failure(str(exc), read=True)
                return

            if not response:
                self._record_failure("no response received", read=True)
                return

            status_code = parse_status_code(response)
            self._record_latency(started_at)
            self._bump(responses=1, **status_counter_kwargs(status_code))
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            self._record_failure(str(exc))
        finally:
            if writer is not None:
                writer.close()
                try:
                    await asyncio.wait_for(writer.wait_closed(), timeout=1.0)
                except Exception:
                    pass
            self._bump(in_flight=-1)

    def _record_latency(self, started_at: float) -> None:
        latency_ms = (time.perf_counter() - started_at) * 1000.0
        with self._lock:
            self._latencies_ms.append(latency_ms)
        self._bump()

    def _record_failure(
        self,
        message: str,
        *,
        timeout: bool = False,
        connection: bool = False,
        read: bool = False,
        write: bool = False,
    ) -> None:
        self._bump(
            failed=1,
            timeouts=1 if timeout else 0,
            connection_errors=1 if connection else 0,
            read_errors=1 if read else 0,
            write_errors=1 if write else 0,
            last_error=message,
        )

    def _bump(
        self,
        *,
        scheduled: int = 0,
        sent: int = 0,
        responses: int = 0,
        failed: int = 0,
        in_flight: int = 0,
        status_2xx: int = 0,
        status_3xx: int = 0,
        status_4xx: int = 0,
        status_5xx: int = 0,
        other_status: int = 0,
        timeouts: int = 0,
        connection_errors: int = 0,
        read_errors: int = 0,
        write_errors: int = 0,
        stopped: bool | None = None,
        aborted: bool | None = None,
        finished: bool | None = None,
        last_error: str | None = None,
    ) -> None:
        with self._lock:
            current = self._metrics
            latency = latency_summary(self._latencies_ms)
            self._metrics = BurstMetrics(
                scheduled=current.scheduled + scheduled,
                sent=current.sent + sent,
                responses=current.responses + responses,
                failed=current.failed + failed,
                in_flight=max(0, current.in_flight + in_flight),
                status_2xx=current.status_2xx + status_2xx,
                status_3xx=current.status_3xx + status_3xx,
                status_4xx=current.status_4xx + status_4xx,
                status_5xx=current.status_5xx + status_5xx,
                other_status=current.other_status + other_status,
                timeouts=current.timeouts + timeouts,
                connection_errors=current.connection_errors + connection_errors,
                read_errors=current.read_errors + read_errors,
                write_errors=current.write_errors + write_errors,
                latency_min_ms=latency["min"],
                latency_avg_ms=latency["avg"],
                latency_max_ms=latency["max"],
                latency_p95_ms=latency["p95"],
                latency_p99_ms=latency["p99"],
                stopped=current.stopped if stopped is None else stopped,
                aborted=current.aborted if aborted is None else aborted,
                finished=current.finished if finished is None else finished,
                last_error=current.last_error if last_error is None else last_error,
                elapsed_seconds=time.monotonic() - self._started_at if self._started_at else 0.0,
            )
            snapshot = self._metrics

        if self._on_progress is not None:
            self._on_progress(snapshot)

    def _set_metrics(self, metrics: BurstMetrics) -> None:
        with self._lock:
            self._metrics = metrics
        if self._on_progress is not None:
            self._on_progress(metrics)

    def _build_report(self) -> dict[str, object]:
        with self._lock:
            return self._build_report_locked()

    def _build_report_locked(self) -> dict[str, object]:
        config_dict = asdict(self._config) if self._config is not None else {}
        if "body" in config_dict:
            config_dict["body"] = config_dict["body"].decode("utf-8", errors="replace")
        return {
            "generated_at": time.strftime("%Y-%m-%dT%H:%M:%S%z"),
            "config": config_dict,
            "metrics": asdict(self._metrics),
            "latencies_ms": list(self._latencies_ms),
        }


def validate_config(config: BurstConfig) -> None:
    normalize_scheme(config.scheme)
    if config.response_mode not in RESPONSE_MODES:
        raise ValueError("response_mode must be read_response, headers_only, or write_and_close")
    if not config.host.strip():
        raise ValueError("host is required")
    if not (1 <= int(config.port) <= 65535):
        raise ValueError("port must be between 1 and 65535")
    if config.total_requests < 1:
        raise ValueError("total_requests must be at least 1")
    if config.interval_ms < 0:
        raise ValueError("interval_ms cannot be negative")
    if config.start_interval_ms is not None and config.start_interval_ms < 0:
        raise ValueError("start_interval_ms cannot be negative")
    if config.max_concurrent_requests < 1:
        raise ValueError("max_concurrent_requests must be at least 1")
    if config.connect_timeout_seconds <= 0:
        raise ValueError("connect_timeout_seconds must be positive")
    if config.read_timeout_seconds <= 0:
        raise ValueError("read_timeout_seconds must be positive")
    if config.ramp_up_seconds < 0:
        raise ValueError("ramp_up_seconds cannot be negative")
    if config.response_max_bytes < 1:
        raise ValueError("response_max_bytes must be at least 1")
    build_http_request(
        HttpRequestSpec(
            scheme=config.scheme,
            host=config.host,
            port=config.port,
            method=config.method,
            path=config.path,
            custom_headers=config.custom_headers,
            body=config.body,
        )
    )


def interval_for_request(config: BurstConfig, elapsed_seconds: float) -> float:
    start_interval = config.start_interval_ms
    if start_interval is None:
        start_interval = config.interval_ms
    if config.ramp_up_seconds <= 0:
        return config.interval_ms
    ramp_fraction = min(1.0, max(0.0, elapsed_seconds) / config.ramp_up_seconds)
    return start_interval + (config.interval_ms - start_interval) * ramp_fraction


async def read_response_headers(reader: asyncio.StreamReader, config: BurstConfig) -> bytes:
    return await asyncio.wait_for(
        reader.readuntil(b"\r\n\r\n"),
        timeout=config.read_timeout_seconds,
    )


async def read_response_body(reader: asyncio.StreamReader, config: BurstConfig) -> bytes:
    chunks: list[bytes] = []
    bytes_read = 0

    while bytes_read < config.response_max_bytes:
        remaining = config.response_max_bytes - bytes_read
        chunk = await asyncio.wait_for(
            reader.read(min(4096, remaining)),
            timeout=config.read_timeout_seconds,
        )
        if not chunk:
            break
        chunks.append(chunk)
        bytes_read += len(chunk)

    return b"".join(chunks)


async def fetch_single_response(config: BurstConfig, max_bytes: int = 65_536) -> SingleResponse:
    validate_config(config)
    if max_bytes < 1:
        raise ValueError("max_bytes must be at least 1")

    scheme = normalize_scheme(config.scheme)
    request = build_http_request(
        HttpRequestSpec(
            scheme=scheme,
            host=config.host,
            port=config.port,
            method=config.method,
            path=config.path,
            custom_headers=config.custom_headers,
            body=config.body,
        )
    )

    ssl_context = ssl.create_default_context() if scheme == "https" else None
    writer: asyncio.StreamWriter | None = None
    try:
        reader, writer = await asyncio.wait_for(
            asyncio.open_connection(
                host=config.host,
                port=config.port,
                ssl=ssl_context,
                server_hostname=config.host if ssl_context else None,
            ),
            timeout=config.connect_timeout_seconds,
        )
        writer.write(request)
        await asyncio.wait_for(writer.drain(), timeout=config.connect_timeout_seconds)
        raw = await read_response_body(
            reader,
            BurstConfig(
                scheme=config.scheme,
                host=config.host,
                port=config.port,
                path=config.path,
                method=config.method,
                total_requests=1,
                interval_ms=0,
                response_mode="read_response",
                max_concurrent_requests=1,
                connect_timeout_seconds=config.connect_timeout_seconds,
                read_timeout_seconds=config.read_timeout_seconds,
                custom_headers=config.custom_headers,
                body=config.body,
                response_max_bytes=max_bytes,
            ),
        )
    finally:
        if writer is not None:
            writer.close()
            try:
                await asyncio.wait_for(writer.wait_closed(), timeout=1.0)
            except Exception:
                pass

    raw_text = raw.decode("utf-8", errors="replace")
    status_line = raw_text.splitlines()[0] if raw_text else "No response body received"
    return SingleResponse(
        status_line=status_line,
        raw_text=raw_text,
        bytes_read=len(raw),
        status_code=parse_status_code(raw),
        truncated=len(raw) >= max_bytes,
    )


def perform_single_request(config: BurstConfig, max_bytes: int = 65_536) -> SingleResponse:
    return asyncio.run(fetch_single_response(config, max_bytes=max_bytes))


def parse_status_code(response: bytes) -> int | None:
    line = response.split(b"\r\n", 1)[0]
    parts = line.split()
    if len(parts) < 2:
        return None
    try:
        return int(parts[1])
    except ValueError:
        return None


def status_counter_kwargs(status_code: int | None) -> dict[str, int]:
    if status_code is None:
        return {"other_status": 1}
    if 200 <= status_code <= 299:
        return {"status_2xx": 1}
    if 300 <= status_code <= 399:
        return {"status_3xx": 1}
    if 400 <= status_code <= 499:
        return {"status_4xx": 1}
    if 500 <= status_code <= 599:
        return {"status_5xx": 1}
    return {"other_status": 1}


def latency_summary(values: list[float]) -> dict[str, float]:
    if not values:
        return {"min": 0.0, "avg": 0.0, "max": 0.0, "p95": 0.0, "p99": 0.0}
    ordered = sorted(values)
    return {
        "min": ordered[0],
        "avg": sum(ordered) / len(ordered),
        "max": ordered[-1],
        "p95": percentile(ordered, 95),
        "p99": percentile(ordered, 99),
    }


def percentile(ordered_values: list[float], percentile_value: int) -> float:
    if not ordered_values:
        return 0.0
    index = round((percentile_value / 100) * (len(ordered_values) - 1))
    return ordered_values[index]
