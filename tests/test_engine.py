import asyncio
import json
import threading
import time
import unittest

from loic_app.engine import BurstConfig, BurstRunner, interval_for_request, latency_summary, perform_single_request


class TestHttpServer:
    def __init__(
        self,
        responses: list[bytes] | None = None,
        response_delay_seconds: float = 0.0,
    ) -> None:
        self.count = 0
        self.active = 0
        self.max_active = 0
        self.requests: list[bytes] = []
        self.responses = responses or []
        self.response_delay_seconds = response_delay_seconds
        self._loop_ready = threading.Event()
        self._stop_ready = threading.Event()
        self._lock = threading.Lock()
        self._loop: asyncio.AbstractEventLoop | None = None
        self._stop_event: asyncio.Event | None = None
        self._server: asyncio.AbstractServer | None = None
        self._thread = threading.Thread(target=self._run, daemon=True)
        self.port = 0

    def start(self) -> None:
        self._thread.start()
        self._loop_ready.wait(timeout=5)

    def stop(self) -> None:
        if self._loop is not None and self._stop_event is not None:
            self._loop.call_soon_threadsafe(self._stop_event.set)
        self._stop_ready.wait(timeout=5)
        self._thread.join(timeout=5)

    def _run(self) -> None:
        asyncio.run(self._main())

    async def _main(self) -> None:
        self._loop = asyncio.get_running_loop()
        self._stop_event = asyncio.Event()
        self._server = await asyncio.start_server(self._handle, "127.0.0.1", 0)
        sockets = self._server.sockets or []
        self.port = sockets[0].getsockname()[1]
        self._loop_ready.set()
        await self._stop_event.wait()
        self._server.close()
        await self._server.wait_closed()
        self._stop_ready.set()

    async def _handle(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        request = await reader.readuntil(b"\r\n\r\n")
        with self._lock:
            self.count += 1
            self.active += 1
            self.max_active = max(self.max_active, self.active)
            self.requests.append(request)
            response_index = self.count - 1

        try:
            if self.response_delay_seconds:
                await asyncio.sleep(self.response_delay_seconds)
            if self.responses:
                response = self.responses[response_index % len(self.responses)]
                writer.write(response)
                await writer.drain()
        finally:
            with self._lock:
                self.active -= 1
            writer.close()
            await writer.wait_closed()


def response(status: int, body: bytes = b"OK") -> bytes:
    return (
        f"HTTP/1.1 {status} Test\r\n"
        "Content-Type: text/plain\r\n"
        f"Content-Length: {len(body)}\r\n"
        "\r\n"
    ).encode("ascii") + body


def wait_for_runner(runner: BurstRunner, timeout: float = 5.0) -> None:
    deadline = time.monotonic() + timeout
    while runner.running and time.monotonic() < deadline:
        time.sleep(0.02)
    if runner.running:
        raise AssertionError("runner did not finish before deadline")


class EngineTests(unittest.TestCase):
    def test_write_and_close_does_not_count_responses(self) -> None:
        server = TestHttpServer()
        server.start()
        try:
            runner = BurstRunner()
            runner.start(
                BurstConfig(
                    scheme="http",
                    host="127.0.0.1",
                    port=server.port,
                    path="/",
                    method="GET",
                    total_requests=5,
                    interval_ms=1,
                    response_mode="write_and_close",
                )
            )
            wait_for_runner(runner)

            snapshot = runner.snapshot()
            self.assertTrue(snapshot.finished)
            self.assertEqual(snapshot.scheduled, 5)
            self.assertEqual(snapshot.sent, 5)
            self.assertEqual(snapshot.responses, 0)
            self.assertEqual(snapshot.failed, 0)
            self.assertEqual(server.count, 5)
        finally:
            server.stop()

    def test_read_response_counts_status_families(self) -> None:
        server = TestHttpServer([response(200), response(302), response(404), response(500), response(101)])
        server.start()
        try:
            runner = BurstRunner()
            runner.start(
                BurstConfig(
                    scheme="http",
                    host="127.0.0.1",
                    port=server.port,
                    path="/health",
                    method="GET",
                    total_requests=5,
                    interval_ms=1,
                    response_mode="read_response",
                )
            )
            wait_for_runner(runner)

            snapshot = runner.snapshot()
            self.assertEqual(snapshot.responses, 5)
            self.assertEqual(snapshot.status_2xx, 1)
            self.assertEqual(snapshot.status_3xx, 1)
            self.assertEqual(snapshot.status_4xx, 1)
            self.assertEqual(snapshot.status_5xx, 1)
            self.assertEqual(snapshot.other_status, 1)
            self.assertGreater(snapshot.latency_avg_ms, 0)
        finally:
            server.stop()

    def test_headers_only_counts_response_headers(self) -> None:
        server = TestHttpServer([response(200, b"hello world")])
        server.start()
        try:
            runner = BurstRunner()
            runner.start(
                BurstConfig(
                    scheme="http",
                    host="127.0.0.1",
                    port=server.port,
                    path="/health",
                    method="GET",
                    total_requests=2,
                    interval_ms=1,
                    response_mode="headers_only",
                )
            )
            wait_for_runner(runner)

            snapshot = runner.snapshot()
            self.assertEqual(snapshot.sent, 2)
            self.assertEqual(snapshot.responses, 2)
            self.assertEqual(snapshot.failed, 0)
            self.assertEqual(server.count, 2)
        finally:
            server.stop()

    def test_max_concurrency_is_respected(self) -> None:
        server = TestHttpServer([response(200)], response_delay_seconds=0.1)
        server.start()
        try:
            runner = BurstRunner()
            runner.start(
                BurstConfig(
                    scheme="http",
                    host="127.0.0.1",
                    port=server.port,
                    path="/health",
                    method="GET",
                    total_requests=8,
                    interval_ms=0,
                    response_mode="read_response",
                    max_concurrent_requests=2,
                )
            )
            wait_for_runner(runner)

            self.assertLessEqual(server.max_active, 2)
            self.assertEqual(runner.snapshot().responses, 8)
        finally:
            server.stop()

    def test_stop_prevents_full_schedule_without_aborting_active_requests(self) -> None:
        server = TestHttpServer([response(200)], response_delay_seconds=0.02)
        server.start()
        try:
            runner = BurstRunner()
            runner.start(
                BurstConfig(
                    scheme="http",
                    host="127.0.0.1",
                    port=server.port,
                    path="/",
                    method="GET",
                    total_requests=1000,
                    interval_ms=10,
                    response_mode="read_response",
                )
            )
            time.sleep(0.05)
            runner.stop()
            wait_for_runner(runner)

            snapshot = runner.snapshot()
            self.assertTrue(snapshot.finished)
            self.assertTrue(snapshot.stopped)
            self.assertFalse(snapshot.aborted)
            self.assertLess(snapshot.scheduled, 1000)
            self.assertEqual(snapshot.sent, snapshot.responses)
        finally:
            server.stop()

    def test_abort_cancels_active_requests(self) -> None:
        server = TestHttpServer([response(200)], response_delay_seconds=1.0)
        server.start()
        try:
            runner = BurstRunner()
            runner.start(
                BurstConfig(
                    scheme="http",
                    host="127.0.0.1",
                    port=server.port,
                    path="/",
                    method="GET",
                    total_requests=20,
                    interval_ms=0,
                    response_mode="read_response",
                    max_concurrent_requests=5,
                    read_timeout_seconds=3,
                )
            )
            time.sleep(0.05)
            runner.abort()
            wait_for_runner(runner)

            snapshot = runner.snapshot()
            self.assertTrue(snapshot.finished)
            self.assertTrue(snapshot.aborted)
            self.assertLess(snapshot.responses, snapshot.scheduled)
        finally:
            server.stop()

    def test_read_timeout_is_classified(self) -> None:
        server = TestHttpServer([response(200)], response_delay_seconds=0.2)
        server.start()
        try:
            runner = BurstRunner()
            runner.start(
                BurstConfig(
                    scheme="http",
                    host="127.0.0.1",
                    port=server.port,
                    path="/health",
                    method="GET",
                    total_requests=1,
                    interval_ms=0,
                    response_mode="read_response",
                    read_timeout_seconds=0.01,
                )
            )
            wait_for_runner(runner)

            snapshot = runner.snapshot()
            self.assertEqual(snapshot.failed, 1)
            self.assertEqual(snapshot.timeouts, 1)
            self.assertEqual(snapshot.read_errors, 1)
        finally:
            server.stop()

    def test_connection_error_is_classified(self) -> None:
        runner = BurstRunner()
        runner.start(
            BurstConfig(
                scheme="http",
                host="127.0.0.1",
                port=9,
                path="/health",
                method="GET",
                total_requests=1,
                interval_ms=0,
                response_mode="read_response",
                connect_timeout_seconds=0.1,
            )
        )
        wait_for_runner(runner)

        snapshot = runner.snapshot()
        self.assertEqual(snapshot.failed, 1)
        self.assertEqual(snapshot.connection_errors, 1)

    def test_single_request_reads_response(self) -> None:
        server = TestHttpServer([response(200, b"OK")])
        server.start()
        try:
            result = perform_single_request(
                BurstConfig(
                    scheme="http",
                    host="127.0.0.1",
                    port=server.port,
                    path="/health",
                    method="GET",
                    total_requests=1,
                    interval_ms=0,
                )
            )

            self.assertEqual(result.status_line, "HTTP/1.1 200 Test")
            self.assertEqual(result.status_code, 200)
            self.assertIn("OK", result.raw_text)
            self.assertEqual(server.count, 1)
        finally:
            server.stop()

    def test_custom_headers_and_post_body_are_sent(self) -> None:
        server = TestHttpServer([response(201)])
        server.start()
        try:
            runner = BurstRunner()
            runner.start(
                BurstConfig(
                    scheme="http",
                    host="127.0.0.1",
                    port=server.port,
                    path="/submit",
                    method="POST",
                    total_requests=1,
                    interval_ms=0,
                    response_mode="headers_only",
                    custom_headers={"Authorization": "Bearer token", "Content-Type": "application/json"},
                    body=b'{"ok": true}',
                )
            )
            wait_for_runner(runner)

            self.assertIn(b"POST /submit HTTP/1.1", server.requests[0])
            self.assertIn(b"Authorization: Bearer token", server.requests[0])
            self.assertIn(b"Content-Type: application/json", server.requests[0])
            self.assertEqual(runner.snapshot().status_2xx, 1)
        finally:
            server.stop()

    def test_report_exports_json_and_csv(self) -> None:
        server = TestHttpServer([response(200)])
        server.start()
        try:
            runner = BurstRunner()
            runner.start(
                BurstConfig(
                    scheme="http",
                    host="127.0.0.1",
                    port=server.port,
                    path="/health",
                    method="GET",
                    total_requests=1,
                    interval_ms=0,
                    response_mode="headers_only",
                )
            )
            wait_for_runner(runner)

            json_report = json.loads(runner.export_report_json())
            csv_report = runner.export_report_csv()
            self.assertEqual(json_report["metrics"]["responses"], 1)
            self.assertIn("metrics,responses,1", csv_report)
            self.assertIn("config,response_mode,headers_only", csv_report)
        finally:
            server.stop()

    def test_latency_summary_uses_known_samples(self) -> None:
        summary = latency_summary([10, 20, 30, 40, 50])
        self.assertEqual(summary["min"], 10)
        self.assertEqual(summary["avg"], 30)
        self.assertEqual(summary["max"], 50)
        self.assertEqual(summary["p95"], 50)
        self.assertEqual(summary["p99"], 50)

    def test_interval_ramps_by_elapsed_time(self) -> None:
        config = BurstConfig(
            scheme="http",
            host="127.0.0.1",
            port=8000,
            path="/health",
            method="GET",
            total_requests=10,
            interval_ms=100,
            start_interval_ms=1000,
            ramp_up_seconds=10,
        )

        self.assertEqual(interval_for_request(config, 0), 1000)
        self.assertEqual(interval_for_request(config, 5), 550)
        self.assertEqual(interval_for_request(config, 10), 100)


if __name__ == "__main__":
    unittest.main()
