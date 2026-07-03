import unittest

from loic_app.request_builder import HttpRequestSpec, build_http_request, parse_header_lines


class RequestBuilderTests(unittest.TestCase):
    def test_builds_get_request(self) -> None:
        request = build_http_request(
            HttpRequestSpec(
                scheme="http",
                host="example.test",
                port=8080,
                method="GET",
                path="health",
            )
        )

        self.assertIn(b"GET /health HTTP/1.1\r\n", request)
        self.assertIn(b"Host: example.test:8080\r\n", request)
        self.assertIn(b"Connection: close\r\n", request)
        self.assertTrue(request.endswith(b"\r\n\r\n"))

    def test_omits_default_port_from_host_header(self) -> None:
        request = build_http_request(
            HttpRequestSpec(
                scheme="https",
                host="example.test",
                port=443,
                method="POST",
                path="/submit",
                body=b"ok",
            )
        )

        self.assertIn(b"Host: example.test\r\n", request)
        self.assertTrue(request.endswith(b"\r\n\r\nok"))

    def test_rejects_invalid_method(self) -> None:
        with self.assertRaises(ValueError):
            build_http_request(
                HttpRequestSpec(
                    scheme="http",
                    host="example.test",
                    port=80,
                    method="DELETE",
                    path="/",
                )
            )

    def test_builds_custom_headers(self) -> None:
        request = build_http_request(
            HttpRequestSpec(
                scheme="http",
                host="example.test",
                port=80,
                method="POST",
                path="/submit",
                custom_headers={"Authorization": "Bearer token"},
                body=b"ok",
            )
        )

        self.assertIn(b"Authorization: Bearer token\r\n", request)
        self.assertIn(b"Content-Length: 2\r\n", request)

    def test_rejects_controlled_custom_header(self) -> None:
        with self.assertRaises(ValueError):
            build_http_request(
                HttpRequestSpec(
                    scheme="http",
                    host="example.test",
                    port=80,
                    method="GET",
                    path="/",
                    custom_headers={"Host": "evil.test"},
                )
            )

    def test_parses_header_lines(self) -> None:
        headers = parse_header_lines("Authorization: Bearer token\nX-Test: yes\n")

        self.assertEqual(headers["Authorization"], "Bearer token")
        self.assertEqual(headers["X-Test"], "yes")


if __name__ == "__main__":
    unittest.main()
