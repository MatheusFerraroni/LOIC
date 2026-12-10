# HTTP response and latency viewer

This Python desktop application uses Tkinter to inspect HTTP responses and summarize an authorized test. The default address is a local health endpoint. Use it only on systems you own or have explicit permission to test. Even a short run can interrupt a shared service.

## Reading a report

Start with the response preview to check the status and content. The aggregate view groups HTTP status codes by family and counts request errors separately. Median, p95 and p99 latency help distinguish a slow tail from a change in typical response time.

The response mode matters when comparing reports. Reading a complete body measures different work from reading headers or closing the connection after writing. Record the mode alongside each CSV or JSON export. Remove sensitive headers and response data before sharing results.

**Stop** prevents new work while active requests finish. **Abort** also cancels active work.

## Local development

The [package](pyproject.toml) targets Python 3.12 with Tk support. With `uv` installed, check Tk, run the tests and open the interface from the project root.

```sh
uv sync
uv run python -c "import tkinter; print(tkinter.TkVersion)"
uv run python -m unittest discover -s tests
uv run loic-gui
```

If the import fails, select a Python 3.12 build that includes Tk. The [tests](tests) cover request construction and the engine.
