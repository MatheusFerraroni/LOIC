# Authorized HTTP Burst Tester

Tkinter GUI for sending authorized HTTP burst traffic to systems you own or have explicit permission to test.

The default target is `http://127.0.0.1:8000/health`. The recommended mode is `Read response`, which keeps each request valid while still scheduling requests concurrently.

## Features

- `Single Request` / `Check Target` for one request with full response preview.
- Request modes: `Read response`, `Headers only`, and `Write and close`.
- Configurable total requests, interval, max concurrency, ramp-up, connect timeout, and read timeout.
- Custom headers in `Name: value` format and optional POST body.
- Status family counters, error counters, and latency min/avg/max/p95/p99.
- `Stop` leaves active requests running; `Abort` cancels active requests.
- JSON and CSV report export after a run.

## Setup

This project targets Python 3.12 with Tk support.

```bash
UV_CACHE_DIR=.uv-cache uv python install 3.12 --install-dir .uv-python
UV_CACHE_DIR=.uv-cache uv venv --python .uv-python/cpython-3.12.13-macos-aarch64-none/bin/python3.12
UV_CACHE_DIR=.uv-cache uv sync
UV_CACHE_DIR=.uv-cache uv run python -c "import tkinter; print(tkinter.TkVersion)"
UV_CACHE_DIR=.uv-cache uv run loic-gui
```

If you already have a Python 3.12 build with Tk enabled, this shorter setup also works:

```bash
UV_CACHE_DIR=.uv-cache uv venv --python 3.12
UV_CACHE_DIR=.uv-cache uv sync
UV_CACHE_DIR=.uv-cache uv run python -c "import tkinter; print(tkinter.TkVersion)"
UV_CACHE_DIR=.uv-cache uv run loic-gui
```

On this machine, the discovered `pyenv` Python 3.12 builds exist but are missing `_tkinter`. The `uv python install` flow above installed a local Python 3.12.13 that reports Tk `9.0`.

## Tests

```bash
UV_CACHE_DIR=.uv-cache uv run python -m unittest discover -s tests
```
