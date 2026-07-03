from __future__ import annotations

import queue
import threading
import tkinter as tk
from pathlib import Path
from tkinter import filedialog, messagebox, scrolledtext, ttk

from .engine import BurstConfig, BurstMetrics, BurstRunner, perform_single_request
from .request_builder import parse_header_lines


MODE_LABELS = {
    "Read response": "read_response",
    "Headers only": "headers_only",
    "Write and close": "write_and_close",
}


class BurstTesterApp(tk.Tk):
    def __init__(self) -> None:
        super().__init__()
        self.title("Authorized HTTP Burst Tester")
        self.minsize(860, 680)

        self._updates: queue.Queue[BurstMetrics] = queue.Queue()
        self._single_updates: queue.Queue[tuple[bool, str]] = queue.Queue()
        self._runner = BurstRunner(self._updates.put)

        self.scheme_var = tk.StringVar(value="http")
        self.host_var = tk.StringVar(value="127.0.0.1")
        self.port_var = tk.StringVar(value="8000")
        self.path_var = tk.StringVar(value="/health")
        self.method_var = tk.StringVar(value="GET")
        self.response_mode_var = tk.StringVar(value="Read response")
        self.total_var = tk.StringVar(value="10")
        self.interval_var = tk.StringVar(value="100")
        self.start_interval_var = tk.StringVar(value="100")
        self.concurrency_var = tk.StringVar(value="10")
        self.ramp_up_var = tk.StringVar(value="0")
        self.connect_timeout_var = tk.StringVar(value="5")
        self.read_timeout_var = tk.StringVar(value="5")

        self.status_var = tk.StringVar(value="Ready")
        self.metric_vars = {
            "scheduled": tk.StringVar(value="0"),
            "sent": tk.StringVar(value="0"),
            "responses": tk.StringVar(value="0"),
            "failed": tk.StringVar(value="0"),
            "in_flight": tk.StringVar(value="0"),
            "2xx": tk.StringVar(value="0"),
            "3xx": tk.StringVar(value="0"),
            "4xx": tk.StringVar(value="0"),
            "5xx": tk.StringVar(value="0"),
            "other": tk.StringVar(value="0"),
            "timeouts": tk.StringVar(value="0"),
            "connection_errors": tk.StringVar(value="0"),
            "read_errors": tk.StringVar(value="0"),
            "write_errors": tk.StringVar(value="0"),
            "lat_min": tk.StringVar(value="0.0 ms"),
            "lat_avg": tk.StringVar(value="0.0 ms"),
            "lat_max": tk.StringVar(value="0.0 ms"),
            "lat_p95": tk.StringVar(value="0.0 ms"),
            "lat_p99": tk.StringVar(value="0.0 ms"),
            "elapsed": tk.StringVar(value="0.0s"),
        }
        self.last_error_var = tk.StringVar(value="")

        self._build_ui()
        self.after(100, self._poll_updates)

    def _build_ui(self) -> None:
        root = ttk.Frame(self, padding=12)
        root.pack(fill=tk.BOTH, expand=True)
        root.rowconfigure(0, weight=1)
        root.columnconfigure(0, weight=1)

        notebook = ttk.Notebook(root)
        notebook.grid(row=0, column=0, sticky=tk.NSEW)

        main = ttk.Frame(notebook, padding=12)
        payload = ttk.Frame(notebook, padding=12)
        notebook.add(main, text="Main")
        notebook.add(payload, text="Payload")

        self._build_main_tab(main)
        self._build_payload_tab(payload)

        status = ttk.Frame(root)
        status.grid(row=1, column=0, sticky=tk.EW, pady=(10, 0))
        status.columnconfigure(0, weight=1)
        ttk.Label(status, textvariable=self.status_var).grid(row=0, column=0, sticky=tk.W)
        ttk.Label(status, textvariable=self.last_error_var, foreground="#b00020").grid(row=1, column=0, sticky=tk.W)

    def _build_main_tab(self, parent: ttk.Frame) -> None:
        parent.columnconfigure(0, weight=1)
        parent.columnconfigure(1, weight=1)
        parent.rowconfigure(1, weight=1)

        target = ttk.LabelFrame(parent, text="Target", padding=10)
        target.grid(row=0, column=0, sticky=tk.NSEW, padx=(0, 8), pady=(0, 10))
        load = ttk.LabelFrame(parent, text="Load", padding=10)
        load.grid(row=0, column=1, sticky=tk.NSEW, padx=(8, 0), pady=(0, 10))
        results = ttk.Frame(parent)
        results.grid(row=1, column=0, columnspan=2, sticky=tk.NSEW)

        self._build_target_tab(target)
        self._build_load_tab(load)
        self._build_results_tab(results)

    def _build_target_tab(self, parent: ttk.Frame) -> None:
        parent.columnconfigure(1, weight=1)
        parent.columnconfigure(3, weight=1)

        ttk.Label(parent, text="Scheme").grid(row=0, column=0, sticky=tk.W, pady=4)
        ttk.Combobox(parent, textvariable=self.scheme_var, values=("http", "https"), state="readonly", width=12).grid(
            row=0, column=1, sticky=tk.W, pady=4
        )
        ttk.Label(parent, text="Method").grid(row=0, column=2, sticky=tk.W, padx=(16, 0), pady=4)
        ttk.Combobox(parent, textvariable=self.method_var, values=("GET", "POST"), state="readonly", width=12).grid(
            row=0, column=3, sticky=tk.W, pady=4
        )

        ttk.Label(parent, text="Host / Domain").grid(row=1, column=0, sticky=tk.W, pady=4)
        ttk.Entry(parent, textvariable=self.host_var).grid(row=1, column=1, columnspan=3, sticky=tk.EW, pady=4)
        ttk.Label(parent, text="Port").grid(row=2, column=0, sticky=tk.W, pady=4)
        ttk.Entry(parent, textvariable=self.port_var, width=12).grid(row=2, column=1, sticky=tk.W, pady=4)
        ttk.Label(parent, text="Path").grid(row=2, column=2, sticky=tk.W, padx=(16, 0), pady=4)
        ttk.Entry(parent, textvariable=self.path_var).grid(row=2, column=3, sticky=tk.EW, pady=4)
        ttk.Label(parent, text="Request mode").grid(row=3, column=0, sticky=tk.W, pady=4)
        ttk.Combobox(
            parent,
            textvariable=self.response_mode_var,
            values=tuple(MODE_LABELS),
            state="readonly",
        ).grid(row=3, column=1, columnspan=3, sticky=tk.EW, pady=4)

        controls = ttk.Frame(parent)
        controls.grid(row=4, column=0, columnspan=4, sticky=tk.W, pady=(12, 0))
        self.single_button = ttk.Button(controls, text="Single Request", command=self._single_request)
        self.single_button.pack(side=tk.LEFT)
        self.check_button = ttk.Button(controls, text="Check Target", command=self._single_request)
        self.check_button.pack(side=tk.LEFT, padx=(8, 0))

    def _build_load_tab(self, parent: ttk.Frame) -> None:
        parent.columnconfigure(1, weight=1)
        parent.columnconfigure(3, weight=1)

        fields = [
            ("Total requests", self.total_var),
            ("Interval (ms)", self.interval_var),
            ("Max concurrent", self.concurrency_var),
            ("Start interval (ms)", self.start_interval_var),
            ("Ramp-up (s)", self.ramp_up_var),
            ("Connect timeout (s)", self.connect_timeout_var),
            ("Read timeout (s)", self.read_timeout_var),
        ]
        for index, (label, variable) in enumerate(fields):
            row = index // 2
            column = (index % 2) * 2
            ttk.Label(parent, text=label).grid(row=row, column=column, sticky=tk.W, pady=4, padx=(0, 8))
            ttk.Entry(parent, textvariable=variable, width=14).grid(row=row, column=column + 1, sticky=tk.W, pady=4)

        controls = ttk.Frame(parent)
        controls.grid(row=4, column=0, columnspan=4, sticky=tk.W, pady=(16, 0))
        self.start_button = ttk.Button(controls, text="Start", command=self._start)
        self.start_button.pack(side=tk.LEFT)
        self.stop_button = ttk.Button(controls, text="Stop", command=self._stop, state=tk.DISABLED)
        self.stop_button.pack(side=tk.LEFT, padx=(8, 0))
        self.abort_button = ttk.Button(controls, text="Abort", command=self._abort, state=tk.DISABLED)
        self.abort_button.pack(side=tk.LEFT, padx=(8, 0))

    def _build_payload_tab(self, parent: ttk.Frame) -> None:
        parent.rowconfigure(1, weight=1)
        parent.rowconfigure(3, weight=1)
        parent.columnconfigure(0, weight=1)

        ttk.Label(parent, text="Headers").grid(row=0, column=0, sticky=tk.W)
        self.headers_text = scrolledtext.ScrolledText(parent, height=8, wrap=tk.NONE)
        self.headers_text.grid(row=1, column=0, sticky=tk.NSEW, pady=(4, 12))

        ttk.Label(parent, text="Body").grid(row=2, column=0, sticky=tk.W)
        self.body_text = scrolledtext.ScrolledText(parent, height=12, wrap=tk.WORD)
        self.body_text.grid(row=3, column=0, sticky=tk.NSEW, pady=(4, 0))

    def _build_results_tab(self, parent: ttk.Frame) -> None:
        parent.rowconfigure(2, weight=1)
        parent.columnconfigure(0, weight=1)

        metrics = ttk.LabelFrame(parent, text="Metrics", padding=10)
        metrics.grid(row=0, column=0, sticky=tk.EW)
        for column in range(6):
            metrics.columnconfigure(column, weight=1)

        labels = [
            ("Scheduled", "scheduled"),
            ("Sent", "sent"),
            ("Responses", "responses"),
            ("Failed", "failed"),
            ("In flight", "in_flight"),
            ("Elapsed", "elapsed"),
            ("2xx", "2xx"),
            ("3xx", "3xx"),
            ("4xx", "4xx"),
            ("5xx", "5xx"),
            ("Other", "other"),
            ("Timeouts", "timeouts"),
            ("Connection errors", "connection_errors"),
            ("Read errors", "read_errors"),
            ("Write errors", "write_errors"),
            ("Min", "lat_min"),
            ("Avg", "lat_avg"),
            ("Max", "lat_max"),
            ("P95", "lat_p95"),
            ("P99", "lat_p99"),
        ]
        for index, (label, key) in enumerate(labels):
            row = index // 4
            column = (index % 4) * 2
            ttk.Label(metrics, text=label).grid(row=row, column=column, sticky=tk.W, pady=3, padx=(0, 6))
            ttk.Label(metrics, textvariable=self.metric_vars[key]).grid(row=row, column=column + 1, sticky=tk.W, pady=3)

        controls = ttk.Frame(parent)
        controls.grid(row=1, column=0, sticky=tk.W, pady=(12, 8))
        ttk.Button(controls, text="Export JSON", command=lambda: self._export_report("json")).pack(side=tk.LEFT)
        ttk.Button(controls, text="Export CSV", command=lambda: self._export_report("csv")).pack(side=tk.LEFT, padx=(8, 0))

        response = ttk.LabelFrame(parent, text="Single response", padding=8)
        response.grid(row=2, column=0, sticky=tk.NSEW)
        response.rowconfigure(0, weight=1)
        response.columnconfigure(0, weight=1)
        self.response_text = scrolledtext.ScrolledText(response, height=10, wrap=tk.WORD)
        self.response_text.grid(row=0, column=0, sticky=tk.NSEW)

    def _start(self) -> None:
        try:
            config = self._build_config()
            self._runner.start(config)
        except Exception as exc:
            messagebox.showerror("Invalid configuration", str(exc))
            return

        self.status_var.set("Running")
        self.last_error_var.set("")
        self.start_button.configure(state=tk.DISABLED)
        self.stop_button.configure(state=tk.NORMAL)
        self.abort_button.configure(state=tk.NORMAL)
        self.single_button.configure(state=tk.DISABLED)
        self.check_button.configure(state=tk.DISABLED)

    def _stop(self) -> None:
        self._runner.stop()
        self.status_var.set("Stopping after active requests finish")
        self.stop_button.configure(state=tk.DISABLED)

    def _abort(self) -> None:
        self._runner.abort()
        self.status_var.set("Aborting active requests")
        self.stop_button.configure(state=tk.DISABLED)
        self.abort_button.configure(state=tk.DISABLED)

    def _single_request(self) -> None:
        try:
            config = self._build_config(total_requests=1, interval_ms=0)
        except Exception as exc:
            messagebox.showerror("Invalid configuration", str(exc))
            return

        self.response_text.delete("1.0", tk.END)
        self.response_text.insert(tk.END, "Sending request...\n")
        self.status_var.set("Checking target")
        self.single_button.configure(state=tk.DISABLED)
        self.check_button.configure(state=tk.DISABLED)

        thread = threading.Thread(
            target=self._single_request_worker,
            args=(config,),
            name="single-request",
            daemon=True,
        )
        thread.start()

    def _single_request_worker(self, config: BurstConfig) -> None:
        try:
            response = perform_single_request(config)
            suffix = "\n\n[truncated]" if response.truncated else ""
            status = f"{response.status_line}"
            if response.status_code is not None:
                status = f"{status} ({response.status_code})"
            text = f"{status}\n{response.bytes_read} bytes read\n\n{response.raw_text}{suffix}"
            self._single_updates.put((True, text))
        except Exception as exc:
            self._single_updates.put((False, str(exc)))

    def _poll_updates(self) -> None:
        latest: BurstMetrics | None = None
        while True:
            try:
                latest = self._updates.get_nowait()
            except queue.Empty:
                break

        if latest is not None:
            self._render_metrics(latest)

        self._poll_single_updates()
        self.after(100, self._poll_updates)

    def _poll_single_updates(self) -> None:
        latest: tuple[bool, str] | None = None
        while True:
            try:
                latest = self._single_updates.get_nowait()
            except queue.Empty:
                break

        if latest is None:
            return

        ok, text = latest
        self.response_text.delete("1.0", tk.END)
        self.response_text.insert(tk.END, text)
        self.status_var.set("Target check finished" if ok else "Target check failed")
        if not self._runner.running:
            self.single_button.configure(state=tk.NORMAL)
            self.check_button.configure(state=tk.NORMAL)

    def _render_metrics(self, metrics: BurstMetrics) -> None:
        values = {
            "scheduled": str(metrics.scheduled),
            "sent": str(metrics.sent),
            "responses": str(metrics.responses),
            "failed": str(metrics.failed),
            "in_flight": str(metrics.in_flight),
            "2xx": str(metrics.status_2xx),
            "3xx": str(metrics.status_3xx),
            "4xx": str(metrics.status_4xx),
            "5xx": str(metrics.status_5xx),
            "other": str(metrics.other_status),
            "timeouts": str(metrics.timeouts),
            "connection_errors": str(metrics.connection_errors),
            "read_errors": str(metrics.read_errors),
            "write_errors": str(metrics.write_errors),
            "lat_min": f"{metrics.latency_min_ms:.1f} ms",
            "lat_avg": f"{metrics.latency_avg_ms:.1f} ms",
            "lat_max": f"{metrics.latency_max_ms:.1f} ms",
            "lat_p95": f"{metrics.latency_p95_ms:.1f} ms",
            "lat_p99": f"{metrics.latency_p99_ms:.1f} ms",
            "elapsed": f"{metrics.elapsed_seconds:.1f}s",
        }
        for key, value in values.items():
            self.metric_vars[key].set(value)
        if metrics.last_error:
            self.last_error_var.set(metrics.last_error)
        if metrics.finished:
            if metrics.aborted:
                self.status_var.set("Aborted")
            elif metrics.stopped:
                self.status_var.set("Stopped")
            else:
                self.status_var.set("Finished")
            self.start_button.configure(state=tk.NORMAL)
            self.stop_button.configure(state=tk.DISABLED)
            self.abort_button.configure(state=tk.DISABLED)
            self.single_button.configure(state=tk.NORMAL)
            self.check_button.configure(state=tk.NORMAL)

    def _build_config(self, total_requests: int | None = None, interval_ms: float | None = None) -> BurstConfig:
        return BurstConfig(
            scheme=self.scheme_var.get(),
            host=self.host_var.get().strip(),
            port=int(self.port_var.get()),
            path=self.path_var.get().strip(),
            method=self.method_var.get(),
            total_requests=total_requests if total_requests is not None else int(self.total_var.get()),
            interval_ms=interval_ms if interval_ms is not None else float(self.interval_var.get()),
            response_mode=MODE_LABELS[self.response_mode_var.get()],
            max_concurrent_requests=int(self.concurrency_var.get()),
            connect_timeout_seconds=float(self.connect_timeout_var.get()),
            read_timeout_seconds=float(self.read_timeout_var.get()),
            ramp_up_seconds=float(self.ramp_up_var.get()),
            start_interval_ms=float(self.start_interval_var.get()),
            custom_headers=parse_header_lines(self.headers_text.get("1.0", tk.END)),
            body=self.body_text.get("1.0", tk.END).rstrip("\n").encode("utf-8"),
        )

    def _export_report(self, report_format: str) -> None:
        if self._runner.last_report() is None:
            messagebox.showerror("No report", "Run a test before exporting a report.")
            return
        extension = ".json" if report_format == "json" else ".csv"
        path = filedialog.asksaveasfilename(
            defaultextension=extension,
            filetypes=[("JSON", "*.json")] if report_format == "json" else [("CSV", "*.csv")],
        )
        if not path:
            return
        content = self._runner.export_report_json() if report_format == "json" else self._runner.export_report_csv()
        Path(path).write_text(content, encoding="utf-8")
        self.status_var.set(f"Report exported to {path}")


def main() -> None:
    app = BurstTesterApp()
    app.mainloop()


if __name__ == "__main__":
    main()
