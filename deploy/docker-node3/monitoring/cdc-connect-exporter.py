#!/usr/bin/env python3
"""Kafka Connect REST 状态 → Prometheus 文本。

只依赖标准库；每次被抓取时实时请求 Connect REST `/connectors?expand=status`，
把 connector / task 的状态变成可告警的 gauge。之所以不用 JMX：
镜像里没有 jmx_prometheus_javaagent，而 REST status 正是 RUNBOOK 人工检查的同一来源，
「connector 级 RUNNING 掩盖 task 级 FAILED」这一事故形态只有按 task 暴露才能拦住。

指标：
  cdc_connect_up                                   1=REST 可达且解析成功
  cdc_connect_connector_running{connector}         1=connector 状态为 RUNNING
  cdc_connect_connector_state{connector,state}     当前状态一条 =1
  cdc_connect_tasks_total{connector}               task 数（STOPPED 时为 0）
  cdc_connect_tasks_running{connector}             RUNNING 的 task 数
  cdc_connect_tasks_failed{connector}              FAILED 的 task 数
  cdc_connect_task_running{connector,task}         1=该 task RUNNING
  cdc_connect_task_state{connector,task,state}     当前状态一条 =1
  cdc_connect_scrape_duration_seconds
"""

from __future__ import annotations

import json
import os
import sys
import time
import urllib.error
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

CONNECT_URL = os.environ.get("CDC_CONNECT_URL", "http://127.0.0.1:8083")
LISTEN_HOST = os.environ.get("CDC_EXPORTER_HOST", "127.0.0.1")
LISTEN_PORT = int(os.environ.get("CDC_EXPORTER_PORT", "9405"))
TIMEOUT = float(os.environ.get("CDC_CONNECT_TIMEOUT", "3"))

STATES = ("RUNNING", "PAUSED", "STOPPED", "FAILED", "UNASSIGNED", "RESTARTING")


def _label(value: str) -> str:
    return value.replace("\\", "\\\\").replace('"', '\\"').replace("\n", "\\n")


def fetch_status() -> dict:
    request = urllib.request.Request(
        f"{CONNECT_URL}/connectors?expand=status", headers={"Accept": "application/json"}
    )
    with urllib.request.urlopen(request, timeout=TIMEOUT) as response:  # noqa: S310 - fixed loopback URL
        return json.loads(response.read().decode("utf-8"))


def render() -> str:
    started = time.monotonic()
    lines: list[str] = []
    try:
        payload = fetch_status()
        up = 1
    except (urllib.error.URLError, OSError, ValueError) as exc:
        payload = {}
        up = 0
        print(f"scrape failed: {exc}", file=sys.stderr, flush=True)

    lines.append("# HELP cdc_connect_up 1 when the Kafka Connect REST API answered and parsed.")
    lines.append("# TYPE cdc_connect_up gauge")
    lines.append(f"cdc_connect_up {up}")

    lines += [
        "# TYPE cdc_connect_connector_running gauge",
        "# TYPE cdc_connect_connector_state gauge",
        "# TYPE cdc_connect_tasks_total gauge",
        "# TYPE cdc_connect_tasks_running gauge",
        "# TYPE cdc_connect_tasks_failed gauge",
        "# TYPE cdc_connect_task_running gauge",
        "# TYPE cdc_connect_task_state gauge",
    ]
    for name in sorted(payload):
        status = payload[name].get("status", {})
        connector = _label(name)
        connector_state = str(status.get("connector", {}).get("state", "UNKNOWN")).upper()
        tasks = status.get("tasks", []) or []
        running = sum(1 for task in tasks if str(task.get("state", "")).upper() == "RUNNING")
        failed = sum(1 for task in tasks if str(task.get("state", "")).upper() == "FAILED")

        lines.append(f'cdc_connect_connector_running{{connector="{connector}"}} {int(connector_state == "RUNNING")}')
        for state in STATES:
            lines.append(
                f'cdc_connect_connector_state{{connector="{connector}",state="{state}"}} {int(connector_state == state)}'
            )
        lines.append(f'cdc_connect_tasks_total{{connector="{connector}"}} {len(tasks)}')
        lines.append(f'cdc_connect_tasks_running{{connector="{connector}"}} {running}')
        lines.append(f'cdc_connect_tasks_failed{{connector="{connector}"}} {failed}')
        for task in tasks:
            task_id = str(task.get("id", "?"))
            task_state = str(task.get("state", "UNKNOWN")).upper()
            lines.append(
                f'cdc_connect_task_running{{connector="{connector}",task="{task_id}"}} {int(task_state == "RUNNING")}'
            )
            for state in STATES:
                lines.append(
                    f'cdc_connect_task_state{{connector="{connector}",task="{task_id}",state="{state}"}} '
                    f"{int(task_state == state)}"
                )

    lines.append("# TYPE cdc_connect_scrape_duration_seconds gauge")
    lines.append(f"cdc_connect_scrape_duration_seconds {time.monotonic() - started:.4f}")
    return "\n".join(lines) + "\n"


class Handler(BaseHTTPRequestHandler):
    server_version = "cdc-connect-exporter/1"

    def do_GET(self) -> None:  # noqa: N802 - http.server API
        if self.path.split("?", 1)[0] != "/metrics":
            self.send_response(404)
            self.end_headers()
            return
        body = render().encode("utf-8")
        self.send_response(200)
        self.send_header("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, *_args: object) -> None:  # 静默访问日志，journal 只留错误
        return


def main() -> None:
    server = ThreadingHTTPServer((LISTEN_HOST, LISTEN_PORT), Handler)
    print(f"cdc-connect-exporter listening on {LISTEN_HOST}:{LISTEN_PORT} -> {CONNECT_URL}", flush=True)
    server.serve_forever()


if __name__ == "__main__":
    main()
