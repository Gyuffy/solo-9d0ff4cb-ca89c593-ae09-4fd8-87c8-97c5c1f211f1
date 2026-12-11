"""服务入口：``python -m app.server``

环境变量：
    HOST                监听地址，默认 0.0.0.0
    PORTS / PORT        监听端口，逗号分隔可同时监听多个，默认 8080
    PLOTTER_STROKE_DELAY_MS  每笔模拟运笔耗时毫秒，默认 20（测试可调 0）
"""

from __future__ import annotations

import os
import signal
import sys
import threading
import time

from .api import build_server
from .engine import Engine


def _ports() -> list[int]:
    raw = os.environ.get("PORTS") or os.environ.get("PORT") or "8080"
    ports = []
    for part in str(raw).split(","):
        part = part.strip()
        if part:
            try:
                ports.append(int(part))
            except ValueError:
                print(f"[server] 忽略非法端口 {part!r}", flush=True)
    return ports or [8080]


def main() -> int:
    host = os.environ.get("HOST", "0.0.0.0")
    engine = Engine()
    servers = []
    threads = []
    for port in _ports():
        try:
            httpd = build_server(host, port, engine)
        except OSError as exc:
            print(f"[server] 端口 {port} 监听失败：{exc}", flush=True)
            continue
        t = threading.Thread(target=httpd.serve_forever,
                             name=f"http-{port}", daemon=True)
        t.start()
        servers.append(httpd)
        threads.append(t)
        print(f"[server] 绘图排障 API 已启动：http://{host}:{port}  "
              f"（接口目录 GET /，健康检查 GET /health）", flush=True)

    if not servers:
        print("[server] 没有任何端口成功监听，退出", file=sys.stderr, flush=True)
        engine.stop()
        return 1

    stop_event = threading.Event()

    def _handle_signal(signum, _frame) -> None:  # noqa: ANN001
        print(f"[server] 收到信号 {signum}，开始优雅停止…", flush=True)
        stop_event.set()

    signal.signal(signal.SIGTERM, _handle_signal)
    signal.signal(signal.SIGINT, _handle_signal)

    try:
        while not stop_event.wait(timeout=0.5):
            pass
    finally:
        for httpd in servers:
            httpd.shutdown()
            httpd.server_close()
        engine.stop()
        print("[server] 已停止", flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
