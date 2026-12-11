"""HTTP API 层（仅用 Python 标准库）。

路由同时提供"规范路径"与若干直观别名，方便排障脚本 / 验证器调用。
所有数据均来自 Engine 的实际落笔记录与状态机。
"""

from __future__ import annotations

import json
import re
import traceback
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any, Callable, Dict, Optional
from urllib.parse import parse_qs, urlsplit

from . import __version__
from .engine import Engine, SeqOutOfRange, SeqOutOfRetention, normalize_mode


CATALOG: Dict[str, Any] = {
    "service": "plotter-troubleshoot-api",
    "title": "绘图仪串稿排障 API",
    "version": __version__,
    "description": (
        "两台本地模拟绘图仪 + 命名队列；按队列名提交图稿（每笔含起止坐标）；"
        "可在指定一笔落纸后暂停/续画；按实际落笔记录诊断串稿机号/纸号/图稿/首串位置；"
        "在线启用修复后串稿纸标废、涉事图稿新纸原序重画、旧排队笔画被换纸屏障拦截；"
        "切回原模式可用新稿重现串笔。"
    ),
    "default_port": 8080,
    "endpoints": [
        {"method": "GET", "path": "/health", "desc": "健康检查 / 运行模式 / 运行时长"},
        {"method": "GET", "path": "/api/state", "desc": "全量快照：机、队列、纸、作业、事件"},
        {"method": "GET", "path": "/api/machines", "desc": "两台模拟绘图仪（别名 /api/plotters；机号支持 M1 / plotter-1 / PLOTTER-01 等）"},
        {"method": "GET", "path": "/api/machines/{machine_id}", "desc": "单机详情（含纸与作业）"},
        {"method": "POST", "path": "/api/machines/{machine_id}/pause", "desc": "整机暂停调度（/api/plotters 同义）"},
        {"method": "POST", "path": "/api/machines/{machine_id}/resume", "desc": "整机续画"},
        {"method": "GET", "path": "/api/queues", "desc": "队列列表（含绑定机号）"},
        {"method": "POST", "path": "/api/queues", "body": {"name": "q-name", "machine_id": "M1"}, "desc": "新建队列并绑定绘图仪"},
        {"method": "POST", "path": "/api/queues/{queue_name}/submit",
         "body": {"strokes": [{"x1": 0, "y1": 0, "x2": 10, "y2": 0}], "pause_after": 1, "artwork_id": "可选", "name": "可选"},
         "desc": "按队列名提交图稿；pause_after 为零基笔画序号，画完该笔后暂停该作业"},
        {"method": "POST", "path": "/api/submit", "body": {"queue": "jia", "strokes": []}, "desc": "提交别名（queue 字段指定队列名）"},
        {"method": "GET", "path": "/api/jobs", "desc": "作业列表"},
        {"method": "GET", "path": "/api/jobs/{job_id}", "desc": "作业详情（含笔画、落笔记录、拦截事件）"},
        {"method": "POST", "path": "/api/jobs/{job_id}/pause-after", "body": {"stroke_index": 1}, "desc": "为作业武装'指定笔落纸后暂停'"},
        {"method": "POST", "path": "/api/jobs/{job_id}/pause", "desc": "作业在下一笔前暂停"},
        {"method": "POST", "path": "/api/jobs/{job_id}/resume", "desc": "作业续画"},
        {"method": "POST", "path": "/api/jobs/{job_id}/cancel", "desc": "取消作业（剩余笔画由屏障拦截）"},
        {"method": "GET", "path": "/api/papers", "desc": "纸号列表与状态（active/complete/closed/scrapped）"},
        {"method": "GET", "path": "/api/papers/{paper_id}", "query": "at_seq=可选：返回截至该笔记录的当刻纸态", "desc": "纸张详情与全部落笔记录"},
        {"method": "GET", "path": "/api/records", "query": "machine_id/paper_id/job_id/artwork_id/limit/at_seq", "desc": "实际落笔记录台账；带 at_seq 时只返回截至该笔（含）的当刻记录"},
        {"method": "GET", "path": "/api/blocked", "query": "job_id/paper_id", "desc": "换纸屏障拦截的旧排队笔画（撤单/作废为区间聚合事件）"},
        {"method": "GET", "path": "/api/artworks", "desc": "图稿清单"},
        {"method": "GET", "path": "/api/diagnosis", "query": "machine_id/at_seq", "desc": "串稿诊断：机号、纸号、涉及图稿、首处串笔位置；at_seq 返回当刻诊断，不受后续运笔/修复/压实影响（别名 /api/diagnose /api/diagnostics /api/incidents）"},
        {"method": "POST", "path": "/api/compact", "body": {"from_seq": 51}, "desc": "在线压实：回收已结清纸的历史记录/拦截/无用稿；不回退保留起点、不超末笔+1，非法 4xx 且不变"},
        {"method": "GET", "path": "/api/repair/status", "desc": "修复状态与已废纸张"},
        {"method": "POST", "path": "/api/repair/enable", "desc": "在线启用修复：热切换隔离模式 + 标废串稿纸 + 新纸原序重画（别名 /api/repair/on）"},
        {"method": "POST", "path": "/api/repair/disable", "desc": "切回原模式并换新共享纸（别名 /api/repair/off）"},
        {"method": "POST", "path": "/api/mode", "body": {"mode": "original|repaired"}, "desc": "切换模式；repaired 等价于启用修复"},
        {"method": "POST", "path": "/api/reset", "desc": "重置为初始拓扑（测试用）"},
    ],
    "seed_topology": {
        "machines": {"M1": "一号绘图仪（两个队列共用其共享纸 -> 串稿发生机）",
                     "M2": "二号绘图仪（对照机，修复期间照常出图）"},
        "queues": {"jia": "甲稿队列 -> M1", "yi": "乙稿队列 -> M1",
                   "bing": "丙稿队列 -> M2"},
    },
}


class ApiHandler(BaseHTTPRequestHandler):
    engine: Engine = None  # type: ignore[assignment]
    server_version = "PlotterTroubleshoot/1.0"

    # 静默默认访问日志，改用我们自己的精简日志
    def log_message(self, fmt: str, *args: Any) -> None:
        try:
            print(f"[api] {self.address_string()} - {fmt % args}", flush=True)
        except Exception:
            pass

    # ------------------------------------------------------------------ #
    # 响应工具
    # ------------------------------------------------------------------ #

    def _send_json(self, status: int, obj: Any) -> None:
        body = json.dumps(obj, ensure_ascii=False, default=str).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Access-Control-Allow-Origin", "*")
        self.send_header("Access-Control-Allow-Methods", "GET, POST, DELETE, OPTIONS")
        self.send_header("Access-Control-Allow-Headers", "Content-Type")
        self.end_headers()
        self.wfile.write(body)

    def _send_error(self, status: int, code: str, message: str) -> None:
        self._send_json(status, {"ok": False, "error": {"code": code,
                                                        "message": message}})

    def _read_json(self) -> Dict[str, Any]:
        length = int(self.headers.get("Content-Length") or 0)
        if length <= 0:
            return {}
        if length > 4 * 1024 * 1024:
            raise ValueError("请求体超过 4MB 限制")
        raw = self.rfile.read(length)
        if not raw:
            return {}
        try:
            data = json.loads(raw.decode("utf-8"))
        except json.JSONDecodeError as exc:
            raise ValueError(f"JSON 解析失败：{exc}") from exc
        if not isinstance(data, dict):
            raise ValueError("请求体必须是 JSON 对象")
        return data

    def _query(self) -> Dict[str, str]:
        qs = parse_qs(urlsplit(self.path).query)
        return {k: v[0] for k, v in qs.items() if v}

    def do_OPTIONS(self) -> None:  # noqa: N802
        self.send_response(204)
        self.send_header("Allow", "GET, POST, DELETE, OPTIONS")
        self.send_header("Access-Control-Allow-Origin", "*")
        self.send_header("Access-Control-Allow-Methods", "GET, POST, DELETE, OPTIONS")
        self.send_header("Access-Control-Allow-Headers", "Content-Type")
        self.end_headers()

    def do_DELETE(self) -> None:  # noqa: N802
        try:
            path = urlsplit(self.path).path.rstrip("/") or "/"
            if path in ("/api/reset", "/api/state",
                        "/api/system/reset", "/api/admin/reset"):
                snap = self.engine.reset()
                self._send_json(200, {"ok": True, "message": "已重置为初始拓扑",
                                      "state": snap})
                return
            self._send_error(404, "not_found", f"路径 {path} 不支持 DELETE")
        except Exception as exc:  # noqa: BLE001
            traceback.print_exc()
            self._send_error(500, "internal_error", repr(exc))

    # ------------------------------------------------------------------ #
    # GET 路由
    # ------------------------------------------------------------------ #

    def do_GET(self) -> None:  # noqa: N802
        try:
            path = urlsplit(self.path).path.rstrip("/") or "/"
            q = self._query()
            e: Engine = self.engine

            if path == "/" or path == "/api" or path == "/api/catalog":
                self._send_json(200, {**CATALOG, "live_mode": e.mode})
                return
            if path in ("/health", "/api/health", "/healthz", "/api/healthz"):
                self._send_json(200, e.health())
                return
            if path == "/api/state":
                self._send_json(200, e.state_summary())
                return
            if path == "/api/machines":
                self._send_json(200, {"ok": True, "machines": e.list_machines()})
                return
            if path == "/api/plotters":
                self._send_json(200, {"ok": True, "machines": e.list_machines(),
                                       "plotters": e.list_machines()})
                return
            m = re.fullmatch(r"/api/machines/([^/]+)", path)
            if m:
                self._send_json(200, {"ok": True, "machine": e.get_machine(m.group(1))})
                return
            m = re.fullmatch(r"/api/plotters/([^/]+)", path)
            if m:
                self._send_json(200, {"ok": True, "machine": e.get_machine(m.group(1)),
                                       "plotter": e.get_machine(m.group(1))})
                return
            if path == "/api/queues":
                self._send_json(200, {"ok": True, "queues": e.list_queues()})
                return
            if path == "/api/jobs":
                self._send_json(200, {"ok": True, "jobs": e.list_jobs()})
                return
            m = re.fullmatch(r"/api/jobs/([^/]+)", path)
            if m:
                self._send_json(200, {"ok": True, "job": e.get_job(m.group(1))})
                return
            if path == "/api/papers":
                self._send_json(200, {"ok": True, "papers": e.list_papers()})
                return
            m = re.fullmatch(r"/api/papers/([^/]+)", path)
            if m:
                if "at_seq" in q:
                    view = e.view_paper(m.group(1), q["at_seq"])
                    self._send_json(200, {"ok": True, "paper": view})
                else:
                    self._send_json(200, {"ok": True, "paper": e.get_paper(m.group(1))})
                return
            if path == "/api/records":
                limit = q.get("limit")
                if "at_seq" in q:
                    view = e.view_records(
                        q["at_seq"],
                        machine_id=q.get("machine_id"),
                        paper_id=q.get("paper_id"),
                        job_id=q.get("job_id"),
                        artwork_id=q.get("artwork_id"),
                        limit=int(limit) if limit else None,
                    )
                    self._send_json(200, {"ok": True, **view})
                else:
                    self._send_json(200, {
                        "ok": True,
                        "records": e.list_records(
                            machine_id=q.get("machine_id"),
                            paper_id=q.get("paper_id"),
                            job_id=q.get("job_id"),
                            artwork_id=q.get("artwork_id"),
                            limit=int(limit) if limit else None,
                        ),
                    })
                return
            if path == "/api/blocked":
                self._send_json(200, {
                    "ok": True,
                    "blocked_events": e.list_blocked(
                        job_id=q.get("job_id"), paper_id=q.get("paper_id")),
                })
                return
            if path == "/api/artworks":
                self._send_json(200, {"ok": True, "artworks": e.list_artworks()})
                return
            if path in ("/api/diagnosis", "/api/diagnose",
                        "/api/diagnostics", "/api/incidents",
                        "/api/cross-draft", "/api/cross",
                        "/api/troubleshoot", "/api/report"):
                if "at_seq" in q:
                    self._send_json(
                        200, e.view_diagnosis(q["at_seq"],
                                              machine_id=q.get("machine_id")))
                else:
                    self._send_json(200, e.diagnosis(machine_id=q.get("machine_id")))
                return
            if path in ("/api/repair/status", "/api/repair"):
                self._send_json(200, e.repair_status())
                return
            if path == "/api/events":
                with e.cond:
                    events = list(e.events)[-int(q.get("limit", "100")):]
                self._send_json(200, {"ok": True, "events": events})
                return
            self._send_error(404, "not_found", f"路径 {path} 不存在；见 GET / 的接口目录")
        except SeqOutOfRetention as exc:
            self._send_error(404, "seq_out_of_retention", str(exc))
        except SeqOutOfRange as exc:
            self._send_error(400, "seq_out_of_range", str(exc))
        except KeyError as exc:
            self._send_error(404, "not_found", str(exc).strip("'"))
        except ValueError as exc:
            self._send_error(400, "bad_request", str(exc))
        except Exception as exc:  # noqa: BLE001
            traceback.print_exc()
            self._send_error(500, "internal_error", repr(exc))

    # ------------------------------------------------------------------ #
    # POST 路由
    # ------------------------------------------------------------------ #

    def do_POST(self) -> None:  # noqa: N802
        try:
            path = urlsplit(self.path).path.rstrip("/") or "/"
            e: Engine = self.engine
            try:
                body = self._read_json()
            except ValueError as exc:
                self._send_error(400, "bad_request", str(exc))
                return

            # 重置
            if path in ("/api/reset", "/api/system/reset", "/api/admin/reset"):
                snap = e.reset()
                self._send_json(200, {"ok": True, "message": "已重置为初始拓扑，保留起点复位为 1",
                                      "state": snap})
                return

            # 在线压实
            if path in ("/api/compact", "/api/compaction"):
                if "from_seq" not in body:
                    self._send_error(400, "bad_request",
                                     "compact 必须提供整数 from_seq")
                    return
                self._send_json(200, e.compact(body.get("from_seq")))
                return

            # 队列创建
            if path == "/api/queues":
                q = e.create_queue(
                    name=body.get("name") or body.get("queue_name") or "",
                    machine_id=body.get("machine_id") or body.get("machine") or "",
                    label=body.get("label"),
                )
                self._send_json(201, {"ok": True, "queue": q.to_dict()})
                return

            # 按队列名提交：/api/queues/{name}/submit
            m = re.fullmatch(r"/api/queues/([^/]+)/submit", path)
            if m:
                job = e.submit(m.group(1), body)
                self._send_json(201, {"ok": True, "job": job.to_dict()})
                return

            # 提交别名：/api/submit 与 /api/jobs（queue 字段）
            if path in ("/api/submit", "/api/jobs"):
                queue_name = body.get("queue") or body.get("queue_name") or body.get("queue_name_in")
                if not queue_name:
                    self._send_error(400, "bad_request",
                                     "提交必须指定队列名：字段 queue（或 queue_name）")
                    return
                job = e.submit(str(queue_name), body)
                self._send_json(201, {"ok": True, "job": job.to_dict()})
                return

            # 作业控制
            m = re.fullmatch(r"/api/jobs/([^/]+)/pause-after", path)
            if m:
                job = e.arm_pause_after(
                    m.group(1),
                    stroke_index=body.get("stroke_index", body.get("index")),
                    stroke_id=body.get("stroke_id"),
                )
                self._send_json(200, {"ok": True, "job": job.to_dict()})
                return
            m = re.fullmatch(r"/api/jobs/([^/]+)/pause", path)
            if m:
                job = e.pause_job(m.group(1))
                self._send_json(200, {"ok": True, "job": job.to_dict()})
                return
            m = re.fullmatch(r"/api/jobs/([^/]+)/resume", path)
            if m:
                job = e.resume_job(m.group(1))
                self._send_json(200, {"ok": True, "job": job.to_dict()})
                return
            m = re.fullmatch(r"/api/jobs/([^/]+)/cancel", path)
            if m:
                job = e.cancel_job(m.group(1),
                                    reason=str(body.get("reason") or "manual-cancel"))
                self._send_json(200, {"ok": True, "job": job.to_dict()})
                return

            # 整机控制（/api/machines 与别名 /api/plotters 均可，机号支持 plotter-1 等写法）
            m = re.fullmatch(r"/api/(?:machines|plotters)/([^/]+)/pause", path)
            if m:
                machine = e.machine_pause(m.group(1))
                self._send_json(200, {"ok": True, "machine": machine.to_dict()})
                return
            m = re.fullmatch(r"/api/(?:machines|plotters)/([^/]+)/resume", path)
            if m:
                machine = e.machine_resume(m.group(1))
                self._send_json(200, {"ok": True, "machine": machine.to_dict()})
                return

            # 模式与修复
            if path == "/api/mode":
                mode_raw = body.get("mode")
                if mode_raw is None:
                    # 兼容 {"enabled": true/false} / {"repair": true/false}
                    flag = body.get("enabled", body.get("repair"))
                    if flag is True or str(flag).lower() in ("true", "on", "1"):
                        mode_raw = "repaired"
                    elif flag is False or str(flag).lower() in ("false", "off", "0"):
                        mode_raw = "original"
                mode = normalize_mode(mode_raw or "")
                result = e.set_mode(mode)
                self._send_json(200, result)
                return
            if path in ("/api/repair/enable", "/api/repair/on"):
                result = e.enable_repair()
                self._send_json(200, result)
                return
            if path == "/api/repair":
                # 无参 / {"enabled": true} -> 启用修复；
                # {"enabled": false} / {"action": "disable"} -> 切回原模式
                action = str(body.get("action") or "").strip().lower()
                flag = body.get("enabled", body.get("repair"))
                disable = action in ("disable", "off", "stop", "original") \
                    or flag is False \
                    or (isinstance(flag, str)
                        and flag.strip().lower() in ("false", "off", "0", "original"))
                if disable:
                    result = e.set_mode("original")
                else:
                    result = e.enable_repair()
                self._send_json(200, result)
                return
            if path in ("/api/repair/disable", "/api/repair/off"):
                result = e.set_mode("original")
                self._send_json(200, result)
                return

            self._send_error(404, "not_found", f"路径 {path} 不存在；见 GET / 的接口目录")
        except SeqOutOfRetention as exc:
            self._send_error(404, "seq_out_of_retention", str(exc))
        except SeqOutOfRange as exc:
            self._send_error(400, "seq_out_of_range", str(exc))
        except KeyError as exc:
            self._send_error(404, "not_found", str(exc).strip("'"))
        except ValueError as exc:
            self._send_error(400, "bad_request", str(exc))
        except Exception as exc:  # noqa: BLE001
            traceback.print_exc()
            self._send_error(500, "internal_error", repr(exc))


def build_server(host: str, port: int, engine: Engine) -> ThreadingHTTPServer:
    handler = type("BoundApiHandler", (ApiHandler,), {"engine": engine})
    httpd = ThreadingHTTPServer((host, port), handler)
    httpd.daemon_threads = True
    return httpd
