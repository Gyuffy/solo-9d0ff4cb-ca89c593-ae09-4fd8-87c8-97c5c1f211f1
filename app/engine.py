"""核心领域模型与执行引擎。

设计要点
--------
* 两台本地模拟绘图仪 ``M1`` / ``M2``，每台有一个调度线程，按"笔画"粒度轮转
  执行各队列作业。每一笔执行后都产生一条不可变的 ``PenRecord``（实际落笔记录）。
* 两种模式：
  - ``original``（原模式 / 串稿模式）：同一台绘图仪上的所有队列共用同一张
    机器纸（shared paper），两个队列的笔画会落到同一张纸上 -> 串稿。
  - ``repaired``（修复模式 / 隔离模式）：每个图稿作业绑定独立新纸；换纸采用
    paper epoch 屏障，旧作业仍在排队的笔画即使被调度到也会被屏障拦截，
    绝不会落到新纸上。
* 修复动作：串稿纸标废；纸上出现过的每个图稿用新纸按原笔序完整重画；
  干净图稿（含另一台机上的作业）保持原纸续画；服务进程与接单全程不重启。
"""

from __future__ import annotations

import os
import re
import threading
import time
import uuid
from collections import deque
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional, Tuple


# --------------------------------------------------------------------------- #
# 基础工具
# --------------------------------------------------------------------------- #

def now_iso() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds").replace(
        "+00:00", "Z"
    )


def short_id(prefix: str) -> str:
    return f"{prefix}-{uuid.uuid4().hex[:8]}"


def parse_coord(value: Any, name: str) -> float:
    if isinstance(value, bool):  # bool 是 int 的子类，显式排除
        raise ValueError(f"坐标 {name} 必须是数字，收到布尔值")
    if isinstance(value, (int, float)):
        return float(value)
    raise ValueError(f"坐标 {name} 必须是数字，收到 {value!r}")


def normalize_stroke(raw: Any, index: int) -> Dict[str, float]:
    """把多种笔画写法统一为 ``{x1,y1,x2,y2}``。

    支持：
      * ``{"x1":..,"y1":..,"x2":..,"y2":..}``
      * ``{"start":[x,y], "end":[x,y]}``
      * ``[x1, y1, x2, y2]`` / ``(x1,y1,x2,y2)``
      * ``{"start": {"x":..,"y":..}, "end": {"x":..,"y":..}}``
    """
    if isinstance(raw, dict):
        if all(k in raw for k in ("x1", "y1", "x2", "y2")):
            x1 = parse_coord(raw["x1"], f"stroke[{index}].x1")
            y1 = parse_coord(raw["y1"], f"stroke[{index}].y1")
            x2 = parse_coord(raw["x2"], f"stroke[{index}].x2")
            y2 = parse_coord(raw["y2"], f"stroke[{index}].y2")
        elif "start" in raw and "end" in raw:
            s, e = raw["start"], raw["end"]
            if isinstance(s, dict):
                sx, sy = s.get("x"), s.get("y")
                ex, ey = e.get("x"), e.get("y")
            else:
                sx, sy = s[0], s[1]
                ex, ey = e[0], e[1]
            x1 = parse_coord(sx, f"stroke[{index}].start.x")
            y1 = parse_coord(sy, f"stroke[{index}].start.y")
            x2 = parse_coord(ex, f"stroke[{index}].end.x")
            y2 = parse_coord(ey, f"stroke[{index}].end.y")
        else:
            raise ValueError(
                f"第 {index} 笔格式无法识别：需要 x1/y1/x2/y2 或 start/end"
            )
    elif isinstance(raw, (list, tuple)) and len(raw) == 4:
        x1, y1, x2, y2 = (parse_coord(v, f"stroke[{index}]") for v in raw)
    else:
        raise ValueError(
            f"第 {index} 笔必须是含 4 个坐标的数组或对象，收到 {raw!r}"
        )
    return {"x1": x1, "y1": y1, "x2": x2, "y2": y2}


def normalize_mode(mode: str) -> str:
    m = (mode or "").strip().lower()
    if m in ("original", "legacy", "buggy", "old", "原模式", "原始模式", "串稿模式"):
        return "original"
    if m in ("repaired", "repair", "fixed", "isolated", "isolation",
             "修复", "修复模式", "隔离模式"):
        return "repaired"
    raise ValueError(f"未知模式 {mode!r}，可选 original / repaired")


# --------------------------------------------------------------------------- #
# 领域对象
# --------------------------------------------------------------------------- #

@dataclass
class Stroke:
    index: int
    stroke_id: str
    x1: float
    y1: float
    x2: float
    y2: float

    def to_dict(self) -> Dict[str, Any]:
        return {
            "index": self.index,
            "stroke_id": self.stroke_id,
            "x1": self.x1,
            "y1": self.y1,
            "x2": self.x2,
            "y2": self.y2,
            "start": {"x": self.x1, "y": self.y1},
            "end": {"x": self.x2, "y": self.y2},
        }


@dataclass
class Artwork:
    id: str
    name: str
    strokes: List[Stroke]
    created_at: str

    def to_dict(self) -> Dict[str, Any]:
        return {
            "artwork_id": self.id,
            "name": self.name,
            "stroke_count": len(self.strokes),
            "strokes": [s.to_dict() for s in self.strokes],
            "created_at": self.created_at,
        }


@dataclass
class Queue:
    name: str
    machine_id: str
    label: str
    created_at: str

    def to_dict(self) -> Dict[str, Any]:
        return {
            "queue_name": self.name,
            "name": self.name,
            "machine_id": self.machine_id,
            "label": self.label,
            "created_at": self.created_at,
        }


@dataclass
class Machine:
    id: str
    name: str
    label: str
    model: str
    paper_size: str
    aliases: List[str] = field(default_factory=list)
    gate: threading.Event = field(default_factory=threading.Event)
    shared_paper_id: Optional[str] = None
    state: str = "idle"  # idle / running / paused
    current_position: Optional[Dict[str, float]] = None
    pen_down: bool = False
    job_order: List[str] = field(default_factory=list)
    rr: int = 0

    def __post_init__(self) -> None:
        self.gate.set()  # 默认放行调度

    def to_dict(self) -> Dict[str, Any]:
        return {
            "machine_id": self.id,
            "id": self.id,
            "name": self.name,
            "label": self.label,
            "model": self.model,
            "paper_size": self.paper_size,
            "aliases": self.aliases,
            "online": True,
            "state": self.state,
            "gate_open": self.gate.is_set(),
            "shared_paper_id": self.shared_paper_id,
            "current_position": self.current_position,
            "pen_down": self.pen_down,
        }


@dataclass
class Paper:
    id: str
    machine_id: str
    seq: int
    kind: str                 # shared / job / redraw
    epoch: int
    status: str               # active / complete / scrapped
    created_at: str
    job_id: Optional[str] = None
    artwork_id: Optional[str] = None
    note: str = ""
    closed_at: Optional[str] = None
    scrapped_at: Optional[str] = None
    scrap_reason: Optional[str] = None
    remediated: bool = False

    def to_dict(self) -> Dict[str, Any]:
        return {
            "paper_id": self.id,
            "id": self.id,
            "machine_id": self.machine_id,
            "seq": self.seq,
            "kind": self.kind,
            "epoch": self.epoch,
            "status": self.status,
            "job_id": self.job_id,
            "artwork_id": self.artwork_id,
            "note": self.note,
            "created_at": self.created_at,
            "closed_at": self.closed_at,
            "scrapped_at": self.scrapped_at,
            "scrap_reason": self.scrap_reason,
            "remediated": self.remediated,
        }


@dataclass
class Job:
    id: str
    artwork_id: str
    artwork_name: str
    queue_name: str
    machine_id: str
    strokes: List[Stroke]
    created_at: str
    kind: str = "normal"            # normal / redraw
    state: str = "queued"           # queued/running/paused/done/cancelled/superseded
    next_index: int = 0
    drawn_count: int = 0
    blocked_count: int = 0
    paper_id: Optional[str] = None
    paper_epoch: int = 0
    pause_after: Optional[int] = None   # 零基笔画序号；画完该笔后暂停（一次性）
    pause_after_stroke_id: Optional[str] = None
    paused_after: Optional[Dict[str, Any]] = None
    origin_job_id: Optional[str] = None
    redraw_reason: Optional[str] = None
    cancel_reason: Optional[str] = None
    updated_at: str = field(default_factory=now_iso)
    finished_at: Optional[str] = None
    done_event: threading.Event = field(default_factory=threading.Event)
    error: Optional[str] = None

    def touch(self) -> None:
        self.updated_at = now_iso()

    def to_dict(self, include_strokes: bool = True) -> Dict[str, Any]:
        d: Dict[str, Any] = {
            "job_id": self.id,
            "id": self.id,
            "kind": self.kind,
            "artwork_id": self.artwork_id,
            "artwork_name": self.artwork_name,
            "queue_name": self.queue_name,
            "machine_id": self.machine_id,
            "state": self.state,
            "total_strokes": len(self.strokes),
            "drawn_count": self.drawn_count,
            "remaining": max(0, len(self.strokes) - self.next_index),
            "blocked_count": self.blocked_count,
            "next_stroke_index": self.next_index,
            "paper_id": self.paper_id,
            "paper_epoch": self.paper_epoch,
            "pause_after": self.pause_after,
            "pause_after_stroke_id": self.pause_after_stroke_id,
            "paused_after": self.paused_after,
            "origin_job_id": self.origin_job_id,
            "redraw_reason": self.redraw_reason,
            "cancel_reason": self.cancel_reason,
            "created_at": self.created_at,
            "updated_at": self.updated_at,
            "finished_at": self.finished_at,
        }
        if include_strokes:
            d["strokes"] = [s.to_dict() for s in self.strokes]
        return d


class PenRecord:
    """一笔实际落笔记录（诊断的唯一事实来源）。"""

    def __init__(self, seq: int, job: Job, stroke: Stroke, paper: Paper):
        self.seq = seq
        self.record_id = f"rec-{seq:06d}"
        self.ts = now_iso()
        self.machine_id = job.machine_id
        self.paper_id = paper.id
        self.paper_epoch = paper.epoch
        self.job_id = job.id
        self.artwork_id = job.artwork_id
        self.artwork_name = job.artwork_name
        self.queue_name = job.queue_name
        self.stroke_index = stroke.index
        self.stroke_id = stroke.stroke_id
        self.x1, self.y1 = stroke.x1, stroke.y1
        self.x2, self.y2 = stroke.x2, stroke.y2
        self.kind = job.kind
        self.status = "drawn"

    def to_dict(self) -> Dict[str, Any]:
        return {
            "seq": self.seq,
            "record_id": self.record_id,
            "ts": self.ts,
            "status": self.status,
            "machine_id": self.machine_id,
            "paper_id": self.paper_id,
            "paper_epoch": self.paper_epoch,
            "job_id": self.job_id,
            "artwork_id": self.artwork_id,
            "artwork_name": self.artwork_name,
            "queue_name": self.queue_name,
            "stroke_index": self.stroke_index,
            "stroke_id": self.stroke_id,
            "x1": self.x1,
            "y1": self.y1,
            "x2": self.x2,
            "y2": self.y2,
            "start": {"x": self.x1, "y": self.y1},
            "end": {"x": self.x2, "y": self.y2},
            "location": {"x": self.x1, "y": self.y1},
            "kind": self.kind,
        }


class BlockedEvent:
    """换纸屏障拦截的旧笔画事件（旧排队笔画不得混入新图）。"""

    def __init__(self, seq: int, job: Job, stroke_index: int,
                 paper_id: Optional[str], reason: str):
        self.seq = seq
        self.event_id = f"blk-{seq:06d}"
        self.ts = now_iso()
        self.machine_id = job.machine_id
        self.job_id = job.id
        self.artwork_id = job.artwork_id
        self.queue_name = job.queue_name
        self.stroke_index = stroke_index
        self.paper_id = paper_id
        self.reason = reason

    def to_dict(self) -> Dict[str, Any]:
        return {
            "event_id": self.event_id,
            "seq": self.seq,
            "ts": self.ts,
            "type": "stroke_blocked",
            "machine_id": self.machine_id,
            "job_id": self.job_id,
            "artwork_id": self.artwork_id,
            "queue_name": self.queue_name,
            "stroke_index": self.stroke_index,
            "paper_id": self.paper_id,
            "reason": self.reason,
        }


# --------------------------------------------------------------------------- #
# 引擎
# --------------------------------------------------------------------------- #

class Engine:
    def __init__(self, stroke_delay: Optional[float] = None):
        # 全局条件锁：所有状态变更都在 cond 内完成；调度线程与 HTTP 线程共享。
        self.cond = threading.Condition()
        self._stop = threading.Event()
        self.generation = 0
        self.started_at = now_iso()
        self._start_monotonic = time.monotonic()

        if stroke_delay is None:
            stroke_delay = float(
                os.environ.get("PLOTTER_STROKE_DELAY_MS", "20")
            ) / 1000.0
        self.stroke_delay = max(0.0, stroke_delay)

        self.mode = "original"
        self.machines: Dict[str, Machine] = {}
        self.queues: Dict[str, Queue] = {}
        self.papers: Dict[str, Paper] = {}
        self.artworks: Dict[str, Artwork] = {}
        self.jobs: Dict[str, Job] = {}
        self.records: List[PenRecord] = []
        self.blocked: List[BlockedEvent] = []
        self.events: deque = deque(maxlen=500)
        self.remediation_log: List[Dict[str, Any]] = []

        self._record_seq = 0
        self._blocked_seq = 0
        self._job_seq = 0
        self._art_seq = 0
        self._paper_seq: Dict[str, int] = {}
        self._threads: List[threading.Thread] = []

        self._seed_locked()
        self._start_dispatchers()

    # ------------------------------------------------------------------ #
    # 启动 / 重置
    # ------------------------------------------------------------------ #

    def _log(self, etype: str, payload: Dict[str, Any]) -> None:
        self.events.append({"ts": now_iso(), "type": etype, **payload})

    def _seed_locked(self) -> None:
        """初始拓扑：两台绘图仪；M1 上两个队列（同一台机 -> 同一共享纸），
        M2 上一个队列（对照机）。"""
        self.machines.clear()
        self.queues.clear()
        self.papers.clear()
        self.artworks.clear()
        self.jobs.clear()
        self.records.clear()
        self.blocked.clear()
        self.events.clear()
        self.remediation_log.clear()
        self._record_seq = 0
        self._blocked_seq = 0
        self._job_seq = 0
        self._art_seq = 0
        self._paper_seq = {"M1": 0, "M2": 0}
        self.mode = "original"
        self.generation += 1

        m1 = Machine(
            id="M1", name="一号绘图仪", label="Plotter-01 / 机号 M1",
            model="SimPlotter X2", paper_size="A1",
            aliases=["plotter-01", "plotter-1", "PLOTTER-01", "Plotter-01",
                     "machine-1", "m1"],
        )
        m2 = Machine(
            id="M2", name="二号绘图仪", label="Plotter-02 / 机号 M2",
            model="SimPlotter X2", paper_size="A1",
            aliases=["plotter-02", "plotter-2", "PLOTTER-02", "Plotter-02",
                     "machine-2", "m2"],
        )
        self.machines["M1"] = m1
        self.machines["M2"] = m2

        self.queues["jia"] = Queue(
            name="jia", machine_id="M1", label="甲稿队列（绑定 M1）",
            created_at=now_iso(),
        )
        self.queues["yi"] = Queue(
            name="yi", machine_id="M1", label="乙稿队列（绑定 M1）",
            created_at=now_iso(),
        )
        self.queues["bing"] = Queue(
            name="bing", machine_id="M2", label="丙稿队列（绑定 M2）",
            created_at=now_iso(),
        )

        # 原模式下每台机启动时各装一张共享纸
        p1 = self._create_paper_locked(m1, kind="shared",
                                        note="M1 原模式共享纸（两队列共用）")
        m1.shared_paper_id = p1.id
        p2 = self._create_paper_locked(m2, kind="shared",
                                        note="M2 原模式共享纸")
        m2.shared_paper_id = p2.id
        self._log("engine_seeded", {"machines": ["M1", "M2"],
                                    "queues": ["jia", "yi", "bing"]})

    def reset(self) -> Dict[str, Any]:
        with self.cond:
            self._seed_locked()
            self.cond.notify_all()
        return self.state_summary()

    def stop(self) -> None:
        self._stop.set()
        with self.cond:
            self.cond.notify_all()
        for t in self._threads:
            t.join(timeout=2.0)

    def _start_dispatchers(self) -> None:
        for mid in ("M1", "M2"):
            t = threading.Thread(
                target=self._dispatcher_loop, args=(mid,),
                name=f"plotter-dispatch-{mid}", daemon=True,
            )
            t.start()
            self._threads.append(t)

    # ------------------------------------------------------------------ #
    # 纸 / ID 工厂（调用时持有 cond）
    # ------------------------------------------------------------------ #

    def _next_paper_id_locked(self, machine: Machine) -> str:
        self._paper_seq[machine.id] = self._paper_seq.get(machine.id, 0) + 1
        return f"P-{machine.id}-{self._paper_seq[machine.id]:04d}"

    def _create_paper_locked(self, machine: Machine, kind: str,
                             job: Optional[Job] = None,
                             note: str = "") -> Paper:
        pid = self._next_paper_id_locked(machine)
        paper = Paper(
            id=pid, machine_id=machine.id,
            seq=self._paper_seq[machine.id], kind=kind, epoch=1,
            status="active", created_at=now_iso(),
            job_id=job.id if job else None,
            artwork_id=job.artwork_id if job else None,
            note=note,
        )
        self.papers[pid] = paper
        self._log("paper_created", {
            "paper_id": pid, "machine_id": machine.id, "kind": kind,
            "job_id": job.id if job else None,
        })
        return paper

    def _new_job_id_locked(self) -> str:
        self._job_seq += 1
        return f"job-{self._job_seq:05d}"

    def _new_artwork_id_locked(self) -> str:
        self._art_seq += 1
        return f"art-{self._art_seq:05d}"

    # ------------------------------------------------------------------ #
    # 队列管理
    # ------------------------------------------------------------------ #

    def create_queue(self, name: str, machine_id: str,
                     label: Optional[str] = None) -> Queue:
        name = (name or "").strip()
        if not name:
            raise ValueError("队列名不能为空")
        with self.cond:
            if name in self.queues:
                raise ValueError(f"队列 {name!r} 已存在")
            machine_id = self.resolve_machine_id(machine_id)
            q = Queue(name=name, machine_id=machine_id,
                      label=label or f"队列 {name}（绑定 {machine_id}）",
                      created_at=now_iso())
            self.queues[name] = q
            self._log("queue_created", {"queue": name,
                                        "machine_id": machine_id})
            self.cond.notify_all()
            return q

    def _resolve_queue_locked(self, queue_name: str) -> Queue:
        if queue_name in self.queues:
            return self.queues[queue_name]
        # 容错：大小写 / 下划线 / 连字符归一
        norm = queue_name.strip().lower().replace("_", "-")
        for q in self.queues.values():
            qn = q.name.lower().replace("_", "-")
            if qn == norm:
                return q
        raise KeyError(
            f"队列 {queue_name!r} 不存在；现有队列："
            f"{sorted(self.queues.keys())}"
        )

    def resolve_machine_id(self, machine_id: Optional[str]) -> str:
        """把 M1 / plotter-1 / PLOTTER-01 / machine-2 等写法归一为机号。"""
        if machine_id is None:
            raise KeyError("未提供机号")
        if machine_id in self.machines:
            return machine_id
        key = str(machine_id).strip().lower().replace("_", "-")
        for m in self.machines.values():
            if m.id.lower().replace("_", "-") == key:
                return m.id
            for alias in m.aliases:
                if alias.strip().lower().replace("_", "-") == key:
                    return m.id
        mt = re.fullmatch(r"plotter-0*(\d+)", key)
        if mt:
            cand = f"M{int(mt.group(1))}"
            if cand in self.machines:
                return cand
        mt = re.fullmatch(r"(?:machine|m|p)-?0*(\d+)", key)
        if mt:
            cand = f"M{int(mt.group(1))}"
            if cand in self.machines:
                return cand
        raise KeyError(
            f"绘图仪 {machine_id!r} 不存在；现有机号：{list(self.machines.keys())}"
        )

    # ------------------------------------------------------------------ #
    # 提交图稿
    # ------------------------------------------------------------------ #

    def submit(self, queue_name: str, payload: Dict[str, Any],
               kind: str = "normal",
               origin_job_id: Optional[str] = None,
               redraw_reason: Optional[str] = None) -> Job:
        """按队列名提交图稿。payload 见 API 文档。"""
        raw_strokes = payload.get("strokes")
        if not isinstance(raw_strokes, list) or not raw_strokes:
            raise ValueError("strokes 必须是非空数组，每笔含起止坐标")
        strokes = [
            Stroke(index=i, stroke_id=f"st-{i:02d}",
                   **normalize_stroke(raw, i))
            for i, raw in enumerate(raw_strokes)
        ]

        pause_after = payload.get("pause_after")
        pause_after_stroke_id = payload.get("pause_after_stroke_id")
        if pause_after is not None:
            pause_after = int(pause_after)
            if not (0 <= pause_after < len(strokes)):
                raise ValueError(
                    f"pause_after 必须是 0..{len(strokes) - 1} 的零基笔画序号"
                )
        if pause_after_stroke_id is not None and pause_after is None:
            sid = str(pause_after_stroke_id)
            match = [s for s in strokes if s.stroke_id == sid or str(s.index) == sid]
            if not match:
                raise ValueError(f"pause_after_stroke_id {sid!r} 不存在")
            pause_after = match[0].index

        with self.cond:
            q = self._resolve_queue_locked(queue_name)
            machine = self.machines[q.machine_id]

            art_id = payload.get("artwork_id") or self._new_artwork_id_locked()
            art_id = str(art_id)
            if art_id in self.artworks:
                art = self.artworks[art_id]
            else:
                art = Artwork(
                    id=art_id,
                    name=str(payload.get("name") or art_id),
                    strokes=strokes,
                    created_at=now_iso(),
                )
                self.artworks[art_id] = art

            job = Job(
                id=self._new_job_id_locked(),
                artwork_id=art.id,
                artwork_name=art.name,
                queue_name=q.name,
                machine_id=machine.id,
                strokes=art.strokes,
                created_at=now_iso(),
                kind=kind,
                origin_job_id=origin_job_id,
                redraw_reason=redraw_reason,
                pause_after=pause_after,
                pause_after_stroke_id=pause_after_stroke_id,
            )

            # 按当前模式分配目标纸（换纸屏障的起点）
            if self.mode == "original":
                pid = machine.shared_paper_id
                paper = self.papers.get(pid) if pid else None
                if paper is None:
                    paper = self._create_paper_locked(
                        machine, kind="shared",
                        note="M1 原模式共享纸" if machine.id == "M1"
                        else "M2 原模式共享纸")
                    machine.shared_paper_id = paper.id
                job.paper_id = paper.id
                job.paper_epoch = paper.epoch
            else:
                paper = self._create_paper_locked(
                    machine,
                    kind="redraw" if kind == "redraw" else "job",
                    job=job,
                    note=("修复重画新纸（原笔序完整重画）" if kind == "redraw"
                          else "修复隔离纸（一图稿一纸）"),
                )
                job.paper_id = paper.id
                job.paper_epoch = paper.epoch

            self.jobs[job.id] = job
            machine.job_order.append(job.id)
            self._log("job_submitted", {
                "job_id": job.id, "artwork_id": art.id,
                "queue": job.queue_name, "machine": machine.id,
                "paper_id": job.paper_id, "mode": self.mode,
                "kind": kind, "strokes": len(strokes),
                "pause_after": pause_after,
            })
            self.cond.notify_all()
            return job

    # ------------------------------------------------------------------ #
    # 暂停 / 续画 / 取消
    # ------------------------------------------------------------------ #

    def pause_job(self, job_id: str) -> Job:
        with self.cond:
            job = self.jobs.get(job_id)
            if job is None:
                raise KeyError(f"作业 {job_id!r} 不存在")
            if job.state in ("done", "cancelled", "superseded"):
                raise ValueError(f"作业 {job_id} 已终态 {job.state}，不能暂停")
            job.state = "paused"
            job.paused_after = {"manual": True, "at": now_iso(),
                                "next_stroke_index": job.next_index}
            job.touch()
            self._log("job_paused_manual", {"job_id": job_id})
            self.cond.notify_all()
            return job

    def resume_job(self, job_id: str) -> Job:
        with self.cond:
            job = self.jobs.get(job_id)
            if job is None:
                raise KeyError(f"作业 {job_id!r} 不存在")
            if job.state != "paused":
                raise ValueError(f"作业 {job_id} 当前状态 {job.state}，无需续画")
            job.state = "running"
            job.paused_after = None
            job.touch()
            # 若暂停点恰好在最后一笔之后，续画即收尾
            if job.next_index >= len(job.strokes):
                paper = self.papers.get(job.paper_id) if job.paper_id else None
                self._finalize_job_locked(job, paper)
            self._log("job_resumed", {"job_id": job_id})
            self.cond.notify_all()
            return job

    def arm_pause_after(self, job_id: str,
                        stroke_index: Optional[int] = None,
                        stroke_id: Optional[str] = None) -> Job:
        with self.cond:
            job = self.jobs.get(job_id)
            if job is None:
                raise KeyError(f"作业 {job_id!r} 不存在")
            if stroke_index is None and stroke_id is not None:
                match = [s for s in job.strokes
                         if s.stroke_id == stroke_id or str(s.index) == str(stroke_id)]
                if not match:
                    raise ValueError(f"笔画 {stroke_id!r} 不存在")
                stroke_index = match[0].index
            if stroke_index is None:
                raise ValueError("必须提供 stroke_index 或 stroke_id")
            stroke_index = int(stroke_index)
            if not (0 <= stroke_index < len(job.strokes)):
                raise ValueError("stroke_index 越界")
            if stroke_index < job.next_index:
                raise ValueError(
                    f"该笔（index={stroke_index}）已经画过，无法在其后暂停"
                )
            job.pause_after = stroke_index
            job.pause_after_stroke_id = f"st-{stroke_index:02d}"
            job.touch()
            self._log("pause_after_armed",
                      {"job_id": job_id, "stroke_index": stroke_index})
            self.cond.notify_all()
            return job

    def cancel_job(self, job_id: str, reason: str = "manual-cancel") -> Job:
        with self.cond:
            job = self.jobs.get(job_id)
            if job is None:
                raise KeyError(f"作业 {job_id!r} 不存在")
            if job.state in ("done",):
                raise ValueError(f"作业 {job_id} 已完成")
            job.state = "cancelled"
            job.cancel_reason = reason
            job.touch()
            self._log("job_cancelled", {"job_id": job_id, "reason": reason})
            self.cond.notify_all()
            return job

    def machine_pause(self, machine_id: str) -> Machine:
        with self.cond:
            machine_id = self.resolve_machine_id(machine_id)
            m = self.machines[machine_id]
            m.gate.clear()
            m.state = "paused"
            self._log("machine_paused", {"machine_id": machine_id})
            self.cond.notify_all()
            return m

    def machine_resume(self, machine_id: str) -> Machine:
        with self.cond:
            machine_id = self.resolve_machine_id(machine_id)
            m = self.machines[machine_id]
            m.gate.set()
            if m.state == "paused":
                m.state = "idle"
            self._log("machine_resumed", {"machine_id": machine_id})
            self.cond.notify_all()
            return m

    # ------------------------------------------------------------------ #
    # 调度执行
    # ------------------------------------------------------------------ #

    def _dispatcher_loop(self, machine_id: str) -> None:
        while not self._stop.is_set():
            with self.cond:
                m = self.machines.get(machine_id)
                if m is None:
                    self.cond.wait(timeout=0.2)
                    continue
                if not m.gate.is_set():
                    self.cond.wait(timeout=0.15)
                    continue
                picked = self._pick_next_locked(m)
                if picked is None:
                    if m.state == "running":
                        m.state = "idle"
                    self.cond.wait(timeout=0.15)
                    continue
                job, stroke = picked
            try:
                self._attempt_stroke(machine_id, job.id, stroke.index)
            except Exception as exc:  # 调度线程不能因单笔异常退出
                self._log("dispatcher_error",
                          {"machine": machine_id, "job": job.id,
                           "error": repr(exc)})
                time.sleep(0.05)

    def _pick_next_locked(self, m: Machine) -> Optional[Tuple[Job, Stroke]]:
        order = m.job_order
        n = len(order)
        if n == 0:
            return None
        for off in range(n):
            i = (m.rr + off) % n
            job = self.jobs.get(order[i])
            if job is None:
                continue
            if job.state == "paused":
                continue
            if job.next_index >= len(job.strokes):
                continue
            m.rr = (i + 1) % n  # 轮转指针
            return job, job.strokes[job.next_index]
        return None

    def _barrier_reason_locked(self, job: Job,
                               paper: Optional[Paper]) -> Optional[str]:
        """换纸 / 作废屏障：返回非 None 表示该笔必须被拦截。"""
        if job.state == "cancelled":
            return "job-cancelled"
        if job.state == "superseded":
            return "job-superseded-by-redraw"
        if job.state == "paused":
            return "job-paused"
        if paper is None:
            return "paper-missing"
        if paper.machine_id != job.machine_id:
            return "paper-machine-mismatch"
        if paper.id != job.paper_id:
            return "paper-binding-mismatch"
        if paper.epoch != job.paper_epoch:
            return "paper-epoch-barrier"
        if paper.status == "scrapped":
            return "paper-scrapped"
        if paper.status != "active":
            return f"paper-{paper.status}"
        return None

    def _finalize_job_locked(self, job: Job, paper: Optional[Paper]) -> None:
        """作业全部笔画已落纸后的收尾（调用时持有 cond）。"""
        job.state = "done"
        job.finished_at = now_iso()
        job.done_event.set()
        if paper is not None and paper.kind in ("job", "redraw"):
            paper.status = "complete"
            paper.closed_at = now_iso()
        self._log("job_done", {
            "job_id": job.id, "artwork_id": job.artwork_id,
            "paper_id": paper.id if paper else None,
            "records": job.drawn_count,
        })

    def _attempt_stroke(self, machine_id: str, job_id: str,
                       stroke_index: int) -> None:
        gen = self.generation
        # 模拟运笔耗时（在锁外等待，不阻塞 HTTP 与另一台机）
        if self.stroke_delay:
            time.sleep(self.stroke_delay)

        with self.cond:
            if self._stop.is_set() or self.generation != gen:
                return
            m = self.machines.get(machine_id)
            job = self.jobs.get(job_id)
            if m is None or job is None:
                return
            if job.next_index != stroke_index:
                # 已被其它路径推进（理论上单调度器不会发生）
                return
            stroke = job.strokes[stroke_index]
            paper = self.papers.get(job.paper_id) if job.paper_id else None

            reason = self._barrier_reason_locked(job, paper)
            if reason is not None:
                self._blocked_seq += 1
                ev = BlockedEvent(
                    seq=self._blocked_seq, job=job,
                    stroke_index=stroke_index,
                    paper_id=job.paper_id, reason=reason,
                )
                self.blocked.append(ev)
                job.blocked_count += 1
                job.next_index += 1
                job.touch()
                self._log("stroke_blocked", ev.to_dict())
                if job.next_index >= len(job.strokes):
                    job.finished_at = now_iso()
                    job.done_event.set()
                self.cond.notify_all()
                return

            # ---- 正式落笔：写实际落笔记录 ----
            self._record_seq += 1
            rec = PenRecord(seq=self._record_seq, job=job,
                            stroke=stroke, paper=paper)  # type: ignore[arg-type]
            self.records.append(rec)
            job.drawn_count += 1
            job.next_index += 1
            job.state = "running"
            job.touch()
            m.state = "running"
            m.pen_down = False
            m.current_position = {"x": stroke.x2, "y": stroke.y2}
            self._log("stroke_drawn", rec.to_dict())

            completed = job.next_index >= len(job.strokes)
            pause_here = (
                job.pause_after is not None and job.pause_after == stroke_index
            )
            if pause_here:
                # 即使指定的是最后一笔，也先停在"该笔已落纸"状态，等续画再收尾
                job.state = "paused"
                job.paused_after = {
                    "stroke_index": stroke_index,
                    "stroke_id": stroke.stroke_id,
                    "record_seq": rec.seq,
                    "record_id": rec.record_id,
                    "at": now_iso(),
                    "coordinates": {
                        "x1": stroke.x1, "y1": stroke.y1,
                        "x2": stroke.x2, "y2": stroke.y2,
                    },
                }
                job.pause_after = None  # 一次性暂停
                self._log("job_paused_after_stroke", {
                    "job_id": job.id, "stroke_index": stroke_index,
                    "record_seq": rec.seq,
                    "paper_id": job.paper_id,
                    "last_stroke": completed,
                })
            elif completed:
                self._finalize_job_locked(job, paper)
            self.cond.notify_all()

    # ------------------------------------------------------------------ #
    # 诊断：只根据实际落笔记录
    # ------------------------------------------------------------------ #

    def diagnose_locked(self, machine_id: Optional[str] = None
                        ) -> List[Dict[str, Any]]:
        groups: Dict[str, List[PenRecord]] = {}
        for rec in self.records:
            groups.setdefault(rec.paper_id, []).append(rec)

        incidents: List[Dict[str, Any]] = []
        for pid, recs in groups.items():
            paper = self.papers.get(pid)
            if machine_id is not None and (
                paper is None or paper.machine_id != machine_id
            ):
                continue

            artwork_order: List[str] = []
            for r in recs:
                if r.artwork_id not in artwork_order:
                    artwork_order.append(r.artwork_id)
            if len(artwork_order) < 2:
                continue  # 一张纸上只有一个图稿 -> 无串稿

            primary_id = recs[0].artwork_id
            cross_rec = next(r for r in recs if r.artwork_id != primary_id)
            cross_pos_index = recs.index(cross_rec)
            primary_before = sum(
                1 for r in recs[:cross_pos_index] if r.artwork_id == primary_id
            )
            primary_art = self.artworks.get(primary_id)
            primary_total = (
                len(primary_art.strokes) if primary_art else
                max((r.stroke_index + 1 for r in recs
                     if r.artwork_id == primary_id), default=primary_before)
            )

            art_infos: List[Dict[str, Any]] = []
            for aid in artwork_order:
                rs = [r for r in recs if r.artwork_id == aid]
                art = self.artworks.get(aid)
                art_infos.append({
                    "artwork_id": aid,
                    "name": art.name if art else aid,
                    "queue_names": sorted({r.queue_name for r in rs}),
                    "job_ids": sorted({r.job_id for r in rs}),
                    "stroke_count_on_paper": len(rs),
                    "total_strokes": len(art.strokes) if art else len(rs),
                    "first_seq": rs[0].seq,
                    "last_seq": rs[-1].seq,
                })

            intruder_records = [r for r in recs if r.artwork_id != primary_id]
            incident = {
                "incident_id": f"X-{pid}",
                "machine_id": recs[0].machine_id,
                "machine_name": (self.machines[recs[0].machine_id].name
                                 if recs[0].machine_id in self.machines
                                 else recs[0].machine_id),
                "paper_id": pid,
                "paper_status": paper.status if paper else "unknown",
                "paper_kind": paper.kind if paper else None,
                "paper_remediated": paper.remediated if paper else False,
                "primary_artwork_id": primary_id,
                "artworks": art_infos,
                "involved_artwork_ids": artwork_order,
                "first_cross_stroke": cross_rec.to_dict(),
                "first_cross_position": {"x": cross_rec.x1, "y": cross_rec.y1},
                "cross_position": {"x": cross_rec.x1, "y": cross_rec.y1},
                "first_cross_seq": cross_rec.seq,
                "primary_strokes_before_cross": primary_before,
                "primary_total_strokes": primary_total,
                "primary_unfinished_when_crossed": primary_before < primary_total,
                "intruder_stroke_count": len(intruder_records),
                "total_records_on_paper": len(recs),
                "detected_at": now_iso(),
            }
            incidents.append(incident)

        incidents.sort(key=lambda x: x["first_cross_seq"])
        return incidents

    def diagnosis(self, machine_id: Optional[str] = None) -> Dict[str, Any]:
        with self.cond:
            if machine_id:
                machine_id = self.resolve_machine_id(machine_id)
            incidents = self.diagnose_locked(machine_id)
            latest = incidents[-1] if incidents else None
            payload: Dict[str, Any] = {
                "ok": True,
                "mode": self.mode,
                "generated_at": now_iso(),
                "incident_count": len(incidents),
                "incidents": incidents,
                "latest": latest,
                "summary": {
                    "cross_paper_count": len({i["paper_id"] for i in incidents}),
                    "machine_ids": sorted({i["machine_id"] for i in incidents}),
                    "artwork_ids": sorted({
                        a for i in incidents for a in i["involved_artwork_ids"]
                    }),
                },
            }
            if latest is not None:
                # 顶层平铺最新事件的必答四要素，方便简单验证器直接读取
                payload.update({
                    "incident_id": latest["incident_id"],
                    "machine_id": latest["machine_id"],
                    "machine_name": latest["machine_name"],
                    "paper_id": latest["paper_id"],
                    "paper_status": latest["paper_status"],
                    "artworks": latest["artworks"],
                    "involved_artwork_ids": latest["involved_artwork_ids"],
                    "first_cross_stroke": latest["first_cross_stroke"],
                    "first_cross_position": latest["first_cross_position"],
                    "cross_position": latest["cross_position"],
                })
            return payload

    # ------------------------------------------------------------------ #
    # 模式切换 + 在线修复
    # ------------------------------------------------------------------ #

    def set_mode(self, mode: str) -> Dict[str, Any]:
        mode = normalize_mode(mode)
        if mode == "repaired":
            return self.enable_repair()
        with self.cond:
            old = self.mode
            self.mode = "original"
            shared = {}
            # 切回原模式：为每台机装一张全新的共享纸，保证新稿重现不受旧纸干扰
            for mid, m in self.machines.items():
                p = self._create_paper_locked(
                    m, kind="shared",
                    note="切回原模式后新装共享纸（用于新稿重现串笔）")
                m.shared_paper_id = p.id
                m.state = "idle"
                shared[mid] = p.id
            self._log("mode_switch", {"from": old, "to": "original",
                                      "new_shared_papers": shared})
            self.cond.notify_all()
            return {
                "ok": True,
                "mode": "original",
                "previous_mode": old,
                "new_shared_papers": shared,
                "message": "已切回原模式：同机队列重新共用机器纸，可用新稿重现串笔。",
            }

    def repair_status(self) -> Dict[str, Any]:
        with self.cond:
            return {
                "ok": True,
                "mode": self.mode,
                "repaired": self.mode == "repaired",
                "remediation_runs": len(self.remediation_log),
                "last_remediation": self.remediation_log[-1]
                if self.remediation_log else None,
                "scrapped_papers": [
                    p.to_dict() for p in self.papers.values()
                    if p.status == "scrapped"
                ],
                "blocked_stroke_count": len(self.blocked),
            }

    def enable_repair(self, wait_redraw: bool = True,
                      wait_timeout: float = 20.0) -> Dict[str, Any]:
        """在线启用修复：热切换隔离模式，并对所有未处置串稿纸执行修复。

        整个过程不停止 HTTP 服务与调度线程；本方法在锁内完成处置计划，
        锁外等待重画作业完成（HTTP 线程模型保证其它请求同时被接单）。
        """
        with self.cond:
            previous_mode = self.mode
            self.mode = "repaired"
            plan = self._build_remediation_locked()
            self._log("repair_enabled", {
                "previous_mode": previous_mode,
                "scrapped": [p["paper_id"] for p in plan["scrapped_papers"]],
                "redraws": [j["job_id"] for j in plan["redraw_jobs"]],
            })
            self.cond.notify_all()

        redraw_events = []
        with self.cond:
            for item in plan["redraw_jobs"]:
                job = self.jobs.get(item["job_id"])
                if job is not None:
                    redraw_events.append(job.done_event)

        if wait_redraw:
            deadline = time.monotonic() + wait_timeout
            for ev in redraw_events:
                remaining = max(0.1, deadline - time.monotonic())
                ev.wait(timeout=remaining)

        with self.cond:
            redraw_final = []
            for item in plan["redraw_jobs"]:
                job = self.jobs.get(item["job_id"])
                redraw_final.append({
                    "job_id": item["job_id"],
                    "artwork_id": item["artwork_id"],
                    "queue_name": item["queue_name"],
                    "machine_id": item["machine_id"],
                    "paper_id": item["paper_id"],
                    "state": job.state if job else "missing",
                    "drawn_count": job.drawn_count if job else 0,
                    "total_strokes": len(job.strokes) if job else 0,
                    "blocked_count": job.blocked_count if job else 0,
                })
            blocked_total = len(self.blocked)
            result = {
                "ok": True,
                "mode": "repaired",
                "previous_mode": previous_mode,
                "message": ("修复已在线启用：串稿纸标废，涉事图稿已在新纸上按原笔序"
                            "完整重画；干净图稿留在原纸续画；旧排队笔画由换纸屏障拦截。"),
                "scrapped_papers": plan["scrapped_papers"],
                "cancelled_or_superseded_jobs": plan["superseded_jobs"],
                "redraw_jobs": redraw_final,
                "barrier": {
                    "blocked_stroke_events": blocked_total,
                    "note": "旧作业换纸前仍在排队的笔画被 epoch/纸张状态屏障拦截，未写入任何新纸。",
                },
                "machines_continue": {
                    mid: {
                        "machine_id": mid,
                        "state": m.state,
                        "gate_open": m.gate.is_set(),
                    } for mid, m in self.machines.items()
                },
            }
            self.remediation_log.append({
                "at": now_iso(),
                "scrapped_papers": [p["paper_id"]
                                    for p in plan["scrapped_papers"]],
                "redraw_jobs": [j["job_id"] for j in plan["redraw_jobs"]],
            })
            return result

    def _build_remediation_locked(self) -> Dict[str, Any]:
        incidents = self.diagnose_locked()
        scrapped: List[Dict[str, Any]] = []
        superseded: List[Dict[str, Any]] = []
        redraws: List[Dict[str, Any]] = []

        for inc in incidents:
            paper = self.papers.get(inc["paper_id"])
            if paper is None or paper.remediated:
                continue
            # 1) 串稿纸标废（保留全部落笔证据）
            paper.status = "scrapped"
            paper.scrapped_at = now_iso()
            paper.scrap_reason = (
                f"cross-draft: {len(inc['involved_artwork_ids'])} 个图稿"
                f" 共用该纸；首处串笔 seq={inc['first_cross_seq']}"
            )
            paper.remediated = True
            scrapped.append(paper.to_dict())

            # 2) 纸上每个图稿：作废旧纸流上的在途作业（其排队旧笔画由屏障拦截），
            #    并在新纸上按原笔序完整重画一次。
            for art_info in inc["artworks"]:
                aid = art_info["artwork_id"]
                art = self.artworks.get(aid)
                if art is None:
                    continue
                # 找该图稿在这张纸上的最近作业（决定原队列 / 机号）
                origin_jobs = [
                    j for j in self.jobs.values()
                    if j.artwork_id == aid and j.paper_id == paper.id
                ]
                origin = max(origin_jobs, key=lambda j: j.created_at) \
                    if origin_jobs else None
                queue_name = origin.queue_name if origin else (
                    art_info["queue_names"][0] if art_info["queue_names"]
                    else "jia"
                )
                machine_id = paper.machine_id

                for oj in origin_jobs:
                    if oj.state in ("queued", "running", "paused"):
                        oj.state = "superseded"
                        oj.cancel_reason = (
                            "paper-scrapped: 串稿纸标废，旧流由新纸重画取代"
                        )
                        oj.touch()
                        superseded.append({
                            "job_id": oj.id,
                            "artwork_id": aid,
                            "queue_name": oj.queue_name,
                            "machine_id": oj.machine_id,
                            "paper_id": paper.id,
                            "state": oj.state,
                            "drawn_count": oj.drawn_count,
                            "remaining_queued": len(oj.strokes) - oj.next_index,
                        })

                machine = self.machines[machine_id]
                new_paper = self._create_paper_locked(
                    machine, kind="redraw",
                    note=f"串稿纸 {paper.id} 标废后，图稿 {aid} 新纸完整重画",
                )
                new_job = Job(
                    id=self._new_job_id_locked(),
                    artwork_id=art.id,
                    artwork_name=art.name,
                    queue_name=queue_name,
                    machine_id=machine_id,
                    strokes=art.strokes,
                    created_at=now_iso(),
                    kind="redraw",
                    origin_job_id=origin.id if origin else None,
                    redraw_reason=f"cross-paper {paper.id} scrapped",
                )
                new_job.paper_id = new_paper.id
                new_job.paper_epoch = new_paper.epoch
                new_paper.job_id = new_job.id
                new_paper.artwork_id = art.id
                self.jobs[new_job.id] = new_job
                machine.job_order.append(new_job.id)
                redraws.append({
                    "job_id": new_job.id,
                    "artwork_id": aid,
                    "name": art.name,
                    "queue_name": queue_name,
                    "machine_id": machine_id,
                    "paper_id": new_paper.id,
                    "stroke_count": len(art.strokes),
                })
                self._log("redraw_enqueued", {
                    "job_id": new_job.id, "artwork_id": aid,
                    "paper_id": new_paper.id, "origin_paper": paper.id,
                })

        return {
            "scrapped_papers": scrapped,
            "superseded_jobs": superseded,
            "redraw_jobs": redraws,
        }

    # ------------------------------------------------------------------ #
    # 查询
    # ------------------------------------------------------------------ #

    def health(self) -> Dict[str, Any]:
        with self.cond:
            return {
                "ok": True,
                "status": "healthy",
                "service": "plotter-troubleshoot-api",
                "version": __import__("app", fromlist=["__version__"]).__version__,
                "time": now_iso(),
                "uptime_s": round(time.monotonic() - self._start_monotonic, 2),
                "mode": self.mode,
                "machines": len(self.machines),
                "queues": len(self.queues),
                "records": len(self.records),
            }

    def state_summary(self) -> Dict[str, Any]:
        with self.cond:
            return {
                "ok": True,
                "service": "plotter-troubleshoot-api",
                "mode": self.mode,
                "time": now_iso(),
                "uptime_s": round(time.monotonic() - self._start_monotonic, 2),
                "machines": [m.to_dict() for m in self.machines.values()],
                "queues": [q.to_dict() for q in self.queues.values()],
                "papers": [self._paper_view_locked(p)
                           for p in sorted(self.papers.values(),
                                           key=lambda p: (p.machine_id, p.seq))],
                "jobs": [j.to_dict(include_strokes=False)
                         for j in sorted(self.jobs.values(),
                                          key=lambda j: j.created_at)],
                "record_count": len(self.records),
                "blocked_count": len(self.blocked),
                "incident_count": len(self.diagnose_locked()),
                "recent_events": list(self.events)[-30:],
            }

    def _paper_view_locked(self, p: Paper) -> Dict[str, Any]:
        d = p.to_dict()
        recs = [r for r in self.records if r.paper_id == p.id]
        d["pen_record_count"] = len(recs)
        d["artwork_ids"] = sorted({r.artwork_id for r in recs})
        d["job_ids"] = sorted({r.job_id for r in recs})
        return d

    def list_machines(self) -> List[Dict[str, Any]]:
        with self.cond:
            return [m.to_dict() for m in self.machines.values()]

    def get_machine(self, mid: str) -> Dict[str, Any]:
        with self.cond:
            mid = self.resolve_machine_id(mid)
            m = self.machines[mid]
            d = m.to_dict()
            d["papers"] = [
                self._paper_view_locked(p)
                for p in sorted(self.papers.values(),
                                key=lambda p: p.seq)
                if p.machine_id == mid
            ]
            d["jobs"] = [
                j.to_dict(include_strokes=False)
                for j in self.jobs.values() if j.machine_id == mid
            ]
            return d

    def list_queues(self) -> List[Dict[str, Any]]:
        with self.cond:
            return [q.to_dict() for q in self.queues.values()]

    def list_jobs(self) -> List[Dict[str, Any]]:
        with self.cond:
            return [j.to_dict(include_strokes=False)
                    for j in sorted(self.jobs.values(),
                                    key=lambda j: j.created_at)]

    def get_job(self, jid: str) -> Dict[str, Any]:
        with self.cond:
            job = self.jobs.get(jid)
            if job is None:
                raise KeyError(f"作业 {jid!r} 不存在")
            d = job.to_dict()
            d["records"] = [
                r.to_dict() for r in self.records if r.job_id == jid
            ]
            d["blocked_events"] = [
                e.to_dict() for e in self.blocked if e.job_id == jid
            ]
            return d

    def list_papers(self) -> List[Dict[str, Any]]:
        with self.cond:
            return [self._paper_view_locked(p)
                    for p in sorted(self.papers.values(),
                                    key=lambda p: (p.machine_id, p.seq))]

    def get_paper(self, pid: str) -> Dict[str, Any]:
        with self.cond:
            p = self.papers.get(pid)
            if p is None:
                raise KeyError(f"纸号 {pid!r} 不存在")
            d = self._paper_view_locked(p)
            d["records"] = [
                r.to_dict() for r in self.records if r.paper_id == pid
            ]
            d["blocked_events"] = [
                e.to_dict() for e in self.blocked if e.paper_id == pid
            ]
            return d

    def list_records(self, machine_id: Optional[str] = None,
                     paper_id: Optional[str] = None,
                     job_id: Optional[str] = None,
                     artwork_id: Optional[str] = None,
                     limit: Optional[int] = None) -> List[Dict[str, Any]]:
        with self.cond:
            if machine_id:
                machine_id = self.resolve_machine_id(machine_id)
            out = []
            for r in self.records:
                if machine_id and r.machine_id != machine_id:
                    continue
                if paper_id and r.paper_id != paper_id:
                    continue
                if job_id and r.job_id != job_id:
                    continue
                if artwork_id and r.artwork_id != artwork_id:
                    continue
                out.append(r.to_dict())
            if limit is not None:
                out = out[-int(limit):]
            return out

    def list_blocked(self, job_id: Optional[str] = None,
                     paper_id: Optional[str] = None) -> List[Dict[str, Any]]:
        with self.cond:
            out = []
            for e in self.blocked:
                if job_id and e.job_id != job_id:
                    continue
                if paper_id and e.paper_id != paper_id:
                    continue
                out.append(e.to_dict())
            return out

    def list_artworks(self) -> List[Dict[str, Any]]:
        with self.cond:
            return [a.to_dict() for a in self.artworks.values()]
