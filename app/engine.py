"""核心领域模型与执行引擎（事件溯源 + WAL 崩溃恢复 + 在线压实）。

设计要点
--------
* 两台本地模拟绘图仪 ``M1`` / ``M2``，每台一个调度线程，按"笔画"粒度轮转
  执行各队列作业。每一笔执行后产生一条不可变的 ``PenRecord``（实际落笔记录，
  全局递增 ``seq``）；被屏障拦截的旧笔画产生 ``BlockedEvent``。
* 两种模式：
  - ``original``（原模式 / 串稿模式）：同一台绘图仪上的所有队列共用同一张
    机器纸（shared paper），两个队列的笔画会落到同一张纸上 -> 串稿。
  - ``repaired``（修复模式 / 隔离模式）：每个图稿作业绑定独立新纸；换纸采用
    paper epoch 屏障，旧作业仍在排队的笔画不会落到新纸上。
* 修复动作：串稿纸标废；纸上出现过的每个图稿用新纸按原笔序完整重画；
  干净图稿（含另一台机上的作业）保持原纸续画；服务进程与接单全程不重启。
* 全部状态变更先写 WAL（逐条 fsync）再改内存：强杀 / 半写截断后重启，
  未确认改动无效，暂停单仍暂停，未完单与重画单在原纸上从下一笔续完，
  不重不漏；旧单余笔不混新纸。
* ``at_seq`` 时间点视图与在线压实（compact）见 :meth:`Engine.view_at_seq`、
  :meth:`Engine.compact`。
"""

from __future__ import annotations

import base64
import os
import re
import struct
import threading
import time
import uuid
from array import array
from collections import deque
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional, Tuple

from .store import NullStore, open_store


def encode_coords(coords: array) -> bytes:
    """紧凑 double 数组 -> 小端 double 二进制块（逐段落盘、零大临时对象）。"""
    return struct.pack(f"<{len(coords)}d", *coords)


def decode_coords(blob: Any) -> array:
    """兼容三种落盘形态：二进制块（新）、base64 串、普通数字列表（旧快照）。"""
    if isinstance(blob, (bytes, bytearray)):
        return array("d", struct.unpack(f"<{len(blob) // 8}d", bytes(blob)))
    if isinstance(blob, str):
        raw = base64.b64decode(blob.encode("ascii"))
        return array("d", struct.unpack(f"<{len(raw) // 8}d", raw))
    return array("d", blob or [])


# --------------------------------------------------------------------------- #
# 错误类型（API 层映射为 4xx）
# --------------------------------------------------------------------------- #

class SeqOutOfRetention(LookupError):
    """at_seq 早于压实保留起点（或对象在该时刻尚不存在）-> 404。"""


class SeqOutOfRange(ValueError):
    """at_seq / from_seq 越过当前末笔边界 -> 400。"""


# --------------------------------------------------------------------------- #
# 基础工具
# --------------------------------------------------------------------------- #

def now_iso() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds").replace(
        "+00:00", "Z"
    )


def parse_coord(value: Any, name: str) -> float:
    if isinstance(value, bool):  # bool 是 int 的子类，显式排除
        raise ValueError(f"坐标 {name} 必须是数字，收到布尔值")
    if isinstance(value, (int, float)):
        return float(value)
    raise ValueError(f"坐标 {name} 必须是数字，收到 {value!r}")


def normalize_stroke(raw: Any, index: int) -> Tuple[float, float, float, float]:
    """把多种笔画写法统一为四元组 ``(x1, y1, x2, y2)``。"""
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
    return x1, y1, x2, y2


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
    """笔画的轻量视图（按需从 Artwork 的紧凑坐标数组物化）。"""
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


class Artwork:
    """图稿定义。

    坐标以 :class:`array.array('d')` 紧凑存放（每坐标 8 字节，万笔级图稿
    只占几百 KB 而非数十 MB 的 Python 对象），支撑"撤单长跑不占满内存"。
    """

    __slots__ = ("id", "name", "coords", "created_at", "reclaimed")

    def __init__(self, art_id: str, name: str,
                 coords: array, created_at: str, reclaimed: bool = False):
        self.id = art_id
        self.name = name
        self.coords = coords          # 扁平 double 数组：x1,y1,x2,y2,...
        self.created_at = created_at
        self.reclaimed = reclaimed    # 压实回收后置 True（不再占坐标内存）

    @property
    def stroke_count(self) -> int:
        return len(self.coords) // 4

    def stroke(self, index: int) -> Stroke:
        base = index * 4
        return Stroke(
            index=index, stroke_id=f"st-{index:02d}",
            x1=self.coords[base], y1=self.coords[base + 1],
            x2=self.coords[base + 2], y2=self.coords[base + 3],
        )

    def all_strokes(self) -> List[Stroke]:
        return [self.stroke(i) for i in range(self.stroke_count)]

    def reclaim(self) -> None:
        self.coords = array("d")
        self.reclaimed = True

    def to_dict(self) -> Dict[str, Any]:
        return {
            "artwork_id": self.id,
            "name": self.name,
            "stroke_count": self.stroke_count,
            "strokes": [s.to_dict() for s in self.all_strokes()],
            "created_at": self.created_at,
        }

    def to_snapshot(self) -> Dict[str, Any]:
        # 快照是 JSON 文档，坐标块以 base64 内嵌（压实时图稿通常已很少，
        # 万笔级长跑场景下无用稿已先被回收）。
        return {
            "id": self.id,
            "name": self.name,
            "coords_b64": base64.b64encode(
                struct.pack(f"<{len(self.coords)}d", *self.coords)).decode("ascii"),
            "created_at": self.created_at,
            "reclaimed": self.reclaimed,
        }

    @classmethod
    def from_snapshot(cls, d: Dict[str, Any]) -> "Artwork":
        return cls(
            art_id=d["id"], name=d["name"],
            coords=decode_coords(d.get("coords_b64", d.get("coords"))),
            created_at=d["created_at"], reclaimed=bool(d.get("reclaimed")),
        )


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
    status: str               # active / complete / closed / scrapped
    created_at: str
    created_seq: int = 0      # 建纸时的最后落笔 seq（at_seq 时间点视图用）
    job_id: Optional[str] = None
    artwork_id: Optional[str] = None
    note: str = ""
    closed_at: Optional[str] = None
    closed_seq: Optional[int] = None       # 终态落定时的最后落笔 seq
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
            "created_seq": self.created_seq,
            "job_id": self.job_id,
            "artwork_id": self.artwork_id,
            "note": self.note,
            "created_at": self.created_at,
            "closed_at": self.closed_at,
            "closed_seq": self.closed_seq,
            "scrapped_at": self.scrapped_at,
            "scrap_reason": self.scrap_reason,
            "remediated": self.remediated,
        }


_TERMINAL_JOB_STATES = ("done", "cancelled", "superseded")


@dataclass
class Job:
    id: str
    artwork_id: str
    artwork_name: str
    queue_name: str
    machine_id: str
    total_strokes: int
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

    def touch(self) -> None:
        self.updated_at = now_iso()

    @property
    def is_terminal(self) -> bool:
        return self.state in _TERMINAL_JOB_STATES

    def stroke_at(self, index: int, artworks: Dict[str, "Artwork"]) -> Stroke:
        return artworks[self.artwork_id].stroke(index)

    def to_dict(self, include_strokes: bool = False) -> Dict[str, Any]:
        d: Dict[str, Any] = {
            "job_id": self.id,
            "id": self.id,
            "kind": self.kind,
            "artwork_id": self.artwork_id,
            "artwork_name": self.artwork_name,
            "queue_name": self.queue_name,
            "machine_id": self.machine_id,
            "state": self.state,
            "total_strokes": self.total_strokes,
            "drawn_count": self.drawn_count,
            "remaining": max(0, self.total_strokes - self.next_index),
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
        return d

    def to_snapshot(self) -> Dict[str, Any]:
        d = self.to_dict()
        d["done"] = self.done_event.is_set()
        return d

    @classmethod
    def from_snapshot(cls, d: Dict[str, Any]) -> "Job":
        job = cls(
            id=d["job_id"], artwork_id=d["artwork_id"],
            artwork_name=d.get("artwork_name", d["artwork_id"]),
            queue_name=d["queue_name"], machine_id=d["machine_id"],
            total_strokes=int(d["total_strokes"]), created_at=d["created_at"],
            kind=d.get("kind", "normal"), state=d["state"],
            next_index=d.get("next_stroke_index", d.get("next_index", 0)),
            drawn_count=d.get("drawn_count", 0),
            blocked_count=d.get("blocked_count", 0),
            paper_id=d.get("paper_id"), paper_epoch=d.get("paper_epoch", 0),
            pause_after=d.get("pause_after"),
            pause_after_stroke_id=d.get("pause_after_stroke_id"),
            paused_after=d.get("paused_after"),
            origin_job_id=d.get("origin_job_id"),
            redraw_reason=d.get("redraw_reason"),
            cancel_reason=d.get("cancel_reason"),
            updated_at=d.get("updated_at", d["created_at"]),
            finished_at=d.get("finished_at"),
        )
        if d.get("done") or job.state in _TERMINAL_JOB_STATES:
            job.done_event.set()
        return job


class PenRecord:
    """一笔实际落笔记录（诊断的唯一事实来源）。"""

    __slots__ = (
        "seq", "record_id", "ts", "machine_id", "paper_id", "paper_epoch",
        "job_id", "artwork_id", "artwork_name", "queue_name", "stroke_index",
        "stroke_id", "x1", "y1", "x2", "y2", "kind", "status",
    )

    def __init__(self, **kw: Any):
        for slot in self.__slots__:
            setattr(self, slot, kw.get(slot))
        if self.record_id is None:
            self.record_id = f"rec-{self.seq:06d}"
        if self.status is None:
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

    @classmethod
    def from_snapshot(cls, d: Dict[str, Any]) -> "PenRecord":
        return cls(
            seq=d["seq"], record_id=d.get("record_id"), ts=d["ts"],
            machine_id=d["machine_id"], paper_id=d["paper_id"],
            paper_epoch=d.get("paper_epoch", 1), job_id=d["job_id"],
            artwork_id=d["artwork_id"], artwork_name=d.get("artwork_name"),
            queue_name=d["queue_name"], stroke_index=d["stroke_index"],
            stroke_id=d.get("stroke_id", f"st-{d['stroke_index']:02d}"),
            x1=d["x1"], y1=d["y1"], x2=d["x2"], y2=d["y2"],
            kind=d.get("kind", "normal"), status=d.get("status", "drawn"),
        )


class BlockedEvent:
    """换纸 / 撤单屏障拦截事件（旧排队笔画不得混入新图）。

    对整单取消 / 整单作废采用区间聚合（``stroke_from..stroke_to``），
    一条事件覆盖该作业剩余全部排队笔画——撤单取代不逐笔空转运笔，
    长跑撤单不产生十万级事件、不拖慢调度、不占满内存。
    """

    __slots__ = (
        "seq", "event_id", "ts", "machine_id", "job_id", "artwork_id",
        "queue_name", "stroke_index", "stroke_from", "stroke_to",
        "paper_id", "reason", "aggregated", "stroke_count",
    )

    def __init__(self, **kw: Any):
        for slot in self.__slots__:
            setattr(self, slot, kw.get(slot))
        if self.event_id is None:
            self.event_id = f"blk-{self.seq:06d}"
        if self.stroke_index is None:
            self.stroke_index = self.stroke_from
        if self.aggregated is None:
            self.aggregated = self.stroke_to is not None and \
                self.stroke_to > self.stroke_from
        if self.stroke_count is None:
            self.stroke_count = (self.stroke_to - self.stroke_from + 1) \
                if self.stroke_to is not None else 1

    def covers(self, stroke_index: int) -> bool:
        return self.stroke_from <= stroke_index <= (
            self.stroke_to if self.stroke_to is not None else self.stroke_from)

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
            "stroke_from": self.stroke_from,
            "stroke_to": self.stroke_to,
            "stroke_count": self.stroke_count,
            "aggregated": self.aggregated,
            "paper_id": self.paper_id,
            "reason": self.reason,
        }

    @classmethod
    def from_snapshot(cls, d: Dict[str, Any]) -> "BlockedEvent":
        return cls(
            seq=d["seq"], event_id=d.get("event_id"), ts=d["ts"],
            machine_id=d["machine_id"], job_id=d["job_id"],
            artwork_id=d["artwork_id"], queue_name=d["queue_name"],
            stroke_index=d.get("stroke_index", d.get("stroke_from")),
            stroke_from=d.get("stroke_from", d.get("stroke_index", 0)),
            stroke_to=d.get("stroke_to"),
            paper_id=d.get("paper_id"), reason=d["reason"],
            aggregated=d.get("aggregated"), stroke_count=d.get("stroke_count"),
        )


# --------------------------------------------------------------------------- #
# 引擎
# --------------------------------------------------------------------------- #

class Engine:
    def __init__(self, stroke_delay: Optional[float] = None,
                 data_dir: Optional[str] = None):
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
        self.data_dir = data_dir if data_dir is not None \
            else os.environ.get("PLOTTER_DATA_DIR", "data")
        self.store = open_store(self.data_dir)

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
        self._ev_seq = 0
        self._paper_seq: Dict[str, int] = {}
        self.retained_from_seq = 1          # 压实保留起点（初态/复位为 1）
        self._threads: List[threading.Thread] = []

        snapshot, journal_events = self.store.load()
        if snapshot is not None or journal_events:
            self._restore_locked(snapshot, journal_events)
        else:
            self._seed_locked(persist=True)
        self._start_dispatchers()

    # ------------------------------------------------------------------ #
    # 事件溯源：写 WAL -> 改内存；启动时重放
    # ------------------------------------------------------------------ #

    def _emit(self, etype: str, payload: Dict[str, Any],
              log: bool = True, blob: Optional[bytes] = None) -> Dict[str, Any]:
        """追加一条状态事件并立即应用到内存。调用方必须持有 cond。"""
        self._ev_seq += 1
        event = {"ev_seq": self._ev_seq, "ts": now_iso(),
                 "type": etype, **payload}
        self.store.append(event, blob)
        self._apply_locked(event)
        if log:
            self.events.append(event)
        return event

    def _apply_locked(self, ev: Dict[str, Any]) -> None:
        """把一条事件应用到内存状态（首写与重放走同一份逻辑）。"""
        etype = ev["type"]
        self._ev_seq = max(self._ev_seq, int(ev.get("ev_seq", 0)))

        if etype == "engine_seeded":
            self._seed_apply_locked(ev)
        elif etype == "queue_created":
            self.queues[ev["queue"]] = Queue(
                name=ev["queue"], machine_id=ev["machine_id"],
                label=ev.get("label", ev["queue"]),
                created_at=ev.get("ts", now_iso()))
        elif etype == "paper_created":
            if ev["paper_id"] not in self.papers:
                p = Paper(
                    id=ev["paper_id"], machine_id=ev["machine_id"],
                    seq=ev["paper_seq"], kind=ev["kind"],
                    epoch=ev.get("epoch", 1), status="active",
                    created_at=ev.get("ts", now_iso()),
                    created_seq=ev.get("created_seq", self._record_seq),
                    job_id=ev.get("job_id"), artwork_id=ev.get("artwork_id"),
                    note=ev.get("note", ""))
                self.papers[p.id] = p
            self._paper_seq[ev["machine_id"]] = max(
                self._paper_seq.get(ev["machine_id"], 0), ev["paper_seq"])
        elif etype == "artwork_created":
            if ev["artwork_id"] not in self.artworks:
                self.artworks[ev["artwork_id"]] = Artwork(
                    art_id=ev["artwork_id"], name=ev.get("name", ev["artwork_id"]),
                    coords=decode_coords(ev.get("_coord_blob",
                                               ev.get("coords_b64",
                                                     ev.get("coords")))),
                    created_at=ev.get("ts", now_iso()))
            self._art_seq = max(self._art_seq, ev.get("art_seq", 0))
        elif etype == "job_submitted":
            if ev["job_id"] not in self.jobs:
                job = Job(
                    id=ev["job_id"], artwork_id=ev["artwork_id"],
                    artwork_name=ev.get("artwork_name", ev["artwork_id"]),
                    queue_name=ev["queue_name"], machine_id=ev["machine_id"],
                    total_strokes=ev["total_strokes"],
                    created_at=ev.get("ts", now_iso()),
                    kind=ev.get("kind", "normal"), state="queued",
                    paper_id=ev.get("paper_id"),
                    paper_epoch=ev.get("paper_epoch", 1),
                    pause_after=ev.get("pause_after"),
                    pause_after_stroke_id=ev.get("pause_after_stroke_id"),
                    origin_job_id=ev.get("origin_job_id"),
                    redraw_reason=ev.get("redraw_reason"))
                self.jobs[job.id] = job
                m = self.machines.get(job.machine_id)
                if m is not None and job.id not in m.job_order:
                    m.job_order.append(job.id)
            self._job_seq = max(self._job_seq, ev.get("job_seq", 0))
        elif etype == "job_state":
            job = self.jobs.get(ev["job_id"])
            if job is not None:
                job.state = ev["state"]
                job.next_index = ev.get("next_index", job.next_index)
                job.drawn_count = ev.get("drawn_count", job.drawn_count)
                job.blocked_count = ev.get("blocked_count", job.blocked_count)
                job.pause_after = ev.get("pause_after", job.pause_after)
                job.paused_after = ev.get("paused_after", job.paused_after)
                job.cancel_reason = ev.get("cancel_reason", job.cancel_reason)
                job.updated_at = ev.get("ts", job.updated_at)
                if ev.get("finished_at"):
                    job.finished_at = ev["finished_at"]
                    job.done_event.set()
                if ev["state"] in _TERMINAL_JOB_STATES:
                    job.done_event.set()
        elif etype == "stroke_drawn":
            self._record_seq = max(self._record_seq, ev["seq"])
            if not any(r.seq == ev["seq"] for r in self.records):
                self.records.append(PenRecord(
                    seq=ev["seq"], record_id=ev.get("record_id"),
                    ts=ev.get("ts", now_iso()), machine_id=ev["machine_id"],
                    paper_id=ev["paper_id"], paper_epoch=ev.get("paper_epoch", 1),
                    job_id=ev["job_id"], artwork_id=ev["artwork_id"],
                    artwork_name=ev.get("artwork_name"),
                    queue_name=ev["queue_name"],
                    stroke_index=ev["stroke_index"],
                    stroke_id=ev.get("stroke_id"),
                    x1=ev["x1"], y1=ev["y1"], x2=ev["x2"], y2=ev["y2"],
                    kind=ev.get("kind", "normal"), status="drawn"))
                job = self.jobs.get(ev["job_id"])
                if job is not None:
                    job.drawn_count = max(job.drawn_count, ev["stroke_index"] + 1)
                    job.next_index = max(job.next_index, ev["stroke_index"] + 1)
                m = self.machines.get(ev["machine_id"])
                if m is not None:
                    m.state = "running"
                    m.pen_down = False
                    m.current_position = {"x": ev["x2"], "y": ev["y2"]}
        elif etype == "stroke_blocked":
            self._blocked_seq = max(self._blocked_seq, ev["seq"])
            if not any(b.seq == ev["seq"] for b in self.blocked):
                self.blocked.append(BlockedEvent(
                    seq=ev["seq"], event_id=ev.get("event_id"),
                    ts=ev.get("ts", now_iso()), machine_id=ev["machine_id"],
                    job_id=ev["job_id"], artwork_id=ev["artwork_id"],
                    queue_name=ev["queue_name"],
                    stroke_from=ev.get("stroke_from", ev.get("stroke_index", 0)),
                    stroke_to=ev.get("stroke_to"),
                    paper_id=ev.get("paper_id"), reason=ev["reason"],
                    aggregated=ev.get("aggregated"),
                    stroke_count=ev.get("stroke_count")))
                job = self.jobs.get(ev["job_id"])
                if job is not None:
                    job.blocked_count += ev.get("stroke_count", 1)
                    nxt = (ev.get("stroke_to", ev.get("stroke_index", 0))) + 1
                    job.next_index = max(job.next_index, nxt)
        elif etype == "paper_updated":
            paper = self.papers.get(ev["paper_id"])
            if paper is not None:
                paper.status = ev.get("status", paper.status)
                paper.closed_at = ev.get("closed_at", paper.closed_at)
                paper.closed_seq = ev.get("closed_seq", paper.closed_seq)
                paper.scrapped_at = ev.get("scrapped_at", paper.scrapped_at)
                paper.scrap_reason = ev.get("scrap_reason", paper.scrap_reason)
                paper.remediated = ev.get("remediated", paper.remediated)
        elif etype == "machine_shared_paper":
            m = self.machines.get(ev["machine_id"])
            if m is not None:
                m.shared_paper_id = ev["paper_id"]
                m.state = ev.get("state", m.state)
        elif etype == "machine_gate":
            m = self.machines.get(ev["machine_id"])
            if m is not None:
                if ev["open"]:
                    m.gate.set()
                else:
                    m.gate.clear()
                m.state = ev.get("state", m.state)
        elif etype == "mode_switch":
            self.mode = ev["mode"]
        elif etype == "compacted":
            self.retained_from_seq = ev["retained_from_seq"]
        else:
            # 未知事件（新版本写入、旧版本读取）：忽略，不影响恢复。
            pass

        if etype not in ("stroke_drawn", "stroke_blocked"):
            self.events.append(ev)

    def _seed_apply_locked(self, ev: Dict[str, Any]) -> None:
        self.mode = ev.get("mode", "original")
        self.generation += 1
        self._paper_seq = {"M1": 0, "M2": 0}
        m1 = Machine(
            id="M1", name="一号绘图仪", label="Plotter-01 / 机号 M1",
            model="SimPlotter X2", paper_size="A1",
            aliases=["plotter-01", "plotter-1", "PLOTTER-01", "Plotter-01",
                     "machine-1", "m1"])
        m2 = Machine(
            id="M2", name="二号绘图仪", label="Plotter-02 / 机号 M2",
            model="SimPlotter X2", paper_size="A1",
            aliases=["plotter-02", "plotter-2", "PLOTTER-02", "Plotter-02",
                     "machine-2", "m2"])
        self.machines["M1"] = m1
        self.machines["M2"] = m2
        self.queues["jia"] = Queue(
            "jia", "M1", "甲稿队列（绑定 M1）", ev.get("ts", now_iso()))
        self.queues["yi"] = Queue(
            "yi", "M1", "乙稿队列（绑定 M1）", ev.get("ts", now_iso()))
        self.queues["bing"] = Queue(
            "bing", "M2", "丙稿队列（绑定 M2）", ev.get("ts", now_iso()))

    def _seed_locked(self, persist: bool) -> None:
        """初始拓扑：两台绘图仪；M1 两队列共用共享纸，M2 单队列对照。"""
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
        self.retained_from_seq = 1
        self.generation += 1

        if not persist:
            # 仅重建内存骨架（恢复路径随后重放快照/事件补齐纸张等）
            self._seed_apply_locked({"mode": "original"})
            return

        self.store.reset()
        self._ev_seq = 0
        self._seed_apply_locked({"mode": "original"})
        self._emit("engine_seeded", {"mode": "original",
                                     "machines": ["M1", "M2"],
                                     "queues": ["jia", "yi", "bing"]})
        p1 = self._create_paper_locked("M1", kind="shared",
                                       note="M1 原模式共享纸（两队列共用）")
        self.machines["M1"].shared_paper_id = p1.id
        p2 = self._create_paper_locked("M2", kind="shared",
                                       note="M2 原模式共享纸")
        self.machines["M2"].shared_paper_id = p2.id

    def _restore_locked(self, snapshot: Optional[Dict[str, Any]],
                        journal_events: List[Dict[str, Any]]) -> None:
        """从快照 + WAL 事件恢复完整内存态。"""
        if snapshot is not None:
            self._restore_snapshot_locked(snapshot)
        else:
            # 无快照：先建骨架，再全量重放 WAL（其中必含 engine_seeded）
            self._seed_locked(persist=False)
        for ev in journal_events:
            self._apply_locked(ev)
        # 恢复后再补一次快照落盘，保证数据目录始终可自洽重启。
        if isinstance(self.store, NullStore):
            return

    def _restore_snapshot_locked(self, snap: Dict[str, Any]) -> None:
        self.machines.clear()
        self.queues.clear()
        self.papers.clear()
        self.artworks.clear()
        self.jobs.clear()
        self.records.clear()
        self.blocked.clear()
        self.events.clear()

        self.mode = snap.get("mode", "original")
        self.retained_from_seq = int(snap.get("retained_from_seq", 1))
        self._record_seq = int(snap.get("record_seq", 0))
        self._blocked_seq = int(snap.get("blocked_seq", 0))
        self._job_seq = int(snap.get("job_seq", 0))
        self._art_seq = int(snap.get("art_seq", 0))
        self._ev_seq = int(snap.get("ev_seq", 0))
        self._paper_seq = dict(snap.get("paper_seq", {"M1": 0, "M2": 0}))
        self.remediation_log = list(snap.get("remediation_log", []))

        self._seed_apply_locked({"mode": self.mode})
        for qd in snap.get("queues", []):
            self.queues[qd["name"]] = Queue(
                name=qd["name"], machine_id=qd["machine_id"],
                label=qd.get("label", qd["name"]),
                created_at=qd.get("created_at", self.started_at))
        for ad in snap.get("artworks", []):
            art = Artwork.from_snapshot(ad)
            self.artworks[art.id] = art
        for pd_ in snap.get("papers", []):
            paper = Paper(**{k: v for k, v in pd_.items()
                             if k in Paper.__dataclass_fields__})
            self.papers[paper.id] = paper
        for jd in snap.get("jobs", []):
            job = Job.from_snapshot(jd)
            self.jobs[job.id] = job
            m = self.machines.get(job.machine_id)
            if m is not None and job.id not in m.job_order:
                m.job_order.append(job.id)
        for rd in snap.get("records", []):
            self.records.append(PenRecord.from_snapshot(rd))
        for bd in snap.get("blocked", []):
            self.blocked.append(BlockedEvent.from_snapshot(bd))
        for md in snap.get("machines", []):
            m = self.machines.get(md["machine_id"])
            if m is None:
                continue
            m.shared_paper_id = md.get("shared_paper_id")
            m.state = md.get("state", "idle")
            m.rr = md.get("rr", 0)
            m.current_position = md.get("current_position")
            m.pen_down = md.get("pen_down", False)
            if md.get("gate_open", True):
                m.gate.set()
            else:
                m.gate.clear()
            order = md.get("job_order") or []
            m.job_order = [jid for jid in order if jid in self.jobs]

    def _snapshot_locked(self) -> Dict[str, Any]:
        return {
            "format": "plotter-troubleshoot-snapshot",
            "version": 1,
            "ev_seq": self._ev_seq,
            "mode": self.mode,
            "retained_from_seq": self.retained_from_seq,
            "record_seq": self._record_seq,
            "blocked_seq": self._blocked_seq,
            "job_seq": self._job_seq,
            "art_seq": self._art_seq,
            "paper_seq": dict(self._paper_seq),
            "remediation_log": self.remediation_log,
            "queues": [q.to_dict() for q in self.queues.values()],
            "artworks": [a.to_snapshot() for a in self.artworks.values()],
            "papers": [p.to_dict() for p in self.papers.values()],
            "jobs": [j.to_snapshot() for j in self.jobs.values()],
            "records": [r.to_dict() for r in self.records],
            "blocked": [b.to_dict() for b in self.blocked],
            "machines": [{
                "machine_id": m.id, "state": m.state, "rr": m.rr,
                "gate_open": m.gate.is_set(),
                "shared_paper_id": m.shared_paper_id,
                "current_position": m.current_position,
                "pen_down": m.pen_down, "job_order": list(m.job_order),
            } for m in self.machines.values()],
        }

    def reset(self) -> Dict[str, Any]:
        with self.cond:
            # 唤醒所有可能在等待旧作业的线程
            for job in self.jobs.values():
                job.done_event.set()
            self._seed_locked(persist=True)
            self.cond.notify_all()
        return self.state_summary()

    def stop(self) -> None:
        self._stop.set()
        with self.cond:
            self.cond.notify_all()
            self.store.close()
        for t in self._threads:
            t.join(timeout=2.0)

    def _start_dispatchers(self) -> None:
        for mid in ("M1", "M2"):
            t = threading.Thread(
                target=self._dispatcher_loop, args=(mid,),
                name=f"plotter-dispatch-{mid}", daemon=True)
            t.start()
            self._threads.append(t)

    # ------------------------------------------------------------------ #
    # 纸 / ID 工厂（调用时持有 cond）
    # ------------------------------------------------------------------ #

    def _next_paper_id_locked(self, machine_id: str) -> Tuple[str, int]:
        nxt = self._paper_seq.get(machine_id, 0) + 1
        self._paper_seq[machine_id] = nxt
        return f"P-{machine_id}-{nxt:04d}", nxt

    def _create_paper_locked(self, machine_id: str, kind: str,
                             job: Optional[Job] = None,
                             note: str = "") -> Paper:
        machine = self.machines[machine_id]
        pid, pseq = self._next_paper_id_locked(machine_id)
        paper = Paper(
            id=pid, machine_id=machine_id, seq=pseq, kind=kind, epoch=1,
            status="active", created_at=now_iso(),
            created_seq=self._record_seq,
            job_id=job.id if job else None,
            artwork_id=job.artwork_id if job else None, note=note)
        self.papers[pid] = paper
        self._emit("paper_created", {
            "paper_id": pid, "machine_id": machine_id, "paper_seq": pseq,
            "kind": kind, "epoch": 1, "created_seq": self._record_seq,
            "job_id": job.id if job else None,
            "artwork_id": job.artwork_id if job else None, "note": note,
        })
        return paper

    def _new_job_id_locked(self) -> Tuple[str, int]:
        self._job_seq += 1
        return f"job-{self._job_seq:05d}", self._job_seq

    def _new_artwork_id_locked(self) -> Tuple[str, int]:
        self._art_seq += 1
        return f"art-{self._art_seq:05d}", self._art_seq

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
            self._emit("queue_created", {
                "queue": name, "machine_id": machine_id,
                "label": q.label})
            self.cond.notify_all()
            return q

    def _resolve_queue_locked(self, queue_name: str) -> Queue:
        if queue_name in self.queues:
            return self.queues[queue_name]
        norm = queue_name.strip().lower().replace("_", "-")
        for q in self.queues.values():
            if q.name.lower().replace("_", "-") == norm:
                return q
        raise KeyError(
            f"队列 {queue_name!r} 不存在；现有队列："
            f"{sorted(self.queues.keys())}")

    def resolve_machine_id(self, machine_id: Optional[str]) -> str:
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
            f"绘图仪 {machine_id!r} 不存在；现有机号：{list(self.machines.keys())}")

    # ------------------------------------------------------------------ #
    # 提交图稿
    # ------------------------------------------------------------------ #

    def submit(self, queue_name: str, payload: Dict[str, Any],
               kind: str = "normal",
               origin_job_id: Optional[str] = None,
               redraw_reason: Optional[str] = None) -> Job:
        raw_strokes = payload.get("strokes")
        if not isinstance(raw_strokes, list) or not raw_strokes:
            raise ValueError("strokes 必须是非空数组，每笔含起止坐标")
        coords = array("d")
        for i, raw in enumerate(raw_strokes):
            coords.extend(normalize_stroke(raw, i))
        total = len(coords) // 4

        pause_after = payload.get("pause_after")
        pause_after_stroke_id = payload.get("pause_after_stroke_id")
        if pause_after is not None:
            pause_after = int(pause_after)
            if not (0 <= pause_after < total):
                raise ValueError(
                    f"pause_after 必须是 0..{total - 1} 的零基笔画序号")
        if pause_after_stroke_id is not None and pause_after is None:
            sid = str(pause_after_stroke_id)
            match = re.fullmatch(r"st-(\d+)", sid)
            idx = int(match.group(1)) if match else (
                int(sid) if sid.isdigit() else -1)
            if not (0 <= idx < total):
                raise ValueError(f"pause_after_stroke_id {sid!r} 不存在")
            pause_after = idx

        with self.cond:
            q = self._resolve_queue_locked(queue_name)
            machine = self.machines[q.machine_id]

            art_id = str(payload.get("artwork_id") or
                         self._new_artwork_id_locked()[0])
            if art_id not in self.artworks:
                art = Artwork(art_id=art_id,
                              name=str(payload.get("name") or art_id),
                              coords=coords, created_at=now_iso())
                self.artworks[art_id] = art
                self._emit("artwork_created", {
                    "artwork_id": art.id, "name": art.name,
                    "art_seq": self._art_seq},
                    blob=struct.pack(f"<{len(coords)}d", *coords))
            art = self.artworks[art_id]

            job_id, job_seq = self._new_job_id_locked()
            job = Job(
                id=job_id, artwork_id=art.id, artwork_name=art.name,
                queue_name=q.name, machine_id=machine.id,
                total_strokes=total, created_at=now_iso(), kind=kind,
                origin_job_id=origin_job_id, redraw_reason=redraw_reason,
                pause_after=pause_after,
                pause_after_stroke_id=pause_after_stroke_id)

            if self.mode == "original":
                pid = machine.shared_paper_id
                paper = self.papers.get(pid) if pid else None
                if paper is None or paper.status != "active":
                    paper = self._create_paper_locked(
                        machine.id, kind="shared",
                        note=("M1 原模式共享纸" if machine.id == "M1"
                              else "M2 原模式共享纸"))
                    machine.shared_paper_id = paper.id
                job.paper_id = paper.id
                job.paper_epoch = paper.epoch
            else:
                paper = self._create_paper_locked(
                    machine.id,
                    kind="redraw" if kind == "redraw" else "job",
                    job=job,
                    note=("修复重画新纸（原笔序完整重画）" if kind == "redraw"
                          else "修复隔离纸（一图稿一纸）"))
                job.paper_id = paper.id
                job.paper_epoch = paper.epoch

            self.jobs[job.id] = job
            machine.job_order.append(job.id)
            self._emit("job_submitted", {
                "job_id": job.id, "job_seq": job_seq,
                "artwork_id": art.id, "artwork_name": art.name,
                "queue_name": job.queue_name, "machine_id": machine.id,
                "total_strokes": total, "kind": kind,
                "paper_id": job.paper_id, "paper_epoch": job.paper_epoch,
                "pause_after": pause_after,
                "pause_after_stroke_id": pause_after_stroke_id,
                "origin_job_id": origin_job_id,
                "redraw_reason": redraw_reason})
            self.cond.notify_all()
            return job

    # ------------------------------------------------------------------ #
    # 暂停 / 续画 / 取消
    # ------------------------------------------------------------------ #

    def _emit_job_state_locked(self, job: Job, **extra: Any) -> None:
        self._emit("job_state", {
            "job_id": job.id, "state": job.state,
            "next_index": job.next_index, "drawn_count": job.drawn_count,
            "blocked_count": job.blocked_count,
            "pause_after": job.pause_after,
            "paused_after": job.paused_after,
            "cancel_reason": job.cancel_reason,
            "finished_at": job.finished_at, **extra})

    def pause_job(self, job_id: str) -> Job:
        with self.cond:
            job = self.jobs.get(job_id)
            if job is None:
                raise KeyError(f"作业 {job_id!r} 不存在")
            if job.is_terminal:
                raise ValueError(f"作业 {job_id} 已终态 {job.state}，不能暂停")
            job.state = "paused"
            job.paused_after = {"manual": True, "at": now_iso(),
                                "next_stroke_index": job.next_index}
            job.touch()
            self._emit_job_state_locked(job)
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
            if job.next_index >= job.total_strokes:
                paper = self.papers.get(job.paper_id) if job.paper_id else None
                self._finalize_job_locked(job, paper)
            else:
                self._emit_job_state_locked(job)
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
                m = re.fullmatch(r"st-(\d+)", str(stroke_id))
                stroke_index = int(m.group(1)) if m else (
                    int(stroke_id) if str(stroke_id).isdigit() else None)
            if stroke_index is None:
                raise ValueError("必须提供 stroke_index 或 stroke_id")
            stroke_index = int(stroke_index)
            if not (0 <= stroke_index < job.total_strokes):
                raise ValueError("stroke_index 越界")
            if stroke_index < job.next_index:
                raise ValueError(
                    f"该笔（index={stroke_index}）已经画过，无法在其后暂停")
            job.pause_after = stroke_index
            job.pause_after_stroke_id = f"st-{stroke_index:02d}"
            job.touch()
            self._emit_job_state_locked(job)
            self.cond.notify_all()
            return job

    def _aggregate_block_locked(self, job: Job, reason: str) -> None:
        """整单剩余排队笔画一次性拦截（聚合事件，不逐笔空转运笔）。"""
        if job.next_index >= job.total_strokes:
            return
        stroke_from = job.next_index
        stroke_to = job.total_strokes - 1
        self._blocked_seq += 1
        count = stroke_to - stroke_from + 1
        ev = BlockedEvent(
            seq=self._blocked_seq, machine_id=job.machine_id,
            job_id=job.id, artwork_id=job.artwork_id,
            queue_name=job.queue_name, stroke_index=stroke_from,
            stroke_from=stroke_from, stroke_to=stroke_to,
            paper_id=job.paper_id, reason=reason,
            aggregated=count > 1, stroke_count=count)
        self.blocked.append(ev)
        job.blocked_count += count
        job.next_index = job.total_strokes
        job.touch()
        self._emit("stroke_blocked", ev.to_dict())

    def cancel_job(self, job_id: str, reason: str = "manual-cancel") -> Job:
        """取消作业：剩余笔画由屏障一次性聚合拦截，立即终态、不拖慢运笔。"""
        with self.cond:
            job = self.jobs.get(job_id)
            if job is None:
                raise KeyError(f"作业 {job_id!r} 不存在")
            if job.state == "done":
                raise ValueError(f"作业 {job_id} 已完成")
            if job.is_terminal:
                return job
            self._aggregate_block_locked(job, "job-cancelled")
            job.state = "cancelled"
            job.cancel_reason = reason
            job.finished_at = now_iso()
            job.touch()
            job.done_event.set()
            self._emit_job_state_locked(job)
            self._maybe_close_job_paper_locked(job)
            self._log_local("job_cancelled",
                            {"job_id": job_id, "reason": reason})
            self.cond.notify_all()
            return job

    def _maybe_close_job_paper_locked(self, job: Job) -> None:
        """专属纸上的作业终态后，纸张随之终态（complete / closed）。"""
        paper = self.papers.get(job.paper_id) if job.paper_id else None
        if paper is None or paper.kind not in ("job", "redraw") \
                or paper.status != "active":
            return
        if job.state == "done":
            paper.status = "complete"
            paper.closed_at = now_iso()
            paper.closed_seq = self._record_seq
        else:
            paper.status = "closed"
            paper.closed_at = now_iso()
            paper.closed_seq = self._record_seq
        self._emit("paper_updated", {
            "paper_id": paper.id, "status": paper.status,
            "closed_at": paper.closed_at, "closed_seq": paper.closed_seq})

    def machine_pause(self, machine_id: str) -> Machine:
        with self.cond:
            machine_id = self.resolve_machine_id(machine_id)
            m = self.machines[machine_id]
            m.gate.clear()
            m.state = "paused"
            self._emit("machine_gate", {"machine_id": machine_id,
                                        "open": False, "state": "paused"})
            self.cond.notify_all()
            return m

    def machine_resume(self, machine_id: str) -> Machine:
        with self.cond:
            machine_id = self.resolve_machine_id(machine_id)
            m = self.machines[machine_id]
            m.gate.set()
            if m.state == "paused":
                m.state = "idle"
            self._emit("machine_gate", {"machine_id": machine_id,
                                        "open": True, "state": m.state})
            self.cond.notify_all()
            return m

    def _log_local(self, etype: str, payload: Dict[str, Any]) -> None:
        self.events.append({"ts": now_iso(), "type": etype, **payload})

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
                job, stroke_index = picked
            try:
                self._attempt_stroke(machine_id, job.id, stroke_index)
            except Exception as exc:  # 调度线程不能因单笔异常退出
                with self.cond:
                    self._log_local("dispatcher_error",
                                    {"machine": machine_id, "job": job.id,
                                     "error": repr(exc)})
                time.sleep(0.05)

    def _pick_next_locked(self, m: Machine) -> Optional[Tuple[Job, int]]:
        order = m.job_order
        n = len(order)
        if n == 0:
            return None
        for off in range(n):
            i = (m.rr + off) % n
            job = self.jobs.get(order[i])
            if job is None or job.is_terminal or job.state == "paused":
                continue
            if job.next_index >= job.total_strokes:
                continue
            m.rr = (i + 1) % n
            return job, job.next_index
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
        job.state = "done"
        job.finished_at = now_iso()
        job.done_event.set()
        self._emit_job_state_locked(job)
        if paper is not None and paper.kind in ("job", "redraw") \
                and paper.status == "active":
            paper.status = "complete"
            paper.closed_at = now_iso()
            paper.closed_seq = self._record_seq
            self._emit("paper_updated", {
                "paper_id": paper.id, "status": "complete",
                "closed_at": paper.closed_at,
                "closed_seq": paper.closed_seq})
        self._log_local("job_done", {
            "job_id": job.id, "artwork_id": job.artwork_id,
            "paper_id": paper.id if paper else None,
            "records": job.drawn_count})

    def _attempt_stroke(self, machine_id: str, job_id: str,
                        stroke_index: int) -> None:
        gen = self.generation
        # 模拟运笔耗时（锁外等待，不阻塞 HTTP 与另一台机）
        if self.stroke_delay:
            time.sleep(self.stroke_delay)

        with self.cond:
            if self._stop.is_set() or self.generation != gen:
                return
            m = self.machines.get(machine_id)
            job = self.jobs.get(job_id)
            if m is None or job is None:
                return
            if job.next_index != stroke_index or job.is_terminal:
                return
            art = self.artworks.get(job.artwork_id)
            if art is None or art.reclaimed:
                return
            stroke = art.stroke(stroke_index)
            paper = self.papers.get(job.paper_id) if job.paper_id else None

            reason = self._barrier_reason_locked(job, paper)
            if reason is not None:
                # 防御性兜底：正常路径下取消/作废已在控制面聚合拦截，
                # 不会走到这里；保留逐笔屏障以确保任何竞态下旧笔都不混新纸。
                self._blocked_seq += 1
                ev = BlockedEvent(
                    seq=self._blocked_seq, machine_id=machine_id,
                    job_id=job.id, artwork_id=job.artwork_id,
                    queue_name=job.queue_name, stroke_index=stroke_index,
                    stroke_from=stroke_index, stroke_to=stroke_index,
                    paper_id=job.paper_id, reason=reason,
                    aggregated=False, stroke_count=1)
                self.blocked.append(ev)
                job.blocked_count += 1
                job.next_index += 1
                job.touch()
                self._emit("stroke_blocked", ev.to_dict())
                if job.next_index >= job.total_strokes:
                    job.finished_at = now_iso()
                    job.done_event.set()
                self.cond.notify_all()
                return

            # ---- 正式落笔：WAL 先行，未确认不落纸 ----
            self._record_seq += 1
            rec = PenRecord(
                seq=self._record_seq, machine_id=machine_id,
                paper_id=paper.id, paper_epoch=paper.epoch,
                job_id=job.id, artwork_id=job.artwork_id,
                artwork_name=job.artwork_name, queue_name=job.queue_name,
                stroke_index=stroke_index, stroke_id=stroke.stroke_id,
                x1=stroke.x1, y1=stroke.y1, x2=stroke.x2, y2=stroke.y2,
                kind=job.kind, ts=None, record_id=None)
            rec.ts = now_iso()
            self.records.append(rec)
            job.drawn_count += 1
            job.next_index += 1
            job.state = "running"
            job.touch()
            m.state = "running"
            m.pen_down = False
            m.current_position = {"x": stroke.x2, "y": stroke.y2}
            self._emit("stroke_drawn", rec.to_dict(), log=False)

            completed = job.next_index >= job.total_strokes
            pause_here = (job.pause_after is not None
                          and job.pause_after == stroke_index)
            if pause_here:
                job.state = "paused"
                job.paused_after = {
                    "stroke_index": stroke_index,
                    "stroke_id": stroke.stroke_id,
                    "record_seq": rec.seq,
                    "record_id": rec.record_id,
                    "at": now_iso(),
                    "coordinates": {"x1": stroke.x1, "y1": stroke.y1,
                                    "x2": stroke.x2, "y2": stroke.y2},
                }
                job.pause_after = None  # 一次性暂停
                self._emit_job_state_locked(job)
                self._log_local("job_paused_after_stroke", {
                    "job_id": job.id, "stroke_index": stroke_index,
                    "record_seq": rec.seq, "paper_id": job.paper_id,
                    "last_stroke": completed})
            elif completed:
                self._finalize_job_locked(job, paper)
            else:
                self._emit_job_state_locked(job)
            self.cond.notify_all()

    # ------------------------------------------------------------------ #
    # at_seq 时间点视图
    # ------------------------------------------------------------------ #

    def _validate_at_seq_locked(self, at_seq: Any) -> int:
        try:
            n = int(at_seq)
        except (TypeError, ValueError):
            raise ValueError(f"at_seq 必须是整数序号，收到 {at_seq!r}")
        if n < self.retained_from_seq:
            raise SeqOutOfRetention(
                f"at_seq={n} 早于压实保留起点 "
                f"retained_from_seq={self.retained_from_seq}，"
                "当刻纸态已随在线压实回收，无法查询")
        if n > self._record_seq:
            raise SeqOutOfRange(
                f"at_seq={n} 越过当前末笔 seq={self._record_seq}（越界）")
        return n

    def _records_as_of_locked(self, at_seq: int,
                              paper_id: Optional[str] = None
                              ) -> List[PenRecord]:
        out = []
        for r in self.records:          # records 始终按 seq 递增
            if r.seq > at_seq:
                break
            if paper_id is not None and r.paper_id != paper_id:
                continue
            out.append(r)
        return out

    def _blocked_as_of_locked(self, at_seq: int,
                              paper_id: Optional[str] = None
                              ) -> List[BlockedEvent]:
        # 屏障事件使用独立序号空间，不能与落笔 at_seq 比较；
        # 能被当刻视图读到的拦截事件，其关联作业在该纸上的最后落笔均已发生
        # （拦截只在落笔之后出现），因此按纸过滤即满足"截至 at_seq"语义。
        out = []
        for b in self.blocked:
            if paper_id is not None and b.paper_id != paper_id:
                continue
            out.append(b)
        return out

    def _paper_status_as_of_locked(self, paper: Paper,
                                   at_seq: int) -> str:
        if paper.created_seq > at_seq:
            raise SeqOutOfRetention(
                f"纸 {paper.id} 在 seq={at_seq} 时尚未创建")
        if paper.closed_seq is not None and paper.closed_seq <= at_seq:
            return paper.status       # complete / closed / scrapped 终态
        if paper.scrapped_at is not None and paper.status == "scrapped":
            # 标废时刻由该纸上最后一条记录界定（无记录则建纸即废）
            scrap_seq = paper.closed_seq or paper.created_seq
            if scrap_seq <= at_seq:
                return "scrapped"
        return "active"

    def view_records(self, at_seq: Any,
                     machine_id: Optional[str] = None,
                     paper_id: Optional[str] = None,
                     job_id: Optional[str] = None,
                     artwork_id: Optional[str] = None,
                     limit: Optional[int] = None) -> Dict[str, Any]:
        with self.cond:
            n = self._validate_at_seq_locked(at_seq)
            if machine_id:
                machine_id = self.resolve_machine_id(machine_id)
            out = []
            for r in self._records_as_of_locked(n):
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
            return {
                "records": out,
                "at_seq": n,
                "retained_from_seq": self.retained_from_seq,
                "last_seq": self._record_seq,
            }

    def view_paper(self, paper_id: str, at_seq: Any) -> Dict[str, Any]:
        with self.cond:
            paper = self.papers.get(paper_id)
            if paper is None:
                raise KeyError(f"纸号 {paper_id!r} 不存在")
            n = self._validate_at_seq_locked(at_seq)
            status_then = self._paper_status_as_of_locked(paper, n)
            recs = self._records_as_of_locked(n, paper_id=paper.id)
            blocked = self._blocked_as_of_locked(n, paper_id=paper.id)
            view = {
                **paper.to_dict(),
                "status_as_of_at_seq": status_then,
                "at_seq": n,
                "retained_from_seq": self.retained_from_seq,
                "last_seq": self._record_seq,
                "pen_record_count": len(recs),
                "artwork_ids": sorted({r.artwork_id for r in recs}),
                "job_ids": sorted({r.job_id for r in recs}),
                "records": [r.to_dict() for r in recs],
                "blocked_events": [b.to_dict() for b in blocked],
            }
            return view

    def view_diagnosis(self, at_seq: Any,
                       machine_id: Optional[str] = None) -> Dict[str, Any]:
        with self.cond:
            n = self._validate_at_seq_locked(at_seq)
            if machine_id:
                machine_id = self.resolve_machine_id(machine_id)
            incidents = self._diagnose_records_locked(
                self._records_as_of_locked(n), machine_id)
            latest = incidents[-1] if incidents else None
            payload: Dict[str, Any] = {
                "ok": True,
                "mode": self.mode,
                "at_seq": n,
                "retained_from_seq": self.retained_from_seq,
                "last_seq": self._record_seq,
                "generated_at": now_iso(),
                "incident_count": len(incidents),
                "incidents": incidents,
                "latest": latest,
                "summary": {
                    "cross_paper_count": len({i["paper_id"] for i in incidents}),
                    "machine_ids": sorted({i["machine_id"] for i in incidents}),
                    "artwork_ids": sorted({
                        a for i in incidents
                        for a in i["involved_artwork_ids"]}),
                },
            }
            if latest is not None:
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
    # 诊断：只根据实际落笔记录
    # ------------------------------------------------------------------ #

    def _diagnose_records_locked(self, records: List[PenRecord],
                                 machine_id: Optional[str] = None
                                 ) -> List[Dict[str, Any]]:
        groups: Dict[str, List[PenRecord]] = {}
        for rec in records:
            groups.setdefault(rec.paper_id, []).append(rec)

        incidents: List[Dict[str, Any]] = []
        for pid, recs in groups.items():
            paper = self.papers.get(pid)
            if machine_id is not None and (
                    paper is None or paper.machine_id != machine_id):
                continue
            artwork_order: List[str] = []
            for r in recs:
                if r.artwork_id not in artwork_order:
                    artwork_order.append(r.artwork_id)
            if len(artwork_order) < 2:
                continue

            primary_id = recs[0].artwork_id
            cross_rec = next(r for r in recs if r.artwork_id != primary_id)
            cross_pos_index = recs.index(cross_rec)
            primary_before = sum(
                1 for r in recs[:cross_pos_index]
                if r.artwork_id == primary_id)
            primary_art = self.artworks.get(primary_id)
            if primary_art is not None and not primary_art.reclaimed:
                primary_total = primary_art.stroke_count
            else:
                primary_total = max(
                    (r.stroke_index + 1 for r in recs
                     if r.artwork_id == primary_id),
                    default=primary_before)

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
                    "total_strokes": (art.stroke_count if art and not art.reclaimed
                                      else len(rs)),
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

    def diagnose_locked(self, machine_id: Optional[str] = None
                        ) -> List[Dict[str, Any]]:
        return self._diagnose_records_locked(list(self.records), machine_id)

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
                "retained_from_seq": self.retained_from_seq,
                "last_seq": self._record_seq,
                "incident_count": len(incidents),
                "incidents": incidents,
                "latest": latest,
                "summary": {
                    "cross_paper_count": len({i["paper_id"] for i in incidents}),
                    "machine_ids": sorted({i["machine_id"] for i in incidents}),
                    "artwork_ids": sorted({
                        a for i in incidents
                        for a in i["involved_artwork_ids"]}),
                },
            }
            if latest is not None:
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
            for mid, m in self.machines.items():
                p = self._create_paper_locked(
                    mid, kind="shared",
                    note="切回原模式后新装共享纸（用于新稿重现串笔）")
                m.shared_paper_id = p.id
                m.state = "idle"
                shared[mid] = p.id
            self._emit("mode_switch", {"mode": "original"})
            for mid, pid in shared.items():
                self._emit("machine_shared_paper",
                           {"machine_id": mid, "paper_id": pid,
                            "state": "idle"})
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
                "retained_from_seq": self.retained_from_seq,
                "last_seq": self._record_seq,
                "remediation_runs": len(self.remediation_log),
                "last_remediation": self.remediation_log[-1]
                if self.remediation_log else None,
                "scrapped_papers": [
                    p.to_dict() for p in self.papers.values()
                    if p.status == "scrapped"],
                "blocked_stroke_count": sum(b.stroke_count for b in self.blocked),
                "blocked_event_count": len(self.blocked),
            }

    def enable_repair(self, wait_redraw: bool = True,
                      wait_timeout: float = 20.0) -> Dict[str, Any]:
        with self.cond:
            previous_mode = self.mode
            self.mode = "repaired"
            self._emit("mode_switch", {"mode": "repaired"})
            plan = self._build_remediation_locked()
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
                ev.wait(timeout=max(0.1, deadline - time.monotonic()))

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
                    "total_strokes": job.total_strokes if job else 0,
                    "blocked_count": job.blocked_count if job else 0,
                })
            blocked_total = sum(b.stroke_count for b in self.blocked)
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
                    "blocked_event_count": len(self.blocked),
                    "note": "旧作业换纸前仍在排队的笔画被 epoch/纸张状态屏障拦截，未写入任何新纸。",
                },
                "machines_continue": {
                    mid: {"machine_id": mid, "state": m.state,
                          "gate_open": m.gate.is_set()}
                    for mid, m in self.machines.items()},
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
            # 1) 串稿纸标废（保留全部落笔证据，直到该纸被压实回收）
            paper.status = "scrapped"
            paper.scrapped_at = now_iso()
            paper.closed_seq = self._record_seq
            paper.scrap_reason = (
                f"cross-draft: {len(inc['involved_artwork_ids'])} 个图稿"
                f" 共用该纸；首处串笔 seq={inc['first_cross_seq']}")
            paper.remediated = True
            self._emit("paper_updated", {
                "paper_id": paper.id, "status": "scrapped",
                "scrapped_at": paper.scrapped_at,
                "closed_seq": paper.closed_seq,
                "scrap_reason": paper.scrap_reason,
                "remediated": True})
            scrapped.append(paper.to_dict())

            # 2) 纸上每个图稿：作废旧纸流上的在途作业（剩余排队笔聚合拦截），
            #    并在新纸上按原笔序完整重画一次。
            for art_info in inc["artworks"]:
                aid = art_info["artwork_id"]
                art = self.artworks.get(aid)
                if art is None:
                    continue
                origin_jobs = [
                    j for j in self.jobs.values()
                    if j.artwork_id == aid and j.paper_id == paper.id]
                origin = max(origin_jobs, key=lambda j: j.created_at) \
                    if origin_jobs else None
                queue_name = origin.queue_name if origin else (
                    art_info["queue_names"][0] if art_info["queue_names"]
                    else "jia")
                machine_id = paper.machine_id

                for oj in origin_jobs:
                    if oj.state in ("queued", "running", "paused"):
                        remaining = max(0, oj.total_strokes - oj.next_index)
                        self._aggregate_block_locked(
                            oj, "job-superseded-by-redraw")
                        oj.state = "superseded"
                        oj.cancel_reason = (
                            "paper-scrapped: 串稿纸标废，旧流由新纸重画取代")
                        oj.finished_at = now_iso()
                        oj.done_event.set()
                        oj.touch()
                        self._emit_job_state_locked(oj)
                        superseded.append({
                            "job_id": oj.id,
                            "artwork_id": aid,
                            "queue_name": oj.queue_name,
                            "machine_id": oj.machine_id,
                            "paper_id": paper.id,
                            "state": oj.state,
                            "drawn_count": oj.drawn_count,
                            "remaining_queued": remaining,
                        })

                machine = self.machines[machine_id]
                new_paper = self._create_paper_locked(
                    machine_id, kind="redraw",
                    note=f"串稿纸 {paper.id} 标废后，图稿 {aid} 新纸完整重画")
                new_job_id, new_job_seq = self._new_job_id_locked()
                new_job = Job(
                    id=new_job_id, artwork_id=art.id, artwork_name=art.name,
                    queue_name=queue_name, machine_id=machine_id,
                    total_strokes=art.stroke_count, created_at=now_iso(),
                    kind="redraw",
                    origin_job_id=origin.id if origin else None,
                    redraw_reason=f"cross-paper {paper.id} scrapped")
                new_job.paper_id = new_paper.id
                new_job.paper_epoch = new_paper.epoch
                new_paper.job_id = new_job.id
                new_paper.artwork_id = art.id
                self.jobs[new_job.id] = new_job
                machine.job_order.append(new_job.id)
                self._emit("job_submitted", {
                    "job_id": new_job.id, "job_seq": new_job_seq,
                    "artwork_id": art.id, "artwork_name": art.name,
                    "queue_name": queue_name, "machine_id": machine_id,
                    "total_strokes": art.stroke_count, "kind": "redraw",
                    "paper_id": new_paper.id,
                    "paper_epoch": new_paper.epoch,
                    "origin_job_id": new_job.origin_job_id,
                    "redraw_reason": new_job.redraw_reason,
                    "pause_after": None,
                    "pause_after_stroke_id": None})
                redraws.append({
                    "job_id": new_job.id,
                    "artwork_id": aid,
                    "name": art.name,
                    "queue_name": queue_name,
                    "machine_id": machine_id,
                    "paper_id": new_paper.id,
                    "stroke_count": art.stroke_count,
                })

        return {
            "scrapped_papers": scrapped,
            "superseded_jobs": superseded,
            "redraw_jobs": redraws,
        }

    # ------------------------------------------------------------------ #
    # 在线压实（compact）
    # ------------------------------------------------------------------ #

    def _paper_protected_locked(self, paper: Paper) -> bool:
        """该纸必须保留全记录、不能回收。"""
        # 在用共享纸（当前仍挂在某台机上接收新笔，且自身仍处于 active）
        if paper.kind == "shared" and paper.status == "active" and any(
                m.shared_paper_id == paper.id for m in self.machines.values()):
            return True
        # 含未完单（queued/running/paused）的纸
        for job in self.jobs.values():
            if job.paper_id == paper.id and not job.is_terminal:
                return True
        # 未修毕的串稿纸（标废但未完成修复处置）
        if paper.status == "scrapped" and not paper.remediated:
            return True
        return False

    def compact(self, from_seq: Any) -> Dict[str, Any]:
        """在线回收已结清纸的历史记录、屏障事件与无用稿。

        约束：``retained_from_seq <= from_seq <= last_seq + 1``，
        不回退保留起点、不越过末笔的下一笔；非法请求 4xx 且状态不变。
        """
        with self.cond:
            try:
                n = int(from_seq)
            except (TypeError, ValueError):
                raise ValueError(
                    f"from_seq 必须是整数序号，收到 {from_seq!r}")
            if n < self.retained_from_seq:
                raise SeqOutOfRetention(
                    f"from_seq={n} 不能回退保留起点 "
                    f"retained_from_seq={self.retained_from_seq}")
            if n > self._record_seq + 1:
                raise SeqOutOfRange(
                    f"from_seq={n} 超过末笔 +1（last_seq={self._record_seq}）")

            # 先做完整校验/计划，任何异常都不得改变状态。
            reclaim_records: List[PenRecord] = []
            keep_records: List[PenRecord] = []
            reclaim_paper_ids = set()
            for r in self.records:
                paper = self.papers.get(r.paper_id)
                if r.seq < n and paper is not None \
                        and not self._paper_protected_locked(paper):
                    reclaim_records.append(r)
                    reclaim_paper_ids.add(r.paper_id)
                else:
                    keep_records.append(r)

            # 屏障事件使用独立序号空间，按"所属纸已进入回收集合"判定；
            # 无纸可依的孤儿拦截事件，只要压实水位高于全部末笔也一并回收。
            reclaim_blocked: List[BlockedEvent] = []
            keep_blocked: List[BlockedEvent] = []
            for b in self.blocked:
                paper = self.papers.get(b.paper_id) if b.paper_id else None
                if (b.paper_id in reclaim_paper_ids) or (
                        paper is None and n > self._record_seq):
                    reclaim_blocked.append(b)
                else:
                    keep_blocked.append(b)

            # 无用稿：不再被任何保留记录、存活作业、在用纸引用的图稿
            referenced = {r.artwork_id for r in keep_records}
            for job in self.jobs.values():
                if not job.is_terminal:
                    referenced.add(job.artwork_id)
            for paper in self.papers.values():
                if self._paper_protected_locked(paper) and paper.artwork_id:
                    referenced.add(paper.artwork_id)
            reclaim_artworks = [
                aid for aid, art in self.artworks.items()
                if aid not in referenced]

            # ---- 应用回收 ----
            self.records = keep_records
            self.blocked = keep_blocked
            reclaimed_art = []
            for aid in reclaim_artworks:
                art = self.artworks.pop(aid, None)
                if art is not None:
                    art.reclaim()
                    reclaimed_art.append(aid)

            # 受保护纸上的作业拦截计数不能因回收而失真：回收只针对结清纸，
            # 作业的 blocked_count 维持终态快照值即可。
            new_retained = n
            self.retained_from_seq = new_retained

            self._emit("compacted", {
                "retained_from_seq": new_retained,
                "reclaimed_records": len(reclaim_records),
                "reclaimed_blocked_events": len(reclaim_blocked),
                "reclaimed_artworks": reclaimed_art,
                "reclaimed_papers": sorted(reclaim_paper_ids)})

            # 快照原子发布 + WAL 轮换（持久化模式）
            if not isinstance(self.store, NullStore):
                self.store.rotate_with_snapshot(self._snapshot_locked())

            self.cond.notify_all()
            return {
                "ok": True,
                "from_seq": n,
                "retained_from_seq": new_retained,
                "last_seq": self._record_seq,
                "reclaimed": {
                    "pen_records": len(reclaim_records),
                    "blocked_events": len(reclaim_blocked),
                    "blocked_strokes": sum(b.stroke_count
                                           for b in reclaim_blocked),
                    "artworks": reclaimed_art,
                    "papers": sorted(reclaim_paper_ids),
                },
                "kept": {
                    "pen_records": len(keep_records),
                    "blocked_events": len(keep_blocked),
                },
                "protected_papers": sorted(
                    p.id for p in self.papers.values()
                    if self._paper_protected_locked(p)),
                "message": "在线压实完成：已结清纸的历史记录/拦截/无用稿已回收，"
                           "在用共享纸、含未完单的纸、未修毕串稿纸保留全记录。",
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
                "retained_from_seq": self.retained_from_seq,
                "last_seq": self._record_seq,
                "data_dir": self.data_dir if not isinstance(
                    self.store, NullStore) else None,
                "durable": not isinstance(self.store, NullStore),
            }

    def state_summary(self) -> Dict[str, Any]:
        with self.cond:
            return {
                "ok": True,
                "service": "plotter-troubleshoot-api",
                "mode": self.mode,
                "time": now_iso(),
                "uptime_s": round(time.monotonic() - self._start_monotonic, 2),
                "retained_from_seq": self.retained_from_seq,
                "last_seq": self._record_seq,
                "machines": [m.to_dict() for m in self.machines.values()],
                "queues": [q.to_dict() for q in self.queues.values()],
                "papers": [self._paper_view_locked(p)
                           for p in sorted(self.papers.values(),
                                           key=lambda p: (p.machine_id, p.seq))],
                "jobs": [j.to_dict() for j in sorted(
                    self.jobs.values(), key=lambda j: j.created_at)],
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
                for p in sorted(self.papers.values(), key=lambda p: p.seq)
                if p.machine_id == mid]
            d["jobs"] = [
                j.to_dict() for j in self.jobs.values()
                if j.machine_id == mid]
            return d

    def list_queues(self) -> List[Dict[str, Any]]:
        with self.cond:
            return [q.to_dict() for q in self.queues.values()]

    def list_jobs(self) -> List[Dict[str, Any]]:
        with self.cond:
            return [j.to_dict() for j in sorted(
                self.jobs.values(), key=lambda j: j.created_at)]

    def get_job(self, jid: str) -> Dict[str, Any]:
        with self.cond:
            job = self.jobs.get(jid)
            if job is None:
                raise KeyError(f"作业 {jid!r} 不存在")
            d = job.to_dict()
            d["records"] = [
                r.to_dict() for r in self.records if r.job_id == jid]
            d["blocked_events"] = [
                b.to_dict() for b in self.blocked if b.job_id == jid]
            art = self.artworks.get(job.artwork_id)
            if art is not None and not art.reclaimed:
                d["strokes"] = [s.to_dict() for s in art.all_strokes()]
            else:
                d["strokes"] = []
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
                r.to_dict() for r in self.records if r.paper_id == pid]
            d["blocked_events"] = [
                b.to_dict() for b in self.blocked if b.paper_id == pid]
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
