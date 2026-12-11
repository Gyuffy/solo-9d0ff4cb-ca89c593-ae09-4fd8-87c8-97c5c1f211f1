"""崩溃安全的本地持久化：仅追加 WAL 帧日志 + 压实快照（Python 标准库）。

磁盘布局（数据目录，默认 ``./data``）::

    snapshot.json   # 最近一次压实（compact）/复位产生的完整状态快照（原子替换）
    journal.wal     # 快照之后的全部状态变更事件，帧式追加、逐条 fsync

支持两种帧（均以 MAGIC 区分）：

* 普通帧 ``PLO1``：``MAGIC(4) | len(4) | JSON payload | sha256(payload)(32)``
* 带坐标块帧 ``PLO2``：``MAGIC(4) | json_len(4) | blob_len(4)
  | JSON payload | 二进制 double 坐标块 | sha256(json||blob)(32)``

  坐标块以 :mod:`struct` 小端 double 直接打包，逐段写入文件，
  万笔图稿提交时不产生 base64 / 大 JSON 字符串之类的等大临时对象，
  把长跑撤单场景的峰值 RSS 压到预算内。

强杀 / 掉电 / 半写后：

* 已完整落盘并 fsync 的帧一定可重放（"已确认改动"）；
* 末尾被截断或校验失败的帧一律视为"未确认"并丢弃，重启状态不受其影响；
* 快照通过同目录临时文件 + ``os.replace`` 原子发布，要么读到旧快照要么读到新快照，
  绝不会读到半写快照；
* 快照带 ``ev_seq`` 高水位，重放 WAL 时只应用序号更高的事件，
  因此"快照已发布、旧 WAL 尚未轮换"的崩溃窗口也不会重复应用事件。
"""

from __future__ import annotations

import hashlib
import json
import os
import struct
from typing import Any, Dict, List, Optional, Tuple

MAGIC_JSON = b"PLO1"
MAGIC_BLOB = b"PLO2"
HEADER_JSON = struct.Struct(">4sI")
HEADER_BLOB = struct.Struct(">4sII")
FOOTER = 32                             # sha256 摘要长度
SNAPSHOT_NAME = "snapshot.json"
JOURNAL_NAME = "journal.wal"


class NullStore:
    """内存模式（``data_dir=None``）：所有持久化操作均为空操作。"""

    dir = None

    def append(self, event: Dict[str, Any], blob: Optional[bytes] = None) -> None:
        return None

    def load(self) -> Tuple[Optional[Dict[str, Any]], List[Dict[str, Any]]]:
        return None, []

    def rotate_with_snapshot(self, snapshot: Dict[str, Any]) -> None:
        return None

    def reset(self) -> None:
        return None

    def close(self) -> None:
        return None


class Persistence:
    def __init__(self, data_dir: str):
        self.dir = os.path.abspath(data_dir)
        os.makedirs(self.dir, exist_ok=True)
        self.snap_path = os.path.join(self.dir, SNAPSHOT_NAME)
        self.wal_path = os.path.join(self.dir, JOURNAL_NAME)
        self._closed = False
        self._fh = open(self.wal_path, "ab")
        # 显式保证零事件时 WAL 文件也已存在（"ab" 不写入不会创建目录项的场景）
        if not os.path.exists(self.wal_path):
            open(self.wal_path, "ab").close()

    # ------------------------------------------------------------------ #
    # 追加写
    # ------------------------------------------------------------------ #

    def append(self, event: Dict[str, Any],
               blob: Optional[bytes] = None) -> None:
        """把一个状态变更事件作为单帧追加并 fsync（调用方持有引擎锁）。

        ``blob`` 为可选的不透明二进制块（打包后的 double 坐标），
        与 JSON 载荷分段落盘，避免大载荷在内存里反复拼接。
        """
        payload = json.dumps(event, ensure_ascii=False,
                             separators=(",", ":")).encode("utf-8")
        if blob is None:
            self._fh.write(HEADER_JSON.pack(MAGIC_JSON, len(payload)))
            self._fh.write(payload)
            self._fh.write(hashlib.sha256(payload).digest())
        else:
            self._fh.write(HEADER_BLOB.pack(
                MAGIC_BLOB, len(payload), len(blob)))
            self._fh.write(payload)
            self._fh.write(blob)
            self._fh.write(hashlib.sha256(payload + blob).digest())
        self._fh.flush()
        os.fsync(self._fh.fileno())

    # ------------------------------------------------------------------ #
    # 读取 / 重放
    # ------------------------------------------------------------------ #

    @staticmethod
    def _resync(blob_all: bytes, pos: int) -> int:
        """从损坏点之后扫描下一个合法 MAGIC，找不到返回 -1。"""
        nxt_json = blob_all.find(MAGIC_JSON, pos + 1)
        nxt_blob = blob_all.find(MAGIC_BLOB, pos + 1)
        candidates = [x for x in (nxt_json, nxt_blob) if x >= 0]
        return min(candidates) if candidates else -1

    @staticmethod
    def _read_frames(path: str) -> Tuple[List[Dict[str, Any]], int]:
        """读取全部完整帧；返回 (事件列表, 被丢弃的损坏/截断字节数)。

        容错策略：

        * 帧头 / 帧体被截断（半写）发生在文件末尾 -> 丢弃尾部残余字节；
        * 校验失败但后面仍有合法 MAGIC -> 跳过损坏段，重新同步继续重放；
        * 校验失败且后面再无合法帧 -> 视为末尾半写，丢弃残余。
        """
        try:
            with open(path, "rb") as fh:
                blob_all = fh.read()
        except FileNotFoundError:
            return [], 0
        events: List[Dict[str, Any]] = []
        discarded = 0
        pos = 0
        n = len(blob_all)
        while pos < n:
            magic = blob_all[pos:pos + 4]
            if magic == MAGIC_JSON:
                if n - pos < HEADER_JSON.size:
                    return events, discarded + (n - pos)       # 半写帧头
                length = struct.unpack_from(">I", blob_all, pos + 4)[0]
                end = pos + HEADER_JSON.size + length + FOOTER
                if end > n:
                    return events, discarded + (n - pos)       # 末尾半写
                payload = blob_all[pos + HEADER_JSON.size:
                                   pos + HEADER_JSON.size + length]
                digest = blob_all[pos + HEADER_JSON.size + length:end]
                if hashlib.sha256(payload).digest() != digest:
                    nxt = Persistence._resync(blob_all, pos)   # 损坏：再同步
                    if nxt < 0:
                        return events, discarded + (n - pos)
                    discarded += nxt - pos
                    pos = nxt
                    continue
                try:
                    events.append(json.loads(payload.decode("utf-8")))
                except (json.JSONDecodeError, UnicodeDecodeError):
                    nxt = Persistence._resync(blob_all, pos)
                    if nxt < 0:
                        return events, discarded + (n - pos)
                    discarded += nxt - pos
                    pos = nxt
                    continue
                pos = end
            elif magic == MAGIC_BLOB:
                if n - pos < HEADER_BLOB.size:
                    return events, discarded + (n - pos)
                json_len, blob_len = struct.unpack_from(
                    ">II", blob_all, pos + 4)
                end = pos + HEADER_BLOB.size + json_len + blob_len + FOOTER
                if end > n:
                    return events, discarded + (n - pos)       # 末尾半写
                p_start = pos + HEADER_BLOB.size
                payload = blob_all[p_start:p_start + json_len]
                coord_blob = blob_all[p_start + json_len:
                                      p_start + json_len + blob_len]
                digest = blob_all[p_start + json_len + blob_len:end]
                if hashlib.sha256(payload + coord_blob).digest() != digest:
                    nxt = Persistence._resync(blob_all, pos)
                    if nxt < 0:
                        return events, discarded + (n - pos)
                    discarded += nxt - pos
                    pos = nxt
                    continue
                try:
                    ev = json.loads(payload.decode("utf-8"))
                except (json.JSONDecodeError, UnicodeDecodeError):
                    nxt = Persistence._resync(blob_all, pos)
                    if nxt < 0:
                        return events, discarded + (n - pos)
                    discarded += nxt - pos
                    pos = nxt
                    continue
                ev["_coord_blob"] = coord_blob
                events.append(ev)
                pos = end
            else:
                # 魔数错乱：扫描下一个合法 MAGIC 重新同步。
                nxt = Persistence._resync(blob_all, pos)
                if nxt < 0:
                    return events, discarded + (n - pos)
                discarded += nxt - pos
                pos = nxt
        return events, discarded

    def load(self) -> Tuple[Optional[Dict[str, Any]], List[Dict[str, Any]]]:
        """返回 (快照或 None, 需要重放的事件列表)。

        快照存在时只重放 ``ev_seq`` 高于快照高水位的 WAL 事件，
        避免快照发布与 WAL 轮换之间的崩溃窗口造成重复应用。
        """
        snapshot: Optional[Dict[str, Any]] = None
        if os.path.exists(self.snap_path):
            try:
                with open(self.snap_path, "r", encoding="utf-8") as fh:
                    snapshot = json.load(fh)
            except (json.JSONDecodeError, OSError):
                snapshot = None                         # 半写快照：忽略，走全量 WAL
        high_water = int(snapshot["ev_seq"]) if snapshot and "ev_seq" in snapshot else 0
        events, _torn = self._read_frames(self.wal_path)
        if high_water:
            events = [ev for ev in events
                      if int(ev.get("ev_seq", 0)) > high_water]
        return snapshot, events

    # ------------------------------------------------------------------ #
    # 压实快照 + WAL 轮换
    # ------------------------------------------------------------------ #

    def rotate_with_snapshot(self, snapshot: Dict[str, Any]) -> None:
        """原子发布快照并把 WAL 轮换为空文件（调用方持有引擎锁）。"""
        tmp_snap = self.snap_path + ".tmp"
        with open(tmp_snap, "w", encoding="utf-8") as fh:
            json.dump(snapshot, fh, ensure_ascii=False,
                      separators=(",", ":"))
            fh.flush()
            os.fsync(fh.fileno())
        os.replace(tmp_snap, self.snap_path)
        try:
            os.fsync(os.open(self.dir, os.O_RDONLY))
        except OSError:
            pass

        # 轮换 WAL：临时新文件 -> 原子替换 -> 重开句柄。
        # 即便此刻崩溃，load() 也会依据快照 ev_seq 过滤旧 WAL，不会重复应用。
        tmp_wal = self.wal_path + ".tmp"
        with open(tmp_wal, "wb") as fh:
            fh.flush()
            os.fsync(fh.fileno())
        os.replace(tmp_wal, self.wal_path)
        try:
            self._fh.close()
        except OSError:
            pass
        self._fh = open(self.wal_path, "ab")

    def reset(self) -> None:
        """复位数据目录：删除快照与 WAL，重新从空日志开始。"""
        self._closed = False
        try:
            self._fh.close()
        except OSError:
            pass
        for path in (self.snap_path, self.wal_path,
                     self.snap_path + ".tmp", self.wal_path + ".tmp"):
            try:
                os.remove(path)
            except FileNotFoundError:
                pass
        self._fh = open(self.wal_path, "ab")

    def close(self) -> None:
        if getattr(self, "_closed", False):
            return
        self._closed = True
        try:
            self._fh.flush()
            os.fsync(self._fh.fileno())
            self._fh.close()
        except OSError:
            pass


def open_store(data_dir: Optional[str]):
    if not data_dir or data_dir.lower() in ("", "none", ":memory:", "memory"):
        return NullStore()
    return Persistence(data_dir)
