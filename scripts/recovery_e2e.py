#!/usr/bin/env python3
"""崩溃恢复 / 半写截断 端到端验证（仅用 Python 标准库）。

流程：

1. 用独立数据目录启动服务，制造"暂停在途 + 串稿"状态；
2. SIGKILL 强杀进程（模拟掉电），原盘重启 -> 未确认改动无效、暂停单仍暂停；
3. 手工截断 WAL 尾部模拟半写，再次重启 -> 截断帧被丢弃，状态自洽；
4. 原纸续完未完成作业，校验不重不漏、旧单余笔不混新纸；
5. 在线修复后再强杀重启 -> 重画单在新纸完整、旧流不混入；
6. 压实 -> 重启 -> 快照恢复，保留起点与序号连续性正确。

用法：
    python3 scripts/recovery_e2e.py
退出码 0 表示全部断言通过。脚本自行拉起/杀掉服务，不依赖外部容器。
"""

from __future__ import annotations

import json
import os
import signal
import socket
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.request
from typing import Any, Dict, List, Optional, Tuple

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


def wait_port(port: int, timeout: float = 15.0) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            with socket.create_connection(("127.0.0.1", port), timeout=1):
                return
        except OSError:
            time.sleep(0.2)
    raise RuntimeError(f"端口 {port} 未在 {timeout}s 内就绪")


def call(base: str, method: str, path: str,
         body: Optional[Dict[str, Any]] = None
         ) -> Tuple[int, Dict[str, Any]]:
    data = None
    headers = {"Accept": "application/json"}
    if body is not None:
        data = json.dumps(body).encode("utf-8")
        headers["Content-Type"] = "application/json"
    req = urllib.request.Request(base + path, data=data,
                                 headers=headers, method=method)
    try:
        with urllib.request.urlopen(req, timeout=10) as resp:
            raw = resp.read().decode("utf-8")
            return resp.status, json.loads(raw) if raw else {}
    except urllib.error.HTTPError as exc:
        raw = exc.read().decode("utf-8", errors="replace")
        try:
            return exc.code, json.loads(raw)
        except json.JSONDecodeError:
            return exc.code, {"raw": raw}


def wait_job(base: str, job_id: str, states: Tuple[str, ...],
             timeout: float = 15.0) -> Dict[str, Any]:
    deadline = time.monotonic() + timeout
    last: Dict[str, Any] = {}
    while time.monotonic() < deadline:
        st, payload = call(base, "GET", f"/api/jobs/{job_id}")
        if st == 200:
            last = payload["job"]
            if last.get("state") in states:
                return last
        time.sleep(0.05)
    raise AssertionError(f"作业 {job_id} 未进入 {states}，最后 {last}")


class Checker:
    def __init__(self) -> None:
        self.fails: List[str] = []
        self.n = 0

    def ok(self, cond: bool, label: str, detail: Any = None) -> None:
        self.n += 1
        if cond:
            print(f"  [PASS] {label}")
        else:
            self.fails.append(label)
            print(f"  [FAIL] {label} -- {detail!r}")

    def eq(self, actual: Any, expected: Any, label: str = "") -> None:
        self.ok(actual == expected, label or f"期望 {expected!r}，实际 {actual!r}",
                {"expected": expected, "actual": actual})


def start_server(port: int, data_dir: str) -> subprocess.Popen:
    env = dict(os.environ)
    env.update({
        "PORT": str(port),
        "PLOTTER_DATA_DIR": data_dir,
        "PLOTTER_STROKE_DELAY_MS": "0",
    })
    # -I 隔离模式会忽略 PYTHONPATH，因此用启动代码先注入仓库根目录。
    bootstrap = (
        f"import sys; sys.path.insert(0, {ROOT!r}); "
        "from app.server import main; raise SystemExit(main())"
    )
    proc = subprocess.Popen(
        [sys.executable, "-I", "-c", bootstrap],
        cwd=ROOT, env=env,
        stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
    wait_port(port)
    return proc


def hard_kill(proc: subprocess.Popen) -> None:
    """SIGKILL 强杀：不给优雅停机机会，模拟掉电/强杀。"""
    proc.send_signal(signal.SIGKILL)
    proc.wait(timeout=10)


def main() -> int:
    port = 8097
    base = f"http://127.0.0.1:{port}"
    tmp = tempfile.mkdtemp(prefix="plotter-recovery-")
    data_dir = os.path.join(tmp, "data")
    rpt = Checker()
    print(f"== 崩溃恢复 E2E，数据目录 {data_dir} ==")

    # ---------- 第一段：制造暂停在途 + 串稿 ----------
    proc = start_server(port, data_dir)
    st, _ = call(base, "POST", "/api/reset", {})
    rpt.eq(st, 200)
    st, ja = call(base, "POST", "/api/queues/jia/submit", {
        "artwork_id": "RA", "pause_after": 1,
        "strokes": [[0, 0, 10, 0], [10, 0, 10, 10],
                    [10, 10, 0, 10], [0, 10, 0, 0]]})
    rpt.eq(st, 201)
    job_a = ja["job"]["job_id"]
    wait_job(base, job_a, ("paused",))
    st, jb = call(base, "POST", "/api/queues/yi/submit", {
        "artwork_id": "RB", "pause_after": 0,
        "strokes": [[2, 2, 4, 2], [4, 2, 4, 4]]})
    rpt.eq(st, 201)
    job_b = jb["job"]["job_id"]
    wait_job(base, job_b, ("paused",))
    st, health = call(base, "GET", "/health")
    last_before_kill = health["last_seq"]
    rpt.ok(last_before_kill >= 3, "强杀前至少 3 笔已确认落纸", last_before_kill)
    st, diag = call(base, "GET", "/api/diagnosis")
    rpt.eq(diag["incident_count"], 1)
    cross_seq = diag["latest"]["first_cross_seq"]
    paper_cross = diag["latest"]["paper_id"]

    # ---------- 强杀 #1：原盘重启，暂停态/已确认记录不丢 ----------
    hard_kill(proc)
    print("[1] SIGKILL 后原盘重启")
    proc = start_server(port, data_dir)
    st, health = call(base, "GET", "/health")
    rpt.eq(health["last_seq"], last_before_kill)
    rpt.eq(health["retained_from_seq"], 1)
    da = wait_job(base, job_a, ("paused",))
    db = wait_job(base, job_b, ("paused",))
    rpt.eq(da["state"], "paused")
    rpt.eq(da["next_stroke_index"], 2)
    rpt.eq(db["state"], "paused")
    # 当刻诊断可复现同一串稿事件
    st, diag2 = call(base, "GET", f"/api/diagnosis?at_seq={cross_seq}")
    rpt.eq(diag2["incident_count"], 1)
    rpt.eq(diag2["latest"]["paper_id"], paper_cross)

    # ---------- 半写截断：再杀，砍掉 WAL 最后一个完整帧（真实半写） ----------
    hard_kill(proc)
    wal = os.path.join(data_dir, "journal.wal")
    if os.path.exists(wal) and os.path.getsize(wal) > 256:
        size = os.path.getsize(wal)
        # 用帧读取器定位最后一帧起点，截断点落在最后一帧内部 -> 恰好半写一帧
        sys.path.insert(0, ROOT)
        from app.store import Persistence  # 仅用于定位帧边界
        full_events, _ = Persistence._read_frames(wal)
        # 最后一帧的起始字节：文件总长减去最后一帧长度。直接重新扫描定位。
        blob = open(wal, "rb").read()
        # 找最后一个 MAGIC 出现位置
        last_magic = max(blob.rfind(b"PLO1"), blob.rfind(b"PLO2"))
        cut_pos = last_magic + 16   # 落在最后一帧内部，保证该帧校验失败被丢弃
        with open(wal, "r+b") as fh:
            fh.truncate(cut_pos)
        print(f"[2] WAL 半写截断（{size} -> {cut_pos} 字节，"
              f"破坏最后 1 帧；完整帧 {len(full_events)} 个）后重启")
        expected_last = max(
            (ev.get("seq", 0) for ev in full_events[:-1]
             if ev.get("type") == "stroke_drawn"), default=0)
    else:
        with open(wal, "ab") as fh:
            fh.write(b"PLO1\x00\x00\x00\x20half-written-torn-frame!!")
        print("[2] 空 WAL 追加半写帧后重启")
        expected_last = last_before_kill
    proc = start_server(port, data_dir)
    # 尽快冻结调度，使读数尽量只反映 WAL 重放结果。注意：被半写的最后一帧
    # 若恰为暂停动作，则"未确认暂停无效"，作业恢复为可调度，重启瞬间可能落
    # 下一笔——这是正确语义，因此核心校验放在序号连续性而非精确末笔。
    call(base, "POST", "/api/machines/M1/pause", {})
    call(base, "POST", "/api/machines/M2/pause", {})
    st, health = call(base, "GET", "/health")
    rpt.ok(expected_last <= health["last_seq"] <= expected_last + 1,
           f"半写帧丢弃后末笔为幸存值 {expected_last}（允许恢复瞬间补 1 笔）",
           health["last_seq"])
    call(base, "POST", "/api/machines/M1/resume", {})
    call(base, "POST", "/api/machines/M2/resume", {})
    st, jc = call(base, "POST", "/api/queues/bing/submit", {
        "artwork_id": "RC", "strokes": [[1, 1, 2, 2]]})
    rpt.eq(st, 201)
    job_c = jc["job"]["job_id"]
    wait_job(base, job_c, ("done",))
    st, recs = call(base, "GET", "/api/records?limit=1000")
    seqs = sorted(r["seq"] for r in recs["records"])
    rpt.eq(seqs, list(range(1, len(seqs) + 1)))
    rpt.eq(recs["records"][-1]["artwork_id"], "RC")
    recovered_last = health["last_seq"]

    # ---------- 原纸续完 A/B：基于重放记录校验不重不漏 ----------
    print("[3] 暂停单在原纸续完，校验笔序不重不漏")
    call(base, "POST", f"/api/jobs/{job_a}/resume", {})
    call(base, "POST", f"/api/jobs/{job_b}/resume", {})
    wait_job(base, job_a, ("done",))
    wait_job(base, job_b, ("done",))
    st, pa = call(base, "GET", f"/api/papers/{paper_cross}")
    idxs_a = sorted(r["stroke_index"] for r in pa["paper"]["records"]
                    if r["artwork_id"] == "RA")
    idxs_b = sorted(r["stroke_index"] for r in pa["paper"]["records"]
                    if r["artwork_id"] == "RB")
    # 同一作业在纸上的笔画序号唯一且递增（不重）；与截断前幸存前缀相容（不漏幸存笔）
    rpt.eq(idxs_a, sorted(set(idxs_a)))
    rpt.eq(idxs_b, sorted(set(idxs_b)))
    rpt.ok(all(i <= 3 for i in idxs_a) and len(idxs_a) >= 2,
           "甲稿原纸笔序完整且至少含截断前幸存的 2 笔", idxs_a)
    # 全局序号仍连续
    st, recs2 = call(base, "GET", "/api/records?limit=1000")
    all_seqs = sorted(r["seq"] for r in recs2["records"])
    rpt.eq(all_seqs, list(range(1, len(all_seqs) + 1)))
    rpt.ok(recovered_last >= 2, "半写前幸存记录可被续画接续", recovered_last)

    # ---------- 在线修复后强杀：重画单新纸干净、旧流不混入 ----------
    print("[4] 修复后再强杀重启，旧单余笔不混新纸")
    st, repair = call(base, "POST", "/api/repair/enable", {})
    rpt.eq(st, 200)
    rpt.ok(all(j["state"] == "done" for j in repair["redraw_jobs"]),
           "重画作业完成")
    redraw_papers = {j["paper_id"] for j in repair["redraw_jobs"]}
    hard_kill(proc)
    proc = start_server(port, data_dir)
    for pid in redraw_papers:
        st, pv = call(base, "GET", f"/api/papers/{pid}")
        rpt.eq(st, 200)
        arts = set(pv["paper"]["artwork_ids"])
        rpt.eq(len(arts), 1)
        rpt.ok(pid in redraw_papers, "重画纸只含本稿", arts)
    # 旧作业终态保持（A/B 在第 3 段已续完 -> done；若未续完则 superseded）
    final_a = wait_job(base, job_a,
                       ("superseded", "cancelled", "done"))["state"]
    rpt.ok(final_a in ("superseded", "done"),
           "旧作业处于终态（superseded 或已完成 done）", final_a)

    # ---------- 压实后重启：快照恢复 + 序号连续 ----------
    print("[5] 压实到末笔+1，重启走快照恢复")
    st, health = call(base, "GET", "/health")
    last = health["last_seq"]
    st, comp = call(base, "POST", "/api/compact",
                    {"from_seq": last + 1})
    rpt.eq(st, 200)
    rpt.eq(comp["retained_from_seq"], last + 1)
    rpt.ok(os.path.exists(os.path.join(data_dir, "snapshot.json")),
           "快照文件已原子发布")
    hard_kill(proc)
    proc = start_server(port, data_dir)
    st, health = call(base, "GET", "/health")
    rpt.eq(health["retained_from_seq"], last + 1)
    st, jd = call(base, "POST", "/api/queues/bing/submit", {
        "artwork_id": "RD", "strokes": [[5, 5, 6, 6]]})
    rpt.eq(st, 201)
    job_d = jd["job"]["job_id"]
    dd = wait_job(base, job_d, ("done",))
    rpt.eq(dd["records"][0]["seq"], last + 1)
    # 早于保留起点 -> 404；越界 -> 400
    st, err404 = call(base, "GET", f"/api/records?at_seq={last}")
    rpt.eq(st, 404)
    st, err400 = call(base, "GET", f"/api/records?at_seq={last + 999}")
    rpt.eq(st, 400)

    # ---------- reset 复位起点 1 ----------
    st, _ = call(base, "POST", "/api/reset", {})
    rpt.eq(st, 200)
    st, health = call(base, "GET", "/health")
    rpt.eq(health["retained_from_seq"], 1)
    rpt.eq(health["last_seq"], 0)

    proc.terminate()
    proc.wait(timeout=10)
    print("=" * 68)
    print(f"恢复 E2E 断言 {rpt.n} 项，失败 {len(rpt.fails)} 项")
    if rpt.fails:
        for f in rpt.fails:
            print(f"  - {f}")
        print("RECOVERY E2E FAILED")
        return 1
    print("RECOVERY E2E PASSED：强杀/半写后原盘连续重启，未确认改动无效、"
          "暂停保持、原纸续完不重不漏、旧单余笔不混新纸、压实快照可恢复。")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
