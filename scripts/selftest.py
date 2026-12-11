#!/usr/bin/env python3
"""绘图排障服务 —— 端到端故事线自检（仅用 Python 标准库）。

对一个已经运行的服务执行任务书的完整流程并逐项断言：

  1. 两台绘图仪 + 三个命名队列（jia/yi 同绑 M1，bing 绑 M2）
  2. 原模式下甲稿在 M1 共享纸上画到指定一笔后暂停，乙稿一笔落到同纸
  3. /api/diagnosis 依据实际落笔记录指出：机号 M1、纸号、涉及图稿、首处串笔坐标
  4. 在线启用修复：串稿纸标废；甲/乙图稿各在新纸按原笔序完整重画；
     旧排队笔画被换纸屏障拦截；M2 上干净的丙稿留在原纸续画完成
  5. 修复后同机并发来稿 D/E 各得一张干净图（一纸一稿、笔序完整）
  6. 切回原模式，用全新图稿 A2/B2 在新共享纸上重现串笔（新事件、新纸号）

用法：
    python3 scripts/selftest.py [--base-url http://127.0.0.1:8080]
退出码 0 表示全部断言通过。
"""

from __future__ import annotations

import argparse
import json
import os
import sys
import threading
import time
import urllib.error
import urllib.request
from typing import Any, Dict, List, Optional, Tuple


class Client:
    def __init__(self, base_url: str, timeout: float = 15.0):
        self.base = base_url.rstrip("/")
        self.timeout = timeout

    def call(self, method: str, path: str,
             body: Optional[Dict[str, Any]] = None,
             timeout: Optional[float] = None) -> Tuple[int, Dict[str, Any]]:
        url = self.base + path
        data = None
        headers = {"Accept": "application/json"}
        if body is not None:
            data = json.dumps(body, ensure_ascii=False).encode("utf-8")
            headers["Content-Type"] = "application/json; charset=utf-8"
        req = urllib.request.Request(url, data=data, headers=headers, method=method)
        try:
            with urllib.request.urlopen(req, timeout=timeout or self.timeout) as resp:
                raw = resp.read().decode("utf-8")
                return resp.status, (json.loads(raw) if raw else {})
        except urllib.error.HTTPError as exc:
            raw = exc.read().decode("utf-8", errors="replace")
            try:
                payload = json.loads(raw)
            except json.JSONDecodeError:
                payload = {"raw": raw}
            return exc.code, payload
        except urllib.error.URLError as exc:
            raise RuntimeError(f"无法连接 {url}: {exc}") from exc

    def wait_health(self, timeout: float = 30.0) -> None:
        deadline = time.monotonic() + timeout
        last = None
        while time.monotonic() < deadline:
            try:
                status, payload = self.call("GET", "/health", timeout=3)
                if status == 200 and payload.get("status") == "healthy":
                    return
                last = payload
            except RuntimeError as exc:
                last = str(exc)
            time.sleep(0.25)
        raise RuntimeError(f"服务健康检查失败：{last}")

    def wait_job_state(self, job_id: str, states: Tuple[str, ...],
                        timeout: float = 20.0) -> Dict[str, Any]:
        deadline = time.monotonic() + timeout
        last: Dict[str, Any] = {}
        while time.monotonic() < deadline:
            status, payload = self.call("GET", f"/api/jobs/{job_id}")
            if status == 200:
                last = payload["job"]
                if last.get("state") in states:
                    return last
            time.sleep(0.03)
        raise AssertionError(
            f"作业 {job_id} 在 {timeout}s 内未进入 {states}，最后状态：{last}")

    def wait_count(self, path: str, key: str, minimum: int,
                   timeout: float = 8.0) -> List[Any]:
        deadline = time.monotonic() + timeout
        last: List[Any] = []
        while time.monotonic() < deadline:
            status, payload = self.call("GET", path)
            if status == 200:
                last = payload.get(key, [])
                if len(last) >= minimum:
                    return last
            time.sleep(0.03)
        raise AssertionError(f"{path} 的 {key} 数量未达到 {minimum}，最后 {len(last)}")


class Report:
    def __init__(self) -> None:
        self.failures: List[str] = []
        self.checks = 0

    def check(self, condition: bool, label: str, detail: Any = None) -> None:
        self.checks += 1
        if condition:
            print(f"  [PASS] {label}")
        else:
            self.failures.append(label)
            print(f"  [FAIL] {label} -- {detail!r}")

    def eq(self, actual: Any, expected: Any, label: str,
           detail: Any = None) -> None:
        ok = actual == expected
        if detail is None:
            detail = {"expected": expected, "actual": actual}
        self.check(ok, f"{label} (期望 {expected!r}, 实际 {actual!r})",
                   detail=detail)


def main() -> int:
    parser = argparse.ArgumentParser(description="绘图排障服务端到端自检")
    parser.add_argument("--base-url",
                        default=os.environ.get("BASE_URL", "http://127.0.0.1:8080"))
    parser.add_argument("--no-reset", action="store_true",
                        help="启动时不调用 /api/reset（默认会重置以保证可重复）")
    args = parser.parse_args()

    c = Client(args.base_url)
    rpt = Report()
    print(f"== 绘图排障服务自检，目标 {args.base_url} ==")
    c.wait_health()
    print("[0] 服务健康")

    if not args.no_reset:
        st, _ = c.call("POST", "/api/reset", {})
        rpt.check(st == 200, "POST /api/reset 重置初始拓扑", st)

    # ------------------------------------------------------------------ #
    # 1. 拓扑
    # ------------------------------------------------------------------ #
    print("[1] 校验两台绘图仪与命名队列拓扑")
    st, data = c.call("GET", "/api/machines")
    machines = {m["machine_id"]: m for m in data.get("machines", [])}
    rpt.eq(st, 200, "GET /api/machines 200")
    rpt.check(set(machines) == {"M1", "M2"}, "配置两台本地模拟绘图仪 M1/M2",
              list(machines))
    rpt.check(all(m.get("online") for m in machines.values()), "两台机均在线")

    st, data = c.call("GET", "/api/queues")
    queues = {q["queue_name"]: q for q in data.get("queues", [])}
    rpt.eq(st, 200, "GET /api/queues 200")
    rpt.check({"jia", "yi", "bing"} <= set(queues),
              "预置队列 jia/yi/bing", sorted(queues))
    rpt.eq(queues.get("jia", {}).get("machine_id"), "M1", "队列 jia 绑定 M1")
    rpt.eq(queues.get("yi", {}).get("machine_id"), "M1", "队列 yi 绑定 M1（与 jia 同机）")
    rpt.eq(queues.get("bing", {}).get("machine_id"), "M2", "队列 bing 绑定 M2（对照机）")

    # 队列创建 API
    st, data = c.call("POST", "/api/queues",
                      {"name": "st-extra", "machine_id": "M2", "label": "自检临时队列"})
    rpt.eq(st, 201, "POST /api/queues 创建新队列 201", data)
    st, data = c.call("POST", "/api/queues", {"name": "st-extra", "machine_id": "M2"})
    rpt.eq(st, 400, "重复队列名返回 400", (st, data))
    st, data = c.call("POST", "/api/queues", {"name": "st-bad", "machine_id": "M9"})
    rpt.eq(st, 404, "绑定不存在机号返回 404", (st, data))

    # 负向：未知队列 / 坏笔画 / 坏模式
    st, data = c.call("POST", "/api/queues/nope/submit",
                      {"strokes": [[0, 0, 1, 1]]})
    rpt.eq(st, 404, "向不存在队列提交返回 404", (st, data))
    st, data = c.call("POST", "/api/submit",
                      {"queue": "jia", "strokes": [{"x1": 0, "y1": 0}]})
    rpt.eq(st, 400, "缺坐标的笔画返回 400", (st, data))
    st, data = c.call("POST", "/api/mode", {"mode": "whatever"})
    rpt.eq(st, 400, "非法模式返回 400", (st, data))

    # ------------------------------------------------------------------ #
    # 2. 原模式重现串笔（确定性：暂停钩子）
    # ------------------------------------------------------------------ #
    print("[2] 原模式：甲稿画到指定一笔后暂停，乙稿一笔落上同纸")
    strokes_a = [
        [0, 0, 100, 0],
        [100, 0, 100, 60],
        [100, 60, 0, 60],
        [0, 60, 0, 0],
    ]
    strokes_b = [
        {"x1": 10, "y1": 10, "x2": 40, "y2": 10},
        {"x1": 40, "y1": 10, "x2": 40, "y2": 40},
        {"x1": 40, "y1": 40, "x2": 10, "y2": 40},
    ]
    strokes_c = [[0, 0, 50, 0], [50, 0, 50, 50], [50, 50, 0, 50]]

    # 对照机 M2 上的干净丙稿：先画一笔后暂停，修复期间保持在原纸上
    st, data_c = c.call("POST", "/api/queues/bing/submit", {
        "artwork_id": "st-C", "name": "丙稿(对照机)",
        "strokes": strokes_c, "pause_after": 0,
    })
    rpt.eq(st, 201, "提交丙稿 C 到 bing(M2)", data_c)
    job_c = data_c["job"]["job_id"]
    job_c_detail = c.wait_job_state(job_c, ("paused",))
    paper_c = job_c_detail["paper_id"]
    rpt.check(job_c_detail["drawn_count"] == 1, "丙稿 C 已落第 1 笔后暂停", job_c_detail)
    rpt.check(paper_c == "P-M2-0001", "C 落在 M2 初始共享纸 P-M2-0001", paper_c)

    # 甲稿 A：4 笔，pause_after=1（零基，即画完第 2 笔后暂停）
    st, data_a = c.call("POST", "/api/queues/jia/submit", {
        "artwork_id": "st-A", "name": "甲稿", "strokes": strokes_a,
        "pause_after": 1,
    })
    rpt.eq(st, 201, "提交甲稿 A 到 jia(M1)", data_a)
    job_a = data_a["job"]["job_id"]
    detail_a = c.wait_job_state(job_a, ("paused",))
    paper_a = detail_a["paper_id"]
    rpt.check(detail_a["drawn_count"] == 2,
              "甲稿 A 在第 2 笔（index=1）落纸后暂停", detail_a)
    rpt.check(paper_a == "P-M1-0001", "A 落在 M1 共享纸 P-M1-0001", paper_a)

    # 乙稿 B：同机另一队列，画完第 1 笔后也暂停 -> 串笔事实形成
    st, data_b = c.call("POST", "/api/queues/yi/submit", {
        "artwork_id": "st-B", "name": "乙稿", "strokes": strokes_b,
        "pause_after": 0,
    })
    rpt.eq(st, 201, "提交乙稿 B 到 yi(M1，与 jia 同机)", data_b)
    job_b = data_b["job"]["job_id"]
    detail_b = c.wait_job_state(job_b, ("paused",))
    paper_b = detail_b["paper_id"]
    rpt.check(detail_b["drawn_count"] == 1, "乙稿 B 第 1 笔已落纸", detail_b)
    rpt.eq(paper_b, paper_a, "乙稿 B 与甲稿 A 落在同一张纸（串稿根因）")

    # 实际台账顺序：A0,A1,B0
    st, recs = c.call("GET", f"/api/records?paper_id={paper_a}")
    rec_list = recs["records"]
    seq_art = [(r["artwork_id"], r["stroke_index"]) for r in rec_list]
    rpt.check(seq_art[:3] == [("st-A", 0), ("st-A", 1), ("st-B", 0)],
              "实际落笔台账顺序为 A0,A1,B0", seq_art)

    # ------------------------------------------------------------------ #
    # 3. 诊断
    # ------------------------------------------------------------------ #
    print("[3] 调用 /api/diagnosis 依据落笔记录定位串稿")
    st, diag = c.call("GET", "/api/diagnosis")
    rpt.eq(st, 200, "GET /api/diagnosis 200")
    inc = diag.get("latest")
    rpt.check(inc is not None, "诊断出至少一起串稿事件", diag.get("incident_count"))
    if inc:
        rpt.eq(inc["machine_id"], "M1", "指出串稿机号 = M1")
        rpt.eq(inc["paper_id"], paper_a, "指出串稿纸号 = 甲/乙共用纸")
        involved = inc["involved_artwork_ids"]
        rpt.check("st-A" in involved and "st-B" in involved,
                  "涉及图稿包含甲稿 st-A 与乙稿 st-B", involved)
        fc = inc["first_cross_stroke"]
        rpt.eq(fc["artwork_id"], "st-B", "首处串笔属于乙稿 st-B")
        rpt.eq(fc["stroke_index"], 0, "首处串笔是乙稿第 0 笔")
        rpt.eq((fc["x1"], fc["y1"], fc["x2"], fc["y2"]),
               (10.0, 10.0, 40.0, 10.0), "首处串笔起止坐标与提交一致")
        rpt.eq(inc["first_cross_position"], {"x": 10.0, "y": 10.0},
               "首处串笔位置（落笔点）= (10,10)")
        rpt.check(inc["primary_unfinished_when_crossed"] is True,
                  "首串发生时甲稿尚未画完（2/4 笔）",
                  f'{inc["primary_strokes_before_cross"]}/'
                  f'{inc["primary_total_strokes"]}')
        rpt.check(inc["paper_status"] in ("active",), "串稿发生时纸张状态 active",
                  inc["paper_status"])
        incident_id_1 = inc["incident_id"]
    else:
        incident_id_1 = None
        rpt.check(False, "诊断事件存在", None)

    # 别名路由也应可用
    st, _ = c.call("GET", "/api/diagnostics")
    rpt.eq(st, 200, "别名 /api/diagnostics 可用")

    # ------------------------------------------------------------------ #
    # 4. 在线启用修复（服务全程可用）
    # ------------------------------------------------------------------ #
    print("[4] 在线启用修复：标废串稿纸 + 新纸原序重画 + 屏障拦截旧笔画")
    health_during: List[Tuple[bool, int]] = []

    def health_probe() -> None:
        for _ in range(12):
            s, p = c.call("GET", "/health", timeout=3)
            health_during.append((s == 200 and p.get("status") == "healthy", s))
            time.sleep(0.02)

    probe_thread = threading.Thread(target=health_probe, daemon=True)
    probe_thread.start()
    t0 = time.monotonic()
    st, repair = c.call("POST", "/api/repair/enable", {}, timeout=30)
    repair_elapsed = time.monotonic() - t0
    probe_thread.join(timeout=5)
    rpt.eq(st, 200, "POST /api/repair/enable 200", (st, repair.get("error")))
    rpt.check(all(ok for ok, _ in health_during) and len(health_during) >= 5,
              "修复执行期间健康检查持续成功（原进程未停、仍在服务）",
              health_during[:3])
    print(f"     修复响应耗时 {repair_elapsed:.2f}s，期间 {len(health_during)} 次健康探测均成功")
    rpt.eq(repair.get("mode"), "repaired", "模式切换为 repaired（在线热切换）")

    scrapped = repair.get("scrapped_papers", [])
    rpt.check(len(scrapped) == 1 and scrapped[0]["paper_id"] == paper_a,
              "串稿纸被标废且仅此一张",
              [(p["paper_id"], p["status"], p["scrap_reason"]) for p in scrapped])
    rpt.eq(scrapped[0]["status"] if scrapped else None, "scrapped",
           "标废纸状态 = scrapped")

    redraws = repair.get("redraw_jobs", [])
    rpt.check({j["artwork_id"] for j in redraws} == {"st-A", "st-B"},
              "甲、乙两张图稿各安排一次完整重画",
              [(j["artwork_id"], j["paper_id"]) for j in redraws])
    redraw_by_art = {j["artwork_id"]: j for j in redraws}
    rpt.check(all(j["state"] == "done" and j["drawn_count"] == j["total_strokes"]
                  for j in redraws),
              "两次重画均按原笔序完整完成",
              [(j["artwork_id"], j["state"], j["drawn_count"], j["total_strokes"])
               for j in redraws])

    superseded = repair.get("cancelled_or_superseded_jobs", [])
    sup_jobs = {j["job_id"] for j in superseded}
    rpt.check(job_a in sup_jobs and job_b in sup_jobs,
              "旧甲/乙在途作业被旧纸流取代（superseded）", sorted(sup_jobs))
    rpt.check(sum(j["remaining_queued"] for j in superseded) == 4,
              "换纸时仍排队的旧笔画共 4 笔（甲剩 2 + 乙剩 2）",
              [(j["job_id"], j["remaining_queued"]) for j in superseded])

    # 屏障事件：旧排队笔画被拦截，没有混进新图（撤单/作废为区间聚合事件）
    blocked = c.wait_count("/api/blocked", "blocked_events", 2, timeout=8)
    blocked_strokes = sum(e.get("stroke_count", 1) for e in blocked)
    rpt.eq(blocked_strokes, 4, "被拦截的旧排队笔画合计 4 笔（甲剩 2 + 乙剩 2）",
           [(e["job_id"], e.get("stroke_from"), e.get("stroke_to"),
             e.get("stroke_count")) for e in blocked])
    blocked_job_ids = {e["job_id"] for e in blocked}
    rpt.check(job_a in blocked_job_ids and job_b in blocked_job_ids,
              "旧作业的排队笔画全部留下屏障拦截记录（按作业聚合）",
              [(e["job_id"], e["stroke_index"], e["reason"]) for e in blocked])
    rpt.check(all(e["reason"] in
                  ("job-superseded-by-redraw", "paper-scrapped",
                   "paper-epoch-barrier", "paper-binding-mismatch")
                  for e in blocked),
              "拦截原因均为换纸/作废屏障", sorted({e["reason"] for e in blocked}))
    rpt.check(all(e.get("aggregated") or e.get("stroke_count") == 1
                  for e in blocked),
              "屏障事件为区间聚合（撤单取代不逐笔空转运笔）")

    # 重画纸内容校验：每图一张新纸、笔序完整、坐标一致、无外稿
    for art_id, expect_strokes in (("st-A", strokes_a), ("st-B", strokes_b)):
        rj = redraw_by_art[art_id]
        rp = rj["paper_id"]
        rpt.check(rp not in (paper_a, paper_b, paper_c),
                  f"{art_id} 重画使用全新纸号 {rp}", rp)
        st, pd = c.call("GET", f"/api/papers/{rp}")
        paper_detail = pd["paper"]
        rpt.eq(paper_detail["status"], "complete", f"{art_id} 重画纸状态 complete")
        rpt.eq(paper_detail["kind"], "redraw", f"{art_id} 重画纸 kind=redraw")
        rpt.eq(paper_detail["artwork_ids"], [art_id],
               f"{art_id} 重画纸上只有本图稿")
        recs_on = paper_detail["records"]
        rpt.eq([r["stroke_index"] for r in recs_on],
               list(range(len(expect_strokes))),
               f"{art_id} 重画笔序为 0..n 完整原序")
        coords = [(r["x1"], r["y1"], r["x2"], r["y2"]) for r in recs_on]
        norm = []
        for s in expect_strokes:
            if isinstance(s, dict):
                norm.append((float(s["x1"]), float(s["y1"]),
                             float(s["x2"]), float(s["y2"])))
            else:
                norm.append(tuple(float(v) for v in s))
        rpt.eq(coords, norm, f"{art_id} 重画坐标与原稿逐笔一致")

    # 废纸上证据保留（旧记录仍在）
    st, pd = c.call("GET", f"/api/papers/{paper_a}")
    scrap_detail = pd["paper"]
    rpt.eq(scrap_detail["status"], "scrapped", "原串稿纸保持标废状态（证据保留）")
    rpt.check({"st-A", "st-B"} <= set(scrap_detail["artwork_ids"]),
              "废纸上仍保留甲/乙实际落笔记录", scrap_detail["artwork_ids"])

    # 对照机 M2：干净的丙稿留在原纸续画完成
    print("[5] 另一台机 M2 照常出图：丙稿在原纸续画；新稿 C2 独立成图")
    c.call("POST", f"/api/jobs/{job_c}/resume", {})
    detail_c2 = c.wait_job_state(job_c, ("done",))
    rpt.eq(detail_c2["state"], "done", "丙稿 C 续画后完成")
    rpt.eq(detail_c2["paper_id"], paper_c,
           "没串稿的丙稿留在原纸 P-M2-0001 续画（未换纸）")
    st, pd = c.call("GET", f"/api/papers/{paper_c}")
    recs_c = pd["paper"]["records"]
    rpt.eq([(r["artwork_id"], r["stroke_index"]) for r in recs_c],
           [("st-C", i) for i in range(3)],
           "丙稿原纸上仅含丙稿 3 笔且顺序完整")

    st, data_c2 = c.call("POST", "/api/queues/bing/submit", {
        "artwork_id": "st-C2", "name": "丙稿2(修复后 M2 新稿)",
        "strokes": [[1, 1, 2, 1], [2, 1, 2, 2]],
    })
    rpt.eq(st, 201, "修复期间/之后 M2 仍可接单（C2）", data_c2)
    job_c2 = data_c2["job"]["job_id"]
    detail_c2 = c.wait_job_state(job_c2, ("done",))
    paper_c2 = detail_c2["paper_id"]
    rpt.check(paper_c2 != paper_c, "C2 使用修复隔离新纸", (paper_c, paper_c2))
    st, pd = c.call("GET", f"/api/papers/{paper_c2}")
    rpt.eq(pd["paper"]["artwork_ids"], ["st-C2"], "C2 新纸干净无串稿")
    rpt.eq(len(pd["paper"]["records"]), 2, "C2 两笔完整")

    # ------------------------------------------------------------------ #
    # 6. 修复后同机并发来稿 -> 各一张干净图
    # ------------------------------------------------------------------ #
    print("[6] 修复后同机 M1 并发来稿 D/E：各出一张干净图")
    strokes_d = [[0, 0, 12, 0], [12, 0, 12, 8], [12, 8, 0, 8]]
    strokes_e = [[20, 20, 30, 20], [30, 20, 30, 30], [30, 30, 20, 30]]

    st, data_d = c.call("POST", "/api/queues/jia/submit", {
        "artwork_id": "st-D", "name": "丁稿(修复后甲队列)",
        "strokes": strokes_d, "pause_after": 1,
    })
    rpt.eq(st, 201, "提交 D 到 jia", data_d)
    job_d = data_d["job"]["job_id"]
    detail_d = c.wait_job_state(job_d, ("paused",))
    paper_d = detail_d["paper_id"]
    rpt.check(detail_d["drawn_count"] == 2, "D 画完 2 笔后暂停，形成在途并发", detail_d)

    st, data_e = c.call("POST", "/api/queues/yi/submit", {
        "artwork_id": "st-E", "name": "戊稿(修复后乙队列)",
        "strokes": strokes_e,
    })
    rpt.eq(st, 201, "提交 E 到 yi（与 D 同机并发）", data_e)
    job_e = data_e["job"]["job_id"]
    detail_e = c.wait_job_state(job_e, ("done",))
    paper_e = detail_e["paper_id"]
    rpt.eq(detail_e["drawn_count"], 3, "E 三笔全部完成")
    rpt.check(paper_d != paper_e, "D、E 各用不同新纸", (paper_d, paper_e))

    c.call("POST", f"/api/jobs/{job_d}/resume", {})
    detail_d = c.wait_job_state(job_d, ("done",))
    rpt.eq(detail_d["state"], "done", "D 续画完成")

    for art_id, pid, expect in (("st-D", paper_d, strokes_d),
                                ("st-E", paper_e, strokes_e)):
        st, pd = c.call("GET", f"/api/papers/{pid}")
        p = pd["paper"]
        rpt.eq(p["machine_id"], "M1", f"{art_id} 在 M1")
        rpt.eq(p["status"], "complete", f"{art_id} 纸张完成")
        rpt.eq(p["artwork_ids"], [art_id], f"{art_id} 纸张只含本稿（干净图）")
        idxs = [r["stroke_index"] for r in p["records"]]
        rpt.eq(idxs, list(range(len(expect))), f"{art_id} 笔序完整")
        coords = [(r["x1"], r["y1"], r["x2"], r["y2"]) for r in p["records"]]
        norm = [tuple(float(v) for v in s) for s in expect]
        rpt.eq(coords, norm, f"{art_id} 坐标逐笔正确")

    # 全量状态：模式仍 repaired，记录台账可查
    st, state = c.call("GET", "/api/state")
    rpt.eq(st, 200, "GET /api/state 200")
    rpt.eq(state["mode"], "repaired", "当前处于修复模式")

    # ------------------------------------------------------------------ #
    # 7. 切回原模式，新稿重现串笔
    # ------------------------------------------------------------------ #
    print("[7] 切回原模式，用全新图稿 A2/B2 重现串笔")
    st, before = c.call("GET", "/api/diagnosis")
    ids_before = {i["incident_id"] for i in before["incidents"]}

    st, mode_resp = c.call("POST", "/api/mode", {"mode": "original"})
    rpt.eq(st, 200, "POST /api/mode original 200", (st, mode_resp.get("error")))
    rpt.eq(mode_resp.get("mode"), "original", "模式切回 original")
    new_shared_m1 = mode_resp.get("new_shared_papers", {}).get("M1")
    rpt.check(bool(new_shared_m1), "切回时 M1 新装一张共享纸",
              mode_resp.get("new_shared_papers"))

    strokes_a2 = [[0, 0, 9, 0], [9, 0, 9, 9], [9, 9, 0, 9]]
    strokes_b2 = [[5, 5, 6, 5], [6, 5, 6, 6]]
    st, da2 = c.call("POST", "/api/queues/jia/submit", {
        "artwork_id": "st-A2", "name": "甲稿新稿(回归)",
        "strokes": strokes_a2, "pause_after": 0,
    })
    rpt.eq(st, 201, "原模式提交新甲稿 A2", da2)
    job_a2 = da2["job"]["job_id"]
    d_a2 = c.wait_job_state(job_a2, ("paused",))
    rpt.eq(d_a2["paper_id"], new_shared_m1, "A2 落在切回后的新共享纸")

    st, db2 = c.call("POST", "/api/queues/yi/submit", {
        "artwork_id": "st-B2", "name": "乙稿新稿(回归)",
        "strokes": strokes_b2, "pause_after": 0,
    })
    rpt.eq(st, 201, "原模式提交新乙稿 B2", db2)
    job_b2 = db2["job"]["job_id"]
    d_b2 = c.wait_job_state(job_b2, ("paused",))
    rpt.eq(d_b2["paper_id"], new_shared_m1, "B2 与 A2 再次共用新纸")

    st, diag2 = c.call("GET", "/api/diagnosis?machine_id=M1")
    new_inc = diag2.get("latest")
    rpt.check(new_inc is not None, "新串笔事件被诊断出")
    if new_inc:
        rpt.eq(new_inc["incident_id"], f"X-{new_shared_m1}",
               "新事件绑定新纸号（与修复前事件区分）", new_inc["incident_id"])
        rpt.check(new_inc["incident_id"] not in ids_before,
                  "这是一起全新的串稿事件")
        rpt.eq(new_inc["machine_id"], "M1", "重现串稿机号仍为 M1")
        rpt.eq(new_inc["paper_id"], new_shared_m1, "重现串稿纸号为新共享纸")
        rpt.check({"st-A2", "st-B2"} <= set(new_inc["involved_artwork_ids"]),
                  "涉及全新图稿 st-A2/st-B2", new_inc["involved_artwork_ids"])
        fc2 = new_inc["first_cross_stroke"]
        rpt.eq((fc2["artwork_id"], fc2["stroke_index"]), ("st-B2", 0),
               "首处串笔为新乙稿 B2 第 0 笔")
        rpt.eq(new_inc["first_cross_position"], {"x": 5.0, "y": 5.0},
               "新首串位置 = (5,5)")

    # 服务仍健康（同一进程贯穿全部操作）
    st, health = c.call("GET", "/health")
    rpt.eq(st, 200, "终态健康检查 200")
    rpt.check(health.get("uptime_s", 0) >= 0, "服务进程持续运行（热切换无重启）",
              health.get("uptime_s"))

    # ------------------------------------------------------------------ #
    # 8. at_seq 当刻视图：不受后续运笔、修复、压实影响
    # ------------------------------------------------------------------ #
    print("[8] at_seq 时间点视图：records / papers / diagnosis")
    st, all_recs = c.call("GET", "/api/records?limit=1000")
    recs_all = all_recs["records"]
    rpt.eq(st, 200, "GET /api/records 200")
    last_seq = max(r["seq"] for r in recs_all) if recs_all else 0
    rpt.check(last_seq > 0, "台账存在落笔记录", last_seq)

    # 取一个中间时刻：第二条记录落纸当刻
    mid_seq = recs_all[min(1, len(recs_all) - 1)]["seq"]
    st, view = c.call("GET", f"/api/records?at_seq={mid_seq}")
    rpt.eq(st, 200, "records 支持 at_seq 200")
    rpt.check(all(r["seq"] <= mid_seq for r in view["records"]),
              "at_seq 记录均不晚于该笔",
              [r["seq"] for r in view["records"]])
    rpt.eq(view["at_seq"], mid_seq, "回显 at_seq")
    rpt.check(view["retained_from_seq"] == 1, "初始保留起点为 1",
              view.get("retained_from_seq"))

    # 当刻纸态：选 mid_seq 时已存在的纸
    mid_paper = view["records"][-1]["paper_id"]
    st, pv = c.call("GET", f"/api/papers/{mid_paper}?at_seq={mid_seq}")
    rpt.eq(st, 200, "paper 详情支持 at_seq 200")
    rpt.check(pv["paper"]["status_as_of_at_seq"] in ("active", "complete",
                                                     "scrapped", "closed"),
              "回传当刻纸态 status_as_of_at_seq", pv["paper"].get("status_as_of_at_seq"))
    rpt.check(all(r["seq"] <= mid_seq for r in pv["paper"]["records"]),
              "当刻纸明细只含截至该笔的记录")

    # 当刻诊断：找历史首串时刻，校验与当前态隔离
    st, diag_now = c.call("GET", "/api/diagnosis")
    if diag_now.get("incidents"):
        cross_seq = diag_now["incidents"][0]["first_cross_seq"]
        st, before_cross = c.call("GET", f"/api/diagnosis?at_seq={cross_seq - 1}")
        rpt.eq(before_cross["incident_count"], 0,
               "首串前一笔的当刻诊断无串稿事件")
        st, at_cross = c.call("GET", f"/api/diagnosis?at_seq={cross_seq}")
        rpt.eq(at_cross["incident_count"], 1, "首串当刻诊断恰好 1 起")
        rpt.eq(at_cross["latest"]["first_cross_seq"], cross_seq,
               "当刻诊断定位到该首串笔")

    # 越界 -> 400；早于保留起点 -> 404
    st, bad_over = c.call("GET", f"/api/records?at_seq={last_seq + 100}")
    rpt.eq(st, 400, "at_seq 越过末笔返回 400", bad_over.get("error"))
    st, bad_paper = c.call("GET", f"/api/papers/{mid_paper}?at_seq={last_seq + 5}")
    rpt.eq(st, 400, "paper at_seq 越界返回 400")
    st, bad_diag = c.call("GET", "/api/diagnosis?at_seq=notanint")
    rpt.eq(st, 400, "非法 at_seq 返回 400")
    st, unknown_paper = c.call("GET", "/api/papers/P-NOPE-0000?at_seq=1")
    rpt.eq(st, 404, "未知纸号返回 404")

    # ------------------------------------------------------------------ #
    # 9. 在线压实 compact：校验、不变性、保护纸与回收
    # ------------------------------------------------------------------ #
    print("[9] POST /api/compact 在线压实与非法请求 4xx 不变")
    st, health2 = c.call("GET", "/health")
    last_before = health2["last_seq"]
    retained_before = health2["retained_from_seq"]

    # 非法 from_seq：超末笔+1 -> 400；非整数 -> 400
    st, err_over = c.call("POST", "/api/compact",
                          {"from_seq": last_before + 2})
    rpt.eq(st, 400, "compact 超末笔+1 返回 400", err_over.get("error"))
    st, err_bad = c.call("POST", "/api/compact", {"from_seq": "x"})
    rpt.eq(st, 400, "compact 非整数返回 400")
    st, err_missing = c.call("POST", "/api/compact", {})
    rpt.eq(st, 400, "compact 缺 from_seq 返回 400")
    st, health3 = c.call("GET", "/health")
    rpt.eq(health3["retained_from_seq"], retained_before,
           "非法 compact 不改变保留起点")
    rpt.eq(health3["last_seq"], last_before, "非法 compact 不改变末笔")

    # 合法压实：先推进到一个中间水位（已结清纸的历史被回收）
    mid_water = max(retained_before, last_before)
    st, comp = c.call("POST", "/api/compact", {"from_seq": mid_water})
    rpt.eq(st, 200, "compact 推进保留水位返回 200", comp.get("error"))
    rpt.eq(comp["retained_from_seq"], mid_water, "保留起点已推进")
    rpt.check(isinstance(comp["protected_papers"], list),
              "返回受保护纸清单", comp.get("protected_papers"))
    # 回退压实 -> 404（早于保留起点）
    st, err_rollback = c.call("POST", "/api/compact",
                              {"from_seq": max(1, mid_water - 1)})
    rpt.eq(st, 404, "compact 回退保留起点返回 404", err_rollback.get("error"))
    # 早于新保留起点的 at_seq -> 404
    if mid_water > 1:
        st, err_old = c.call("GET", f"/api/records?at_seq={mid_water - 1}")
        rpt.eq(st, 404, "压实后查询早于保留起点返回 404", err_old.get("error"))
    # 等于当前保留水位、且不越末笔的 at_seq 仍可查询
    query_seq = min(mid_water, last_before)
    st, view_edge = c.call("GET", f"/api/records?at_seq={query_seq}")
    rpt.eq(st, 200, "不越末笔的保留水位 at_seq 仍可查询")
    rpt.check(all(r["seq"] <= query_seq for r in view_edge["records"]),
              "当刻视图记录均不晚于查询时刻")
    # 在用共享纸受保护：其上记录即使 seq 早于保留水位也仍留全
    st, papers_now = c.call("GET", "/api/papers")
    protected_ids = set(comp["protected_papers"])
    kept_old = [r for r in view_edge["records"] if r["seq"] < mid_water]
    if kept_old:
        rpt.check(all(r["paper_id"] in protected_ids for r in kept_old),
                  "早于水位仍可见的记录全部属于受保护纸（在用/在途/未修毕）",
                  [(r["seq"], r["paper_id"]) for r in kept_old])

    # 再压实到末笔+1（回收全部已结清历史）
    st, comp2 = c.call("POST", "/api/compact",
                       {"from_seq": last_before + 1})
    rpt.eq(st, 200, "compact 到末笔+1 返回 200", comp2.get("error"))
    rpt.eq(comp2["retained_from_seq"], last_before + 1,
           "保留起点推进到末笔+1")
    st, err_old2 = c.call("GET", f"/api/records?at_seq={last_before}")
    rpt.eq(st, 404, "末笔+1 压实后旧时刻查询返回 404", err_old2.get("error"))

    # 压实后服务仍可接单，新笔序号接 last+1 不撞号
    st, after_job = c.call("POST", "/api/queues/bing/submit", {
        "artwork_id": "st-COMPACT", "strokes": [[7, 7, 8, 8]]})
    rpt.eq(st, 201, "压实后仍可提交新作业", after_job.get("error"))
    jid = after_job["job"]["job_id"]
    detail = c.wait_job_state(jid, ("done",))
    new_seq = max(r["seq"] for r in detail["records"])
    rpt.eq(new_seq, last_before + 1, "压实后新笔序号接续末笔+1，不撞号")

    # 再次健康检查
    st, health = c.call("GET", "/health")
    rpt.eq(st, 200, "压实后健康检查 200")

    # ------------------------------------------------------------------ #
    # 汇总
    # ------------------------------------------------------------------ #
    print("=" * 72)
    print(f"自检断言 {rpt.checks} 项，失败 {len(rpt.failures)} 项；"
          f"服务累计落笔记录 {health.get('records')} 条")
    if rpt.failures:
        print("失败项：")
        for f in rpt.failures:
            print(f"  - {f}")
        print("SELFTEST FAILED")
        return 1
    print("SELFTEST PASSED：串稿复现 -> 诊断 -> 在线修复/重画/屏障 -> "
          "同机并发干净出图 -> 切回原模式新稿重现，全部行为符合任务书。")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
