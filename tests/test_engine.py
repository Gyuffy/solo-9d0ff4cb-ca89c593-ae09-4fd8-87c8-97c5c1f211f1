"""引擎层单元测试（不依赖 HTTP / 第三方库）。

运行：``python -m unittest discover -s tests -v``

覆盖：串稿诊断、在线修复/重画/换纸屏障、M2 原纸续画、切回重现、
末笔暂停、复位、at_seq 当刻视图、在线压实（含保护纸与非法参数）、
WAL 崩溃恢复（半写截断 / 坏帧再同步）、撤单长跑的内存与磁盘预算。
"""

import os
import shutil
import sys
import tempfile
import time
import unittest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from app.engine import (  # noqa: E402
    Engine, SeqOutOfRange, SeqOutOfRetention)
from app.store import Persistence  # noqa: E402


def wait_until(predicate, timeout=5.0, interval=0.01):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return True
        time.sleep(interval)
    return predicate()


class EngineTestCase(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.mkdtemp(prefix="plotter-test-")
        self.data_dir = os.path.join(self._tmp, "data")
        self.engine = Engine(stroke_delay=0.0, data_dir=self.data_dir)

    def tearDown(self):
        self.engine.stop()
        shutil.rmtree(self._tmp, ignore_errors=True)

    def freeze_dispatch(self):
        self.engine.machine_pause("M1")
        self.engine.machine_pause("M2")
        time.sleep(0.05)


class EngineScenarioTests(EngineTestCase):
    def test_seed_topology_has_two_machines_and_three_queues(self):
        e = self.engine
        self.assertEqual(set(e.machines), {"M1", "M2"})
        self.assertEqual(set(e.queues), {"jia", "yi", "bing"})
        self.assertEqual(e.queues["jia"].machine_id, "M1")
        self.assertEqual(e.queues["yi"].machine_id, "M1")
        self.assertEqual(e.queues["bing"].machine_id, "M2")
        self.assertEqual(e.mode, "original")
        self.assertEqual(e.retained_from_seq, 1)

    def test_cross_diagnosis_and_repair_redraw_barrier(self):
        e = self.engine
        a = e.submit("jia", {
            "artwork_id": "A", "pause_after": 1,
            "strokes": [[0, 0, 10, 0], [10, 0, 10, 10],
                        [10, 10, 0, 10], [0, 10, 0, 0]],
        })
        self.assertTrue(wait_until(
            lambda: e.get_job(a.id)["state"] == "paused"))
        b = e.submit("yi", {
            "artwork_id": "B", "pause_after": 0,
            "strokes": [{"x1": 2, "y1": 2, "x2": 4, "y2": 2},
                        {"x1": 4, "y1": 2, "x2": 4, "y2": 4}],
        })
        self.assertTrue(wait_until(
            lambda: e.get_job(b.id)["state"] == "paused"))

        diag = e.diagnosis()
        self.assertEqual(diag["incident_count"], 1)
        inc = diag["latest"]
        self.assertEqual(inc["machine_id"], "M1")
        self.assertEqual(inc["paper_id"], a.paper_id)
        self.assertEqual(a.paper_id, b.paper_id)
        self.assertEqual(inc["involved_artwork_ids"], ["A", "B"])
        self.assertEqual(inc["first_cross_stroke"]["artwork_id"], "B")
        self.assertEqual(inc["first_cross_position"], {"x": 2.0, "y": 2.0})
        self.assertTrue(inc["primary_unfinished_when_crossed"])

        result = e.enable_repair(wait_timeout=5)
        self.assertEqual(result["mode"], "repaired")
        self.assertEqual([p["paper_id"] for p in result["scrapped_papers"]],
                         [a.paper_id])
        redraw = {j["artwork_id"]: j for j in result["redraw_jobs"]}
        self.assertEqual(set(redraw), {"A", "B"})
        for art, count in (("A", 4), ("B", 2)):
            rj = redraw[art]
            self.assertEqual(rj["state"], "done")
            self.assertEqual(rj["drawn_count"], count)
            paper = e.get_paper(rj["paper_id"])
            self.assertEqual(paper["status"], "complete")
            self.assertEqual(paper["artwork_ids"], [art])
            self.assertEqual(
                [r["stroke_index"] for r in paper["records"]],
                list(range(count)))
            self.assertNotIn(rj["paper_id"], (a.paper_id, b.paper_id))

        # 旧排队笔画由屏障聚合拦截（A 剩 2 笔、B 剩 1 笔，共 3 笔），
        # 且没有出现在任何新纸上。
        self.assertTrue(wait_until(
            lambda: sum(x.stroke_count for x in e.blocked) >= 3))
        self.assertEqual(sum(x.stroke_count for x in e.blocked), 3)
        blocked_papers = {ev.paper_id for ev in e.blocked}
        self.assertTrue(blocked_papers <= {a.paper_id, b.paper_id})
        for r in e.records:
            if r.paper_id in {rj["paper_id"] for rj in redraw.values()}:
                self.assertNotIn(r.job_id, {a.id, b.id})

        # 同机修复后并发新稿 -> 各一张干净图
        d = e.submit("jia", {"artwork_id": "D", "pause_after": 0,
                             "strokes": [[0, 0, 1, 0], [1, 0, 1, 1]]})
        self.assertTrue(wait_until(
            lambda: e.get_job(d.id)["state"] == "paused"))
        ev = e.submit("yi", {"artwork_id": "E",
                             "strokes": [[5, 5, 6, 5], [6, 5, 6, 6]]})
        self.assertTrue(wait_until(
            lambda: e.get_job(ev.id)["state"] == "done"))
        e.resume_job(d.id)
        self.assertTrue(wait_until(
            lambda: e.get_job(d.id)["state"] == "done"))
        self.assertNotEqual(d.paper_id, ev.paper_id)
        self.assertEqual(e.get_paper(d.paper_id)["artwork_ids"], ["D"])
        self.assertEqual(e.get_paper(ev.paper_id)["artwork_ids"], ["E"])

    def test_clean_machine_two_job_stays_on_original_paper(self):
        e = self.engine
        c = e.submit("bing", {"artwork_id": "C", "pause_after": 0,
                              "strokes": [[0, 0, 3, 0], [3, 0, 3, 3]]})
        self.assertTrue(wait_until(
            lambda: e.get_job(c.id)["state"] == "paused"))
        original_paper = c.paper_id
        e.enable_repair(wait_timeout=5)  # 只处置 M1（本测试未制造串稿 -> 0 起）
        e.resume_job(c.id)
        self.assertTrue(wait_until(
            lambda: e.get_job(c.id)["state"] == "done"))
        self.assertEqual(e.get_job(c.id)["paper_id"], original_paper)
        paper = e.get_paper(original_paper)
        self.assertEqual(paper["artwork_ids"], ["C"])
        self.assertEqual([r["stroke_index"] for r in paper["records"]],
                         [0, 1])

    def test_switch_back_reproduces_cross_with_new_artworks(self):
        e = self.engine
        e.set_mode("repaired")  # 无串稿可处置
        e.set_mode("original")
        new_shared = e.machines["M1"].shared_paper_id
        a2 = e.submit("jia", {"artwork_id": "A2", "pause_after": 0,
                              "strokes": [[0, 0, 8, 0], [8, 0, 8, 8]]})
        self.assertTrue(wait_until(
            lambda: e.get_job(a2.id)["state"] == "paused"))
        b2 = e.submit("yi", {"artwork_id": "B2", "pause_after": 0,
                             "strokes": [[3, 3, 4, 3], [4, 3, 4, 4]]})
        self.assertTrue(wait_until(
            lambda: e.get_job(b2.id)["state"] == "paused"))
        self.assertEqual(b2.paper_id, new_shared)
        self.assertEqual(a2.paper_id, new_shared)
        inc = e.diagnosis()["latest"]
        self.assertEqual(inc["incident_id"], f"X-{new_shared}")
        self.assertEqual(inc["involved_artwork_ids"], ["A2", "B2"])
        self.assertEqual(inc["first_cross_position"], {"x": 3.0, "y": 3.0})

    def test_pause_after_last_stroke_waits_then_resume_completes(self):
        e = self.engine
        e.set_mode("repaired")  # 修复模式下作业绑定独立纸，收尾时纸张 complete
        j = e.submit("jia", {"artwork_id": "LAST", "pause_after": 1,
                             "strokes": [[0, 0, 1, 0], [1, 0, 1, 1]]})
        self.assertTrue(wait_until(
            lambda: e.get_job(j.id)["state"] == "paused"))
        detail = e.get_job(j.id)
        self.assertEqual(detail["drawn_count"], 2)
        self.assertEqual(detail["paused_after"]["stroke_index"], 1)
        paper_id = j.paper_id
        self.assertEqual(e.get_paper(paper_id)["status"], "active")
        e.resume_job(j.id)
        self.assertTrue(wait_until(
            lambda: e.get_job(j.id)["state"] == "done"))
        self.assertEqual(e.get_paper(paper_id)["status"], "complete")

    def test_reset_restores_seed(self):
        e = self.engine
        e.submit("jia", {"strokes": [[0, 0, 1, 1]]})
        self.assertTrue(wait_until(lambda: len(e.records) == 1))
        e.reset()
        self.assertEqual(len(e.records), 0)
        self.assertEqual(len(e.jobs), 0)
        self.assertEqual(e.mode, "original")
        self.assertEqual(set(e.queues), {"jia", "yi", "bing"})
        self.assertEqual(e.retained_from_seq, 1)
        self.assertEqual(e._record_seq, 0)


class CancelFastPathTests(EngineTestCase):
    def test_cancel_aggregates_remaining_strokes_without_dispatch_churn(self):
        e = self.engine
        e.set_mode("repaired")
        j = e.submit("jia", {"artwork_id": "CAN", "pause_after": 0,
                             "strokes": [[i, i, i + 1, i + 1]
                                         for i in range(20)]})
        self.assertTrue(wait_until(
            lambda: e.get_job(j.id)["state"] == "paused"))
        self.assertEqual(e.jobs[j.id].drawn_count, 1)
        t0 = time.monotonic()
        e.cancel_job(j.id)
        self.assertLess(time.monotonic() - t0, 1.0)  # 撤单立即返回，不空转运笔
        job = e.jobs[j.id]
        self.assertEqual(job.state, "cancelled")
        self.assertEqual(job.blocked_count, 19)
        self.assertEqual(len(e.blocked), 1)            # 一条聚合事件
        ev = e.blocked[0]
        self.assertEqual(ev.stroke_from, 1)
        self.assertEqual(ev.stroke_to, 19)
        self.assertTrue(ev.aggregated)
        self.assertEqual(ev.reason, "job-cancelled")
        # 纸上只有已确认的第 1 笔，余笔不落纸
        recs = [r for r in e.records if r.paper_id == j.paper_id]
        self.assertEqual([r.stroke_index for r in recs], [0])
        # 专属纸随撤单关闭
        self.assertEqual(e.papers[j.paper_id].status, "closed")


class AtSeqViewTests(EngineTestCase):
    def _make_cross(self):
        e = self.engine
        a = e.submit("jia", {"artwork_id": "A", "pause_after": 1,
                             "strokes": [[0, 0, 10, 0], [10, 0, 10, 10],
                                         [10, 10, 0, 10]]})
        b = e.submit("yi", {"artwork_id": "B", "pause_after": 0,
                            "strokes": [[2, 2, 4, 2], [4, 2, 4, 4]]})
        self.assertTrue(wait_until(
            lambda: e.get_job(b.id)["state"] == "paused"))
        return a, b

    def test_records_at_seq_is_point_in_time(self):
        e = self.engine
        a, b = self._make_cross()
        # 此刻 3 条记录（A0,B0,A1 的某种轮转序），记录数确定
        total = e._record_seq
        self.assertGreaterEqual(total, 3)
        view = e.view_records(1)
        self.assertEqual([r["seq"] for r in view["records"]], [1])
        self.assertEqual(view["at_seq"], 1)
        self.assertEqual(view["retained_from_seq"], 1)
        full = e.view_records(total)
        self.assertEqual(len(full["records"]), total)
        # 后续运笔不影响当刻视图
        e.resume_job(a.id)
        e.resume_job(b.id)
        self.assertTrue(wait_until(
            lambda: e.jobs[a.id].state == "done"
            and e.jobs[b.id].state == "done"))
        view1 = e.view_records(1)
        self.assertEqual([r["seq"] for r in view1["records"]], [1])

    def test_paper_at_seq_reflects_then_status_and_records(self):
        e = self.engine
        a, b = self._make_cross()
        pid = a.paper_id
        view = e.view_paper(pid, 1)
        self.assertEqual(view["status_as_of_at_seq"], "active")
        self.assertEqual(len(view["records"]), 1)
        with self.assertRaises(SeqOutOfRange):
            e.view_paper(pid, e._record_seq + 10)
        with self.assertRaises(SeqOutOfRetention):
            e.view_paper(pid, 0)

    def test_diagnosis_at_seq_isolates_later_repair(self):
        e = self.engine
        a, b = self._make_cross()
        cross_seq = e.diagnosis()["latest"]["first_cross_seq"]
        before = e.view_diagnosis(cross_seq - 1)
        self.assertEqual(before["incident_count"], 0)
        at = e.view_diagnosis(cross_seq)
        self.assertEqual(at["incident_count"], 1)
        self.assertEqual(at["latest"]["paper_id"], a.paper_id)
        # 修复（标废 + 重画）不改变当刻诊断
        e.enable_repair(wait_timeout=5)
        at2 = e.view_diagnosis(cross_seq)
        self.assertEqual(at2["incident_count"], 1)
        self.assertEqual(
            at2["latest"]["first_cross_position"],
            at["latest"]["first_cross_position"])
        # 非整数 at_seq -> 400 类错误
        with self.assertRaises(ValueError):
            e.view_diagnosis("not-a-number")

    def test_at_seq_unknown_paper_is_404(self):
        e = self.engine
        with self.assertRaises(KeyError):
            e.view_paper("P-NOPE-9999", 1)


class CompactTests(EngineTestCase):
    def test_compact_validation_and_idempotency(self):
        e = self.engine
        e.set_mode("repaired")
        j = e.submit("jia", {"artwork_id": "J",
                             "strokes": [[0, 0, 1, 1], [1, 1, 2, 2]]})
        self.assertTrue(wait_until(lambda: e.jobs[j.id].state == "done"))
        last = e._record_seq
        # 越界 / 回退 / 非整数
        with self.assertRaises(SeqOutOfRange):
            e.compact(last + 2)
        with self.assertRaises(ValueError):
            e.compact("x")
        # 首次压实到 1 合法（当前保留起点就是 1）
        r = e.compact(1)
        self.assertEqual(r["retained_from_seq"], 1)
        # 不能回退到水位之前
        with self.assertRaises(SeqOutOfRetention):
            e.compact(0)
        # 等于当前水位是合法幂等 no-op
        r2 = e.compact(1)
        self.assertEqual(r2["retained_from_seq"], 1)

    def test_compact_reclaims_settled_paper_but_protects_active(self):
        e = self.engine
        # 原模式共享纸：含已完成作业但仍是"在用共享纸" -> 保护，全记录保留
        j1 = e.submit("jia", {"artwork_id": "G1",
                              "strokes": [[0, 0, 1, 1]]})
        self.assertTrue(wait_until(lambda: e.jobs[j1.id].state == "done"))
        shared_pid = j1.paper_id
        # 修复模式下的专属纸：作业完成 -> 结清，可回收
        e.set_mode("repaired")
        j2 = e.submit("jia", {"artwork_id": "G2",
                              "strokes": [[2, 2, 3, 3], [3, 3, 4, 4]]})
        self.assertTrue(wait_until(lambda: e.jobs[j2.id].state == "done"))
        # 一个暂停的在途作业 -> 其纸受保护
        j3 = e.submit("yi", {"artwork_id": "G3", "pause_after": 0,
                             "strokes": [[5, 5, 6, 6], [6, 6, 7, 7]]})
        self.assertTrue(wait_until(lambda: e.jobs[j3.id].state == "paused"))
        last = e._record_seq
        r = e.compact(last + 1)
        protected = set(r["protected_papers"])
        self.assertIn(shared_pid, protected)          # 在用共享纸
        self.assertIn(j3.paper_id, protected)         # 含未完单
        self.assertNotIn(j2.paper_id, protected)      # 已结清专属纸
        # 共享纸与在途纸记录仍在；结清的 G2 纸记录被回收
        kept_papers = {r2.paper_id for r2 in e.records}
        self.assertIn(shared_pid, kept_papers)
        self.assertIn(j3.paper_id, kept_papers)
        self.assertNotIn(j2.paper_id, kept_papers)
        # 无用稿 G2 被回收，G1/G3 仍被引用
        self.assertNotIn("G2", e.artworks)
        self.assertIn("G1", e.artworks)
        self.assertIn("G3", e.artworks)
        # 作业台账保留
        self.assertEqual(e.jobs[j2.id].state, "done")

    def test_unremediated_cross_paper_is_protected(self):
        e = self.engine
        a = e.submit("jia", {"artwork_id": "A", "pause_after": 0,
                             "strokes": [[0, 0, 1, 0], [1, 0, 1, 1]]})
        b = e.submit("yi", {"artwork_id": "B", "pause_after": 0,
                            "strokes": [[2, 2, 3, 2]]})
        self.assertTrue(wait_until(
            lambda: e.jobs[b.id].state == "paused"))
        cross_pid = a.paper_id
        # 未修复直接压实：串稿纸未修毕 -> 全记录保护
        r = e.compact(e._record_seq + 1)
        self.assertIn(cross_pid, set(r["protected_papers"]))
        self.assertTrue(any(r2.paper_id == cross_pid for r2 in e.records))
        # 修复后该纸已修毕，可回收
        e.enable_repair(wait_timeout=5)
        r2 = e.compact(e._record_seq + 1)
        self.assertNotIn(cross_pid, set(r2["protected_papers"]))
        self.assertFalse(any(r2.paper_id == cross_pid for r2 in e.records))


class DurabilityTests(EngineTestCase):
    def test_torn_tail_is_discarded_and_state_recovers(self):
        e = self.engine
        a = e.submit("jia", {"artwork_id": "A", "pause_after": 1,
                             "strokes": [[0, 0, 1, 0], [1, 0, 1, 1],
                                         [1, 1, 0, 1]]})
        self.assertTrue(wait_until(
            lambda: e.get_job(a.id)["state"] == "paused"))
        self.freeze_dispatch()
        live = sorted(r.seq for r in e.records)
        e.stop()
        wal = os.path.join(self.data_dir, "journal.wal")
        size = os.path.getsize(wal)
        with open(wal, "r+b") as fh:
            fh.truncate(size - 7)               # 半写截断
        e2 = Engine(stroke_delay=0.0, data_dir=self.data_dir)
        self.assertEqual(sorted(r.seq for r in e2.records), live)
        # 暂停作业恢复后仍是暂停态
        self.assertEqual(e2.jobs[a.id].state, "paused")
        # 整机闸门持久化
        self.assertFalse(e2.machines["M1"].gate.is_set())
        e2.machine_resume("M1"); e2.machine_resume("M2")
        e2.resume_job(a.id)
        self.assertTrue(wait_until(
            lambda: e2.jobs[a.id].state == "done"))
        # 原纸续完，不重不漏
        idxs = sorted(r.stroke_index for r in e2.records
                      if r.job_id == a.id)
        self.assertEqual(idxs, [0, 1, 2])
        e2.stop()

    def test_corrupt_mid_stream_resyncs_to_later_frames(self):
        e = self.engine
        self.freeze_dispatch()
        e.stop()
        wal = os.path.join(self.data_dir, "journal.wal")
        # 插入坏帧，再用第二个引擎在其后写合法帧
        with open(wal, "ab") as fh:
            fh.write(b"PLO1\x00\x00\x00\x05hello" + b"\x00" * 32)
        e2 = Engine(stroke_delay=0.0, data_dir=self.data_dir)
        # 闸门暂停已随 WAL 持久化，重启后需显式恢复
        e2.machine_resume("M1"); e2.machine_resume("M2")
        before = e2._ev_seq
        j = e2.submit("bing", {"artwork_id": "R",
                               "strokes": [[1, 1, 2, 2]]})
        self.assertTrue(wait_until(lambda: e2.jobs[j.id].state == "done"))
        e2.stop()
        evs, discarded = Persistence._read_frames(wal)
        self.assertGreater(discarded, 0)
        # 坏帧之后的合法帧仍被重放
        e3 = Engine(stroke_delay=0.0, data_dir=self.data_dir)
        self.assertGreater(e3._ev_seq, before)
        self.assertIn("R", e3.artworks)
        self.assertEqual(e3.artworks["R"].stroke_count, 1)
        e3.stop()

    def test_redraw_job_resumes_on_original_paper_after_restart(self):
        e = self.engine
        a = e.submit("jia", {"artwork_id": "A", "pause_after": 1,
                             "strokes": [[0, 0, 1, 0], [1, 0, 1, 1],
                                         [1, 1, 0, 1], [0, 1, 0, 0]]})
        b = e.submit("yi", {"artwork_id": "B", "pause_after": 0,
                            "strokes": [[2, 2, 3, 2], [3, 2, 3, 3]]})
        self.assertTrue(wait_until(
            lambda: e.jobs[b.id].state == "paused"))
        e.enable_repair(wait_timeout=5)
        # 旧单 superseded；重画单已完成。强杀重启后状态一致、新纸无旧笔
        self.freeze_dispatch()
        e.stop()
        e2 = Engine(stroke_delay=0.0, data_dir=self.data_dir)
        self.assertEqual(e2.jobs[a.id].state, "superseded")
        self.assertEqual(e2.jobs[b.id].state, "superseded")
        redraws = [j for j in e2.jobs.values() if j.kind == "redraw"]
        self.assertTrue(redraws)
        for rj in redraws:
            self.assertEqual(rj.state, "done")
            arts = {r.artwork_id for r in e2.records
                    if r.paper_id == rj.paper_id}
            self.assertEqual(arts, {rj.artwork_id})  # 旧单余笔不混新纸
        e2.stop()

    def test_snapshot_compaction_survives_restart(self):
        e = self.engine
        e.set_mode("repaired")
        j = e.submit("jia", {"artwork_id": "S",
                             "strokes": [[i, i, i + 1, i + 1]
                                         for i in range(4)]})
        self.assertTrue(wait_until(lambda: e.jobs[j.id].state == "done"))
        last = e._record_seq
        e.compact(last + 1)
        self.assertEqual(e.retained_from_seq, last + 1)
        e.stop()
        self.assertTrue(os.path.exists(
            os.path.join(self.data_dir, "snapshot.json")))
        e2 = Engine(stroke_delay=0.0, data_dir=self.data_dir)
        self.assertEqual(e2.retained_from_seq, last + 1)
        self.assertEqual(len(e2.records), 0)
        self.assertEqual(e2.jobs[j.id].state, "done")
        with self.assertRaises(SeqOutOfRetention):
            e2.view_records(last)
        # 重启后新笔序号接 last+1
        j2 = e2.submit("yi", {"artwork_id": "T",
                              "strokes": [[9, 9, 8, 8]]})
        self.assertTrue(wait_until(lambda: e2.jobs[j2.id].state == "done"))
        self.assertEqual(e2.records[-1].seq, last + 1)
        e2.stop()


class MemoryBudgetTests(EngineTestCase):
    def test_long_cancel_workload_meets_budget(self):
        import resource
        rss = lambda: resource.getrusage(
            resource.RUSAGE_SELF).ru_maxrss / 1024.0
        e = self.engine
        idle = rss()
        e.set_mode("repaired")
        n_jobs, n_strokes = 50, 10000
        jobs = []
        for i in range(n_jobs):
            jobs.append(e.submit("jia", {
                "artwork_id": f"W{i:03d}", "pause_after": 0,
                "strokes": [[0, 0, 1, 1]] * n_strokes}))
        self.assertTrue(wait_until(
            lambda: all(e.jobs[j.id].state == "paused" for j in jobs),
            timeout=60))
        t0 = time.monotonic()
        for j in jobs:
            e.cancel_job(j.id)
        self.assertLess(time.monotonic() - t0, 2.0)  # 撤单不拖慢
        self.assertEqual(len(e.blocked), n_jobs)     # 聚合而非 50 万事件
        fin = [e.submit("yi", {"artwork_id": f"F{k}",
                               "strokes": [[0, 0, 1, 1]] * 5})
               for k in range(2)]
        self.assertTrue(wait_until(
            lambda: all(e.jobs[j.id].state == "done" for j in fin),
            timeout=30))
        self.assertEqual(e._record_seq, n_jobs + 10)
        r = e.compact(51)
        self.assertEqual(r["retained_from_seq"], 51)
        self.assertEqual(len(e.records), 10)
        total = 0
        for root, _, files in os.walk(self.data_dir):
            for name in files:
                total += os.path.getsize(os.path.join(root, name))
        self.assertLessEqual(total, 4 * 1024 * 1024)     # 数据目录 <= 4 MiB
        self.assertLessEqual(rss() - idle, 32.0)         # RSS 增量 <= 32 MiB


if __name__ == "__main__":
    unittest.main(verbosity=2)
