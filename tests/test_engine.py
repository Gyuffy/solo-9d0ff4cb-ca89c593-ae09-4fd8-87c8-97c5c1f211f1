"""引擎层单元测试（不依赖 HTTP / 第三方库）。

运行：``python3 -m unittest discover -s tests -v``
"""

import os
import sys
import time
import unittest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from app.engine import Engine  # noqa: E402


def wait_until(predicate, timeout=3.0, interval=0.01):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return True
        time.sleep(interval)
    return predicate()


class EngineScenarioTests(unittest.TestCase):
    def setUp(self):
        self.engine = Engine(stroke_delay=0.0)

    def tearDown(self):
        self.engine.stop()

    def test_seed_topology_has_two_machines_and_three_queues(self):
        self.assertEqual(set(self.engine.machines), {"M1", "M2"})
        self.assertEqual(set(self.engine.queues), {"jia", "yi", "bing"})
        self.assertEqual(self.engine.queues["jia"].machine_id, "M1")
        self.assertEqual(self.engine.queues["yi"].machine_id, "M1")
        self.assertEqual(self.engine.queues["bing"].machine_id, "M2")
        self.assertEqual(self.engine.mode, "original")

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

        # 旧排队笔画全部被屏障拦截，且没有出现在任何新纸上
        # A 剩 index 2/3 两笔，B（2 笔、pause_after=0）剩 index 1 一笔 -> 共 3
        self.assertTrue(wait_until(lambda: len(e.blocked) >= 3))
        self.assertEqual(len(e.blocked), 3)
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


if __name__ == "__main__":
    unittest.main(verbosity=2)
