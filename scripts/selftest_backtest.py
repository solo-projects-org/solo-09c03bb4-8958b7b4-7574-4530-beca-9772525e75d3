"""回测 / 影响记录补建端到端自测（python -I scripts/selftest_backtest.py）。

覆盖：
 1. 手工构造改派/换日/撤回/内容变化/迟到旧版/原样重传/退回批，核对影响记录语义
 2. 同批同街道同日只记一次；改派换日计新旧归属；撤回计旧归属
 3. 各延迟档位补发次数、受影响街道日数、相邻档减少量（手算对照）
 4. 截数时刻 = 事件日次日 UTC 零点 + N 天；边界（恰好截数时刻登记）不计
 5. 参考批登记时刻早于截数时刻 -> 400
 6. 固定参考批号结果可复算；退回批号/不存在批号 -> 400；默认参考批=最新
 7. 增量补建：不重扫已处理批次、重启续建、报送并行不漏不重、未补齐返回 202
 8. UTC 日段过滤；空报语义（街道日被清空/新增也算变化）
 9. 回测页与各 API 路由可渲染
"""
import os
import shutil
import sys
import tempfile
import unittest
from datetime import datetime, timezone

# 本机无系统级 pip 时，允许从仓库内 .pydeps 引导依赖；容器内无此目录则跳过
_DEPS = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), ".pydeps")
if os.path.isdir(_DEPS) and _DEPS not in sys.path:
    sys.path.insert(0, _DEPS)
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from app import create_app  # noqa: E402
from app import config  # noqa: E402


def upsert(alarm_no, rev, street, ts, level):
    return {
        "alarm_no": alarm_no,
        "revision": rev,
        "street": street,
        "event_time": ts,
        "sound_level": level,
    }


class BacktestTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.mkdtemp(prefix="noise-bt-")
        os.environ["NOISE_DATA_DIR"] = self.tmp
        os.environ["NOISE_DB_PATH"] = os.path.join(self.tmp, "noise.sqlite3")
        os.environ["NOISE_PARQUET_DIR"] = os.path.join(self.tmp, "parquet")
        os.environ["NOISE_FAULT_AFTER_WRITE"] = "0"
        os.environ["NOISE_BACKTEST_WORKER"] = "0"  # 手动推进，保证确定性
        import importlib

        importlib.reload(config)
        self.app = create_app()
        self.client = self.app.test_client()
        self.store = self.app.extensions["noise_store"]
        self.bt = self.app.extensions["backtest_store"]

    def tearDown(self):
        self.bt.stop_background_worker()
        shutil.rmtree(self.tmp, ignore_errors=True)

    def post(self, records, withdraw=False):
        path = "/submit/withdraw" if withdraw else "/submit"
        return self.client.post(path, json=records)

    def set_batch_time(self, batch_id, iso_text):
        """把受理批的登记时刻改成指定 UTC 时刻，便于手算截数边界。"""
        with self.store._connect() as conn:
            conn.execute("UPDATE batches SET created_at=? WHERE batch_id=?", (iso_text, batch_id))
            conn.commit()

    def backfill(self):
        return self.bt.process_pending_batches()

    def backtest(self, start, end, delays, ref=None):
        data = {"start_date": start, "end_date": end, "delays": " ".join(map(str, delays))}
        if ref is not None:
            data["ref_batch_id"] = ref
        return self.client.post("/api/backtest", data=data)

    def impact_rows(self):
        with self.store._connect() as conn:
            return [
                (r["batch_id"], r["street"], r["event_date"], r["change_type"])
                for r in conn.execute(
                    "SELECT batch_id, street, event_date, change_type "
                    "FROM bt_impact_records ORDER BY batch_id, street, event_date"
                )
            ]

    # ---------- 1. 影响记录语义：改派换日/撤回/内容/迟到旧版/重复/退回 ----------
    def test_01_impact_semantics(self):
        # b1：A1 朝阳门 12-05；A2 朝阳门 12-05
        r = self.post([
            upsert("A1", 1, "朝阳门街道", "2026-12-05T08:00:00Z", 70.0),
            upsert("A2", 1, "朝阳门街道", "2026-12-05T09:00:00Z", 71.0),
        ])
        b1 = r.get_json()["batch_id"]
        # b2：A1 改派到建国门、换日 12-06（rev=2）
        r = self.post([upsert("A1", 2, "建国门街道", "2026-12-06T08:30:00Z", 73.5)])
        b2 = r.get_json()["batch_id"]
        # b3：A2 同街道同日仅声级变化（rev=2）
        r = self.post([upsert("A2", 2, "朝阳门街道", "2026-12-05T09:05:00Z", 99.9)])
        b3 = r.get_json()["batch_id"]
        # b4：撤回 A2（rev=3）
        r = self.post([{"alarm_no": "A2", "revision": 3}], withdraw=True)
        b4 = r.get_json()["batch_id"]
        # b5：A9 先到高修订 rev=2
        r = self.post([upsert("A9", 2, "海淀街道", "2026-12-07T08:00:00Z", 55.0)])
        b5 = r.get_json()["batch_id"]
        # b6：A9 迟到旧版 rev=1（低修订），不推进最高修订，不产生影响
        r = self.post([upsert("A9", 1, "海淀街道", "2026-12-04T08:00:00Z", 50.0)])
        self.assertEqual(r.get_json()["status"], "accepted")
        # b2 原样重传 -> duplicate，不产生新留档、不产生受理批
        r = self.post([upsert("A1", 2, "建国门街道", "2026-12-06T08:30:00Z", 73.5)])
        self.assertEqual(r.get_json()["status"], "duplicate")
        # 退回批（同号同修订冲突），不受理
        r = self.post([upsert("A1", 2, "建国门街道", "2026-12-06T08:30:00Z", 1.1)])
        self.assertEqual(r.status_code, 409)

        processed = self.backfill()
        # 只有 b1..b6 六个受理批被回放（duplicate/退回不产生受理批）
        self.assertEqual(processed, 6)
        rows = self.impact_rows()
        expected = [
            # b1：两个新增，同街道同日 -> 只记一次
            (b1, "朝阳门街道", "2026-12-05", "add"),
            # b2：改派换日，旧归属 move + 新归属 move（查询按街道 Unicode 序）
            (b2, "建国门街道", "2026-12-06", "move"),
            (b2, "朝阳门街道", "2026-12-05", "move"),
            # b3：街道日不变，内容变化
            (b3, "朝阳门街道", "2026-12-05", "content"),
            # b4：撤回只计旧归属
            (b4, "朝阳门街道", "2026-12-05", "withdraw"),
            # b5：A9 初次进入（rev=2）即现行有效明细
            (b5, "海淀街道", "2026-12-07", "add"),
            # b6：迟到旧版，无影响记录
        ]
        self.assertEqual(rows, expected)

        # 再跑一次补建：水位已到顶，不重扫
        self.assertEqual(self.backfill(), 0)
        self.assertEqual(self.impact_rows(), expected)

    # ---------- 2. 同批同街道同日只记一次（多告警同街道日 + 双向变化） ----------
    def test_02_same_batch_street_day_dedup(self):
        r = self.post([
            upsert("B1", 1, "街道S", "2026-12-10T01:00:00Z", 60.0),
            upsert("B2", 1, "街道S", "2026-12-10T02:00:00Z", 61.0),
            upsert("B3", 1, "街道T", "2026-12-10T03:00:00Z", 62.0),
        ])
        b1 = r.get_json()["batch_id"]
        # 同批把 B1/B2 一起改派到街道T（同街道日），街道S 12-10 只应记一条
        r = self.post([
            upsert("B1", 2, "街道T", "2026-12-11T01:00:00Z", 63.0),
            upsert("B2", 2, "街道T", "2026-12-11T02:00:00Z", 64.0),
        ])
        b2 = r.get_json()["batch_id"]
        self.backfill()
        rows = self.impact_rows()
        self.assertEqual(rows, [
            (b1, "街道S", "2026-12-10", "add"),
            (b1, "街道T", "2026-12-10", "add"),
            (b2, "街道S", "2026-12-10", "move"),
            (b2, "街道T", "2026-12-11", "move"),
        ])

    # ---------- 3. 补发次数手算 + 档位对比 ----------
    def test_03_reissue_counts_by_tier(self):
        # 事件日统一 12-05；截数：N=0 -> 12-06 00:00，N=1 -> 12-07 00:00，N=3 -> 12-09 00:00
        r = self.post([upsert("C1", 1, "街道S", "2026-12-05T08:00:00Z", 70.0)])
        b1 = r.get_json()["batch_id"]
        self.set_batch_time(b1, "2026-12-05T20:00:00+00:00")  # 初次登记，无前置变化
        r = self.post([upsert("C1", 2, "街道S", "2026-12-05T08:10:00Z", 71.0)])
        b2 = r.get_json()["batch_id"]
        self.set_batch_time(b2, "2026-12-06T12:00:00+00:00")  # N=0 截数后，N=1 截数前
        r = self.post([upsert("C1", 3, "街道S", "2026-12-05T08:20:00Z", 72.0)])
        b3 = r.get_json()["batch_id"]
        self.set_batch_time(b3, "2026-12-08T12:00:00+00:00")  # N=1 截数后，N=3 截数前
        r = self.post([{"alarm_no": "C1", "revision": 4}], withdraw=True)
        b4 = r.get_json()["batch_id"]
        self.set_batch_time(b4, "2026-12-20T12:00:00+00:00")  # 全部截数后
        self.backfill()

        resp = self.backtest("2026-12-05", "2026-12-05", [0, 1, 3])
        self.assertEqual(resp.status_code, 200, resp.data)
        body = resp.get_json()
        self.assertEqual(body["status"], "complete")
        tiers = {t["delay_days"]: t for t in body["tiers"]}
        # b2,b3,b4 三次街道日变化；N=0 三次都在截数后 -> 3；N=1 剩 b3,b4 -> 2；N=3 剩 b4 -> 1
        self.assertEqual(tiers[0]["reissue_total"], 3)
        self.assertEqual(tiers[1]["reissue_total"], 2)
        self.assertEqual(tiers[3]["reissue_total"], 1)
        # 始终是同一个街道日
        for t in body["tiers"]:
            self.assertEqual(t["affected_street_day_count"], 1 if t["reissue_total"] else 0)
        # 相邻档减少量
        self.assertEqual(tiers[0]["saved_vs_prev_tier"], None)
        self.assertEqual(tiers[1]["saved_vs_prev_tier"], 1)
        self.assertEqual(tiers[3]["saved_vs_prev_tier"], 1)
        # 明细里的截数时刻手算对照
        n0 = tiers[0]["reissues"]
        self.assertEqual(n0[0]["cutoff_at"], "2026-12-06T00:00:00+00:00")
        self.assertEqual({x["batch_id"] for x in n0}, {b2, b3, b4})
        self.assertEqual({x["batch_id"] for x in tiers[3]["reissues"]}, {b4})

    # ---------- 4. 边界：恰好截数时刻登记不计补发 ----------
    def test_04_exact_cutoff_boundary(self):
        r = self.post([upsert("D1", 1, "街道S", "2026-12-05T08:00:00Z", 70.0)])
        b1 = r.get_json()["batch_id"]
        r = self.post([upsert("D1", 2, "街道S", "2026-12-05T09:00:00Z", 71.0)])
        b2 = r.get_json()["batch_id"]
        # 恰好等于 N=0 截数时刻（12-06 00:00 UTC）：不晚于截数 -> 不计
        self.set_batch_time(b2, "2026-12-06T00:00:00+00:00")
        self.backfill()
        resp = self.backtest("2026-12-05", "2026-12-05", [0])
        tiers = {t["delay_days"]: t for t in resp.get_json()["tiers"]}
        self.assertEqual(tiers[0]["reissue_total"], 0)

        # 晚一秒 -> 计 1 次
        self.set_batch_time(b2, "2026-12-06T00:00:01+00:00")
        resp = self.backtest("2026-12-05", "2026-12-05", [0])
        tiers = {t["delay_days"]: t for t in resp.get_json()["tiers"]}
        self.assertEqual(tiers[0]["reissue_total"], 1)

    # ---------- 5. 参考批登记时刻早于截数 -> 400 ----------
    def test_05_ref_batch_too_early_rejected(self):
        r = self.post([upsert("E1", 1, "街道S", "2026-12-05T08:00:00Z", 70.0)])
        b1 = r.get_json()["batch_id"]
        r = self.post([upsert("E1", 2, "街道S", "2026-12-05T09:00:00Z", 71.0)])
        b2 = r.get_json()["batch_id"]
        self.set_batch_time(b2, "2026-12-06T12:00:00+00:00")
        self.backfill()
        # N=3 的截数是 12-09 00:00；参考批 b2 登记于 12-06，早于截数
        resp = self.backtest("2026-12-05", "2026-12-05", [3], ref=b2)
        self.assertEqual(resp.status_code, 400)
        self.assertIn("截数时刻", resp.get_json()["error"])
        # 同一参考批用 N=0（截数 12-06 00:00，早于登记时刻）则合法
        resp = self.backtest("2026-12-05", "2026-12-05", [0], ref=b2)
        self.assertEqual(resp.status_code, 200, resp.data)
        # 不存在的批号 / 退回批号
        resp = self.backtest("2026-12-05", "2026-12-05", [0], ref=9999)
        self.assertEqual(resp.status_code, 400)
        bad = self.post([upsert("E1", 2, "街道S", "2026-12-05T09:00:00Z", 1.0)])
        rejected_id = [
            x["batch_id"] for x in self.store.state()["batches"] if x["status"] == "rejected"
        ][0]
        resp = self.backtest("2026-12-05", "2026-12-05", [0], ref=rejected_id)
        self.assertEqual(resp.status_code, 400)

    # ---------- 6. 固定参考批可复算 + 默认最新 + 日段过滤 ----------
    def test_06_reproducible_and_range_filter(self):
        r = self.post([upsert("F1", 1, "街道S", "2026-12-05T08:00:00Z", 70.0)])
        b1 = r.get_json()["batch_id"]
        r = self.post([upsert("F1", 2, "街道S", "2026-12-06T08:00:00Z", 71.0)])  # 换日
        b2 = r.get_json()["batch_id"]
        r = self.post([upsert("F1", 3, "街道S", "2026-12-07T08:00:00Z", 72.0)])  # 再换日
        b3 = r.get_json()["batch_id"]
        for bid in (b1, b2, b3):
            self.set_batch_time(bid, "2026-12-20T00:00:00+00:00")
        self.backfill()

        # 固定参考批 b2：b3 的影响不得计入
        resp = self.backtest("2026-12-01", "2026-12-31", [0], ref=b2)
        body1 = resp.get_json()
        self.assertEqual(body1["request"]["ref_batch_id"], b2)
        impact_batches = {x["batch_id"] for t in body1["tiers"] for x in t["reissues"]}
        self.assertTrue(impact_batches.issubset({b1, b2}))
        # 同样参数再来一次 -> 结果一致（可复算）
        body2 = self.backtest("2026-12-01", "2026-12-31", [0], ref=b2).get_json()
        self.assertEqual(body1, body2)

        # 默认参考批 = 最新受理批 b3
        resp = self.backtest("2026-12-01", "2026-12-31", [0])
        self.assertEqual(resp.get_json()["request"]["ref_batch_id"], b3)

        # 日段只取 12-06：只看得到 b2 落到 12-06 的新归属与 12-05 旧归属均不在段内的部分
        resp = self.backtest("2026-12-06", "2026-12-06", [0])
        body = resp.get_json()
        days = {x["event_date"] for t in body["tiers"] for x in t["reissues"]}
        self.assertTrue(days.issubset({"2026-12-06"}))

    # ---------- 7. 增量补建：不重扫、重启续建、202 不完整、补齐后完整 ----------
    def test_07_incremental_backfill_and_building(self):
        r = self.post([upsert("G1", 1, "街道S", "2026-12-05T08:00:00Z", 70.0)])
        b1 = r.get_json()["batch_id"]
        r = self.post([upsert("G1", 2, "街道S", "2026-12-05T09:00:00Z", 71.0)])
        b2 = r.get_json()["batch_id"]
        # 登记时刻放到全部截数之后，避免“参考批早于截数”规则干扰本用例
        for bid in (b1, b2):
            self.set_batch_time(bid, "2026-12-20T00:00:00+00:00")

        # 一次只补一批
        self.assertEqual(self.bt.process_pending_batches(max_batches=1), 1)
        progress = self.bt.build_progress()
        self.assertEqual(progress["watermark_batch_id"], b1)
        self.assertFalse(progress["complete"])
        # 未补齐：回测返回 202 building
        resp = self.backtest("2026-12-05", "2026-12-05", [0], ref=b2)
        self.assertEqual(resp.status_code, 202)
        self.assertEqual(resp.get_json()["status"], "building")
        # 参考批 b1 已在水位内：可以完整回测
        resp = self.backtest("2026-12-05", "2026-12-05", [0], ref=b1)
        self.assertEqual(resp.status_code, 200)

        # 模拟重启：新建 BacktestStore，水位从 SQLite 恢复，接着补
        from app.backtest import BacktestStore

        bt2 = BacktestStore(self.store)
        bt2.init_tables()
        self.assertEqual(bt2.build_progress()["watermark_batch_id"], b1)
        self.assertEqual(bt2.process_pending_batches(), 1)
        self.assertEqual(bt2.build_progress()["watermark_batch_id"], b2)
        self.assertTrue(bt2.build_progress()["complete"])
        # 无重复：影响记录主键 (batch_id, street, event_date) 唯一且水位未回退
        with self.store._connect() as conn:
            n = conn.execute("SELECT COUNT(*) AS c FROM bt_impact_records").fetchone()["c"]
            n_distinct = conn.execute(
                "SELECT COUNT(*) AS c FROM (SELECT DISTINCT batch_id, street, event_date FROM bt_impact_records)"
            ).fetchone()["c"]
        self.assertEqual(n, n_distinct)
        # 补齐后回测完整
        resp = self.backtest("2026-12-05", "2026-12-05", [0], ref=b2)
        self.assertEqual(resp.status_code, 200)
        self.assertEqual(resp.get_json()["status"], "complete")

    # ---------- 8. 补建期间继续报送：不漏不重 ----------
    def test_08_concurrent_submissions_during_backfill(self):
        r = self.post([upsert("H1", 1, "街道S", "2026-12-05T08:00:00Z", 70.0)])
        b1 = r.get_json()["batch_id"]
        self.bt.process_pending_batches(max_batches=1)
        # 补建中途又来两个受理批
        r = self.post([upsert("H1", 2, "街道S", "2026-12-05T09:00:00Z", 71.0)])
        b2 = r.get_json()["batch_id"]
        r = self.post([{"alarm_no": "H1", "revision": 3}], withdraw=True)
        b3 = r.get_json()["batch_id"]
        # 继续补建，剩余两批都被处理且只处理一次
        self.assertEqual(self.bt.process_pending_batches(), 2)
        self.assertEqual(self.bt.process_pending_batches(), 0)
        batches = sorted({row[0] for row in self.impact_rows()})
        self.assertEqual(batches, [b1, b2, b3])
        self.assertTrue(self.bt.build_progress()["complete"])

    # ---------- 9. 空报语义：街道日从有到无/从无到有都是变化 ----------
    def test_09_empty_report_street_day_appearance_disappearance(self):
        r = self.post([upsert("I1", 1, "街道S", "2026-12-05T08:00:00Z", 70.0)])
        b1 = r.get_json()["batch_id"]
        # 撤回 -> 街道S 12-05 变空报，withdraw 变化必须登记
        r = self.post([{"alarm_no": "I1", "revision": 2}], withdraw=True)
        b2 = r.get_json()["batch_id"]
        # 重新报送更高修订 -> 街道S 12-05 重新有数，add 变化
        r = self.post([upsert("I1", 3, "街道S", "2026-12-05T10:00:00Z", 80.0)])
        b3 = r.get_json()["batch_id"]
        self.backfill()
        self.assertEqual(self.impact_rows(), [
            (b1, "街道S", "2026-12-05", "add"),
            (b2, "街道S", "2026-12-05", "withdraw"),
            (b3, "街道S", "2026-12-05", "add"),
        ])

    # ---------- 10. 参数校验 ----------
    def test_10_param_validation(self):
        self.post([upsert("J1", 1, "街道S", "2026-12-05T08:00:00Z", 70.0)])
        self.backfill()
        bad_cases = [
            {"start_date": "2026-12-06", "end_date": "2026-12-05", "delays": "0"},        # 起>止
            {"start_date": "2026-12-05", "end_date": "2026-12-05", "delays": ""},         # 无延迟
            {"start_date": "2026-12-05", "end_date": "2026-12-05", "delays": "-1"},       # 负数
            {"start_date": "2026-12-05", "end_date": "2026-12-05", "delays": "1.5"},      # 非整数
            {"start_date": "12/05/2026", "end_date": "2026-12-05", "delays": "0"},        # 日期格式
            {"start_date": "2026-12-05", "end_date": "2026-12-05", "delays": "0", "ref_batch_id": "x"},
        ]
        for case in bad_cases:
            resp = self.client.post("/api/backtest", data=case)
            self.assertEqual(resp.status_code, 400, case)

    # ---------- 11. 多街道日补发汇总：总次数与受影响街道日数 ----------
    def test_11_aggregated_totals(self):
        r = self.post([
            upsert("K1", 1, "街道S", "2026-12-05T08:00:00Z", 70.0),
            upsert("K2", 1, "街道T", "2026-12-06T08:00:00Z", 70.0),
        ])
        b1 = r.get_json()["batch_id"]
        # 同批把两个告警都撤回：两个街道日各一次
        r = self.post([
            {"alarm_no": "K1", "revision": 2},
            {"alarm_no": "K2", "revision": 2},
        ], withdraw=True)
        b2 = r.get_json()["batch_id"]
        self.set_batch_time(b2, "2026-12-20T00:00:00+00:00")
        self.backfill()
        body = self.backtest("2026-12-01", "2026-12-31", [0]).get_json()
        tier = body["tiers"][0]
        # 补发 2 次，落在 2 个不同街道日
        self.assertEqual(tier["reissue_total"], 2)
        self.assertEqual(tier["affected_street_day_count"], 2)
        per_day = {d["event_date"]: d["count"] for d in tier["reissue_by_event_date"]}
        self.assertEqual(per_day, {"2026-12-05": 1, "2026-12-06": 1})

    # ---------- 12. 网页与路由 ----------
    def test_12_routes_render(self):
        self.assertEqual(self.client.get("/backtest").status_code, 200)
        self.assertEqual(self.client.get("/api/backtest/progress").status_code, 200)
        r = self.client.post("/api/backtest/backfill")
        self.assertEqual(r.status_code, 200)
        self.assertEqual(r.get_json()["processed"], 0)  # 空库
        self.assertEqual(self.client.get("/state").status_code, 200)
        # 无受理批时回测给 400 而不是 500
        resp = self.backtest("2026-12-05", "2026-12-05", [0])
        self.assertEqual(resp.status_code, 400)

    # ---------- 13. 后台 worker 自动补建（重启后接着补） ----------
    def test_13_background_worker(self):
        os.environ["NOISE_BACKTEST_WORKER"] = "1"
        import importlib

        importlib.reload(config)
        app2 = create_app()
        try:
            client2 = app2.test_client()
            client2.post("/submit", json=[upsert("W1", 1, "街道S", "2026-12-05T08:00:00Z", 70.0)])
            bt2 = app2.extensions["backtest_store"]
            # 等待后台线程把唯一一批补完
            import time

            deadline = time.monotonic() + 10
            while time.monotonic() < deadline and not bt2.build_progress()["complete"]:
                time.sleep(0.1)
            self.assertTrue(bt2.build_progress()["complete"])
        finally:
            app2.extensions["backtest_store"].stop_background_worker()
            os.environ["NOISE_BACKTEST_WORKER"] = "0"
            importlib.reload(config)

    # ---------- 14. 旧库补建：先有留档、后建回测表，不重报即可补齐 ----------
    def test_14_legacy_database_backfill_without_resubmit(self):
        # 先通过普通报送积累三个受理批（此时回测表虽已建，但不主动补建）
        ids = []
        ids.append(self.post([upsert("L1", 1, "街道S", "2026-12-05T08:00:00Z", 70.0)]).get_json()["batch_id"])
        ids.append(self.post([upsert("L1", 2, "街道S", "2026-12-05T09:00:00Z", 71.0)]).get_json()["batch_id"])
        ids.append(self.post([{"alarm_no": "L1", "revision": 3}], withdraw=True).get_json()["batch_id"])
        self.assertEqual(self.bt.build_progress()["watermark_batch_id"], 0)
        # 模拟“旧库补建”：删掉回测表后重新初始化（等价于新版本上线）
        with self.store._connect() as conn:
            conn.executescript(
                "DROP TABLE IF EXISTS bt_impact_records; "
                "DROP TABLE IF EXISTS bt_alarm_heads; DROP TABLE IF EXISTS bt_build_state;"
            )
            conn.commit()
        self.bt.init_tables()
        self.assertEqual(self.bt.build_progress()["watermark_batch_id"], 0)
        # 无需重报，一次补建全部追回
        self.assertEqual(self.bt.process_pending_batches(), 3)
        self.assertEqual(sorted({row[0] for row in self.impact_rows()}), sorted(ids))
        self.assertTrue(self.bt.build_progress()["complete"])


if __name__ == "__main__":
    unittest.main(verbosity=2)
