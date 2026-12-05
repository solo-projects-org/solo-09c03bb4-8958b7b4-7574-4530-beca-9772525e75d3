"""回测与影响记录补建。

业务背景
--------
区县按「街道 × UTC 日」每天出日报（空报也发）。若某街道日的有效明细在日报
发出之后才发生变化（改派、撤回等），就要补发一次。把日报统一延后 N 天发出，
则「事件日次日 UTC 零点 + N 天」截数时刻之前登记的变化都能并进当次日报，
从而少补发。本模块基于留档批次回算各延迟档位下的补发次数。

核心语义（与需求逐条对应）
--------------------------
1. 按每个告警号的**最高修订**还原每个受理批生效前/后的有效明细；只登记
   「有变化的街道 × UTC 日」。改派换日同时计新旧归属，撤回只计旧归属；
   同批同街道同日只记一次。
2. 批内中间状态、迟到旧版（不高于现行最高修订）、原样重传（不产生新留档）
   和退回批一律不计——回放按批次顺序把 alarm_entries 套进自建的最高修订
   状态机，天然满足这些排除规则。
3. 影响记录增量落库（bt_impact_records），并记录已处理水位（bt_build_state）。
   旧库无需重报即可补建；补建与后续回测复用已算记录，**不重扫已处理批次**；
   后台线程串行推进，重启后接着补建。
4. 每档以「事件日次日 UTC 零点 + N 天」为截数时刻；参考批的登记时刻不得早于
   任一截数时刻，否则该回测请求无效（HTTP 400）。
5. 统计参考批号以内、截数时刻**之后**登记的批次所导致的各街道日补发次数，
   汇总补发总次数与受影响街道日数。固定参考批号时结果只依赖已落库的留档，
   可复算。
6. 补建未完成时回测返回 building（HTTP 202）与进度，绝不把未补齐的结果当完整。
"""
from __future__ import annotations

import sqlite3
import threading
from datetime import date, datetime, timedelta, timezone
from typing import Any

from .validation import ValidationError

# 补建水位键：已处理到的最大受理批号
WATERMARK_KEY = "last_processed_batch_id"

_BACKTEST_SCHEMA = """
CREATE TABLE IF NOT EXISTS bt_build_state (
    key         TEXT PRIMARY KEY,
    value       TEXT NOT NULL,
    updated_at  TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS bt_alarm_heads (
    alarm_no        TEXT PRIMARY KEY,
    head_revision   INTEGER NOT NULL,
    action          TEXT NOT NULL,
    street          TEXT,
    event_date      TEXT
);
CREATE TABLE IF NOT EXISTS bt_impact_records (
    batch_id        INTEGER NOT NULL REFERENCES batches(batch_id),
    street          TEXT NOT NULL,
    event_date      TEXT NOT NULL,
    change_type     TEXT NOT NULL CHECK (change_type IN ('add', 'move', 'withdraw', 'content')),
    created_at      TEXT NOT NULL,
    PRIMARY KEY (batch_id, street, event_date)
);
CREATE INDEX IF NOT EXISTS idx_bt_impact_lookup
    ON bt_impact_records (event_date, batch_id);
"""


class BacktestError(ValidationError):
    """回测请求参数非法。"""


def _now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def _parse_utc_iso(text: str) -> datetime:
    return datetime.fromisoformat(text).astimezone(timezone.utc)


def cutoff_iso(event_day: date, delay_days: int) -> str:
    """事件日次日 UTC 零点 + N 天，返回 UTC ISO 时刻字符串。"""
    cutoff = datetime(
        event_day.year, event_day.month, event_day.day, tzinfo=timezone.utc
    ) + timedelta(days=1 + delay_days)
    return cutoff.isoformat()


class BacktestStore:
    """影响记录补建 + 回测统计，复用主库 SQLite 连接。"""

    def __init__(self, store: Any):
        self.store = store
        self._worker_lock = threading.Lock()
        self._stop_event = threading.Event()
        self._thread: threading.Thread | None = None

    # ---------- 建表 / 状态 ----------
    def init_tables(self) -> None:
        with self.store._connect() as conn:
            conn.executescript(_BACKTEST_SCHEMA)
            conn.commit()

    def get_watermark(self, conn) -> int:
        row = conn.execute(
            "SELECT value FROM bt_build_state WHERE key=?", (WATERMARK_KEY,)
        ).fetchone()
        return int(row["value"]) if row is not None else 0

    def _set_watermark(self, conn, batch_id: int) -> None:
        conn.execute(
            "INSERT INTO bt_build_state(key, value, updated_at) VALUES (?, ?, ?) "
            "ON CONFLICT(key) DO UPDATE SET value=excluded.value, updated_at=excluded.updated_at",
            (WATERMARK_KEY, str(batch_id), _now_iso()),
        )

    def build_progress(self) -> dict:
        """补建进度：已处理到哪个受理批、当前最大受理批是多少。"""
        with self.store._connect() as conn:
            watermark = self.get_watermark(conn)
            row = conn.execute(
                "SELECT COALESCE(MAX(batch_id), 0) AS max_id FROM batches WHERE status='accepted'"
            ).fetchone()
            max_accepted = int(row["max_id"])
            total = conn.execute(
                "SELECT COUNT(*) AS c FROM batches WHERE status='accepted'"
            ).fetchone()["c"]
            done = conn.execute(
                "SELECT COUNT(DISTINCT batch_id) AS c FROM bt_impact_records"
            ).fetchone()["c"]
        return {
            "watermark_batch_id": watermark,
            "latest_accepted_batch_id": max_accepted,
            "accepted_batch_total": total,
            "processed_batch_total": done,
            "complete": watermark >= max_accepted,
        }

    # ---------- 增量补建（回放） ----------
    def process_pending_batches(self, max_batches: int | None = None) -> int:
        """把水位之后的受理批按批号顺序回放，登记影响记录。

        每批一个独立事务；返回本次处理的批次数。已处理批次永不重扫。
        线程锁保证后台补建与手动触发/测试互不重叠。
        """
        if not self._worker_lock.acquire(blocking=False):
            return 0
        processed = 0
        try:
            while max_batches is None or processed < max_batches:
                conn = sqlite3.connect(self.store.db_path, timeout=30)
                conn.row_factory = sqlite3.Row
                try:
                    conn.execute("PRAGMA journal_mode=WAL")
                    watermark = self.get_watermark(conn)
                    row = conn.execute(
                        "SELECT batch_id FROM batches WHERE status='accepted' AND batch_id>? "
                        "ORDER BY batch_id LIMIT 1",
                        (watermark,),
                    ).fetchone()
                    if row is None:
                        break
                    batch_id = row["batch_id"]
                    entries = [
                        dict(r)
                        for r in conn.execute(
                            "SELECT alarm_no, revision, action, street, event_time "
                            "FROM alarm_entries WHERE batch_id=? ORDER BY alarm_no, revision",
                            (batch_id,),
                        )
                    ]
                    self._replay_one_batch(conn, batch_id, entries)
                finally:
                    conn.close()
                processed += 1
            return processed
        finally:
            self._worker_lock.release()

    def _replay_one_batch(
        self, conn: sqlite3.Connection, batch_id: int, entries: list[dict]
    ) -> None:
        """单批回放：自建最高修订状态机，对比批生效前后的街道日归属。"""
        conn.execute("BEGIN IMMEDIATE")
        try:
            # 二次确认水位，并发下绝不重复处理同一批
            if self.get_watermark(conn) >= batch_id:
                conn.rollback()
                return

            distinct_alarms: list[str] = []
            seen_alarms: set[str] = set()
            for e in entries:
                if e["alarm_no"] not in seen_alarms:
                    seen_alarms.add(e["alarm_no"])
                    distinct_alarms.append(e["alarm_no"])

            # 1) 快照批生效前各相关告警的街道日归属
            before: dict[str, tuple[str, str] | None] = {
                alarm: self._head_street_day(conn, alarm) for alarm in distinct_alarms
            }

            # 2) 把本批条目套进最高修订状态机，记录真正推进了头部的告警
            advanced: set[str] = set()
            for e in entries:
                if self._apply_entry(conn, e):
                    advanced.add(e["alarm_no"])

            # 3) 对比批生效后的归属，收集有变化的街道日（同街道日自动去重）
            changes: set[tuple[str, str, str]] = set()
            for alarm in distinct_alarms:
                old_sd = before[alarm]
                new_sd = self._head_street_day(conn, alarm)
                if alarm not in advanced:
                    continue  # 全是迟到旧版：最高修订未动，不产生变化
                if old_sd == new_sd:
                    # 街道日归属不变但最高修订被推进：声级/时刻/修订等明细内容变化
                    if new_sd is not None:
                        changes.add((new_sd[0], new_sd[1], "content"))
                    continue
                if old_sd is not None:
                    changes.add((old_sd[0], old_sd[1], "withdraw" if new_sd is None else "move"))
                if new_sd is not None:
                    changes.add((new_sd[0], new_sd[1], "add" if old_sd is None else "move"))

            for street, event_day, change_type in changes:
                conn.execute(
                    "INSERT OR IGNORE INTO bt_impact_records"
                    "(batch_id, street, event_date, change_type, created_at) "
                    "VALUES (?, ?, ?, ?, ?)",
                    (batch_id, street, event_day, change_type, _now_iso()),
                )
            self._set_watermark(conn, batch_id)
            conn.commit()
        except Exception:
            conn.rollback()
            raise

    def _head_street_day(self, conn, alarm_no: str) -> tuple[str, str] | None:
        row = conn.execute(
            "SELECT street, event_date FROM bt_alarm_heads WHERE alarm_no=?",
            (alarm_no,),
        ).fetchone()
        if row is None or row["street"] is None:
            return None
        return row["street"], row["event_date"]

    def _apply_entry(self, conn, entry: dict) -> bool:
        """把一条留档套进回测状态机；只有更高修订才推进头部，返回是否推进。"""
        alarm_no, revision = entry["alarm_no"], entry["revision"]
        head = conn.execute(
            "SELECT head_revision FROM bt_alarm_heads WHERE alarm_no=?", (alarm_no,)
        ).fetchone()
        if head is not None and revision <= head["head_revision"]:
            return False  # 迟到旧版：不推进最高修订，不产生变化
        if entry["action"] == "upsert":
            event_day = _parse_utc_iso(entry["event_time"]).date().isoformat()
            conn.execute(
                "INSERT INTO bt_alarm_heads(alarm_no, head_revision, action, street, event_date) "
                "VALUES (?, ?, 'upsert', ?, ?) ON CONFLICT(alarm_no) DO UPDATE SET "
                "head_revision=excluded.head_revision, action='upsert', "
                "street=excluded.street, event_date=excluded.event_date",
                (alarm_no, revision, entry["street"], event_day),
            )
        else:
            conn.execute(
                "INSERT INTO bt_alarm_heads(alarm_no, head_revision, action, street, event_date) "
                "VALUES (?, ?, 'withdraw', NULL, NULL) ON CONFLICT(alarm_no) DO UPDATE SET "
                "head_revision=excluded.head_revision, action='withdraw', street=NULL, event_date=NULL",
                (alarm_no, revision),
            )
        return True

    # ---------- 后台补建线程 ----------
    def start_background_worker(self, interval_seconds: float = 1.0) -> None:
        if self._thread is not None and self._thread.is_alive():
            return
        self._stop_event.clear()

        def _loop() -> None:
            while not self._stop_event.is_set():
                try:
                    self.process_pending_batches()
                except Exception:
                    # 补建失败不能影响报送服务；下个周期从同一水位重试
                    pass
                self._stop_event.wait(interval_seconds)

        thread = threading.Thread(target=_loop, name="bt-backfill", daemon=True)
        thread.start()
        self._thread = thread

    def stop_background_worker(self) -> None:
        self._stop_event.set()

    # ---------- 回测统计 ----------
    def run_backtest(
        self,
        start_day: str,
        end_day: str,
        delays: list[int],
        ref_batch_id: int | None,
    ) -> dict:
        # 参数校验
        try:
            d0 = date.fromisoformat(start_day)
            d1 = date.fromisoformat(end_day)
        except (ValueError, TypeError) as exc:
            raise BacktestError(f"UTC 日期格式应为 YYYY-MM-DD：{exc}") from exc
        if d0 > d1:
            raise BacktestError("起始 UTC 日期不能晚于结束 UTC 日期")
        if not delays:
            raise BacktestError("至少选择一个延迟天数")
        if any((isinstance(n, bool) or not isinstance(n, int) or n < 0) for n in delays):
            raise BacktestError("延迟天数必须是非负整数")
        delays = sorted(set(delays))

        with self.store._connect() as conn:
            # 参考批：默认最新受理批
            if ref_batch_id is None:
                row = conn.execute(
                    "SELECT batch_id, created_at FROM batches WHERE status='accepted' "
                    "ORDER BY batch_id DESC LIMIT 1"
                ).fetchone()
                if row is None:
                    raise BacktestError("尚无受理批，无法回测")
                ref_batch_id = row["batch_id"]
                ref_created_at = row["created_at"]
            else:
                row = conn.execute(
                    "SELECT status, created_at FROM batches WHERE batch_id=?",
                    (ref_batch_id,),
                ).fetchone()
                if row is None:
                    raise BacktestError(f"参考受理批号 {ref_batch_id} 不存在")
                if row["status"] != "accepted":
                    raise BacktestError(f"参考受理批号 {ref_batch_id} 是退回批，不能作为参考批")
                ref_created_at = row["created_at"]

            watermark = self.get_watermark(conn)
            if watermark < ref_batch_id:
                return {
                    "status": "building",
                    "progress": self.build_progress(),
                    "message": "影响记录仍在补建中，请稍后重试",
                }

            # 落在选定 UTC 日段、且由参考批以内批次导致的影响记录
            impact_rows = [
                dict(r)
                for r in conn.execute(
                    "SELECT i.batch_id, i.street, i.event_date, i.change_type, "
                    "b.created_at AS registered_at "
                    "FROM bt_impact_records i JOIN batches b ON b.batch_id=i.batch_id "
                    "WHERE i.batch_id<=? AND i.event_date BETWEEN ? AND ? "
                    "ORDER BY i.event_date, i.street, i.batch_id",
                    (ref_batch_id, d0.isoformat(), d1.isoformat()),
                )
            ]

        # 参考批登记时刻不得早于任一（实际参与统计的）截数时刻
        max_cutoff: datetime | None = None
        for r in impact_rows:
            for n in delays:
                cut = _parse_utc_iso(cutoff_iso(date.fromisoformat(r["event_date"]), n))
                if max_cutoff is None or cut > max_cutoff:
                    max_cutoff = cut
        ref_dt = _parse_utc_iso(ref_created_at)
        if max_cutoff is not None and ref_dt < max_cutoff:
            raise BacktestError(
                f"参考批 {ref_batch_id} 的登记时刻 {ref_dt.isoformat()} 早于最晚截数时刻 "
                f"{max_cutoff.isoformat()}（事件日次日 UTC 零点 + 最大延迟 {max(delays)} 天），"
                "该回测无效：请减小延迟、缩短日段或改用更晚的参考批"
            )

        tiers: list[dict] = []
        for n in delays:
            reissues: list[dict] = []
            street_days: set[tuple[str, str]] = set()
            per_day: dict[str, int] = {}
            for r in impact_rows:
                event_day = date.fromisoformat(r["event_date"])
                cut = _parse_utc_iso(cutoff_iso(event_day, n))
                registered = _parse_utc_iso(r["registered_at"])
                # 截数之后登记 -> 该街道日需补发；同批同街道同日已在落库前去重
                if registered > cut:
                    reissues.append(
                        {
                            "street": r["street"],
                            "event_date": r["event_date"],
                            "batch_id": r["batch_id"],
                            "registered_at": r["registered_at"],
                            "cutoff_at": cut.isoformat(),
                            "change_type": r["change_type"],
                        }
                    )
                    street_days.add((r["street"], r["event_date"]))
                    per_day[r["event_date"]] = per_day.get(r["event_date"], 0) + 1
            tiers.append(
                {
                    "delay_days": n,
                    "reissue_total": len(reissues),
                    "affected_street_day_count": len(street_days),
                    "reissues": reissues,
                    "reissue_by_event_date": [
                        {"event_date": d, "count": per_day[d]} for d in sorted(per_day)
                    ],
                }
            )

        # 相邻档差值：延后一天能再少补发多少次
        for i, tier in enumerate(tiers):
            tier["saved_vs_prev_tier"] = (
                None if i == 0 else tiers[i - 1]["reissue_total"] - tier["reissue_total"]
            )

        return {
            "status": "complete",
            "request": {
                "start_date": d0.isoformat(),
                "end_date": d1.isoformat(),
                "delays": delays,
                "ref_batch_id": ref_batch_id,
            },
            "reference_batch": {
                "batch_id": ref_batch_id,
                "registered_at": ref_created_at,
            },
            "impact_record_count": len(impact_rows),
            "tiers": tiers,
        }
