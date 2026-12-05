"""Flask 入口：网页表单 + JSON API 共用同一套存储逻辑。"""
from __future__ import annotations

import json

from flask import Flask, jsonify, render_template, request

from . import config
from .backtest import BacktestError, BacktestStore
from .storage import BatchRejected, NoiseStore
from .validation import ACTION_UPSERT, ACTION_WITHDRAW, ValidationError


def create_app() -> Flask:
    app = Flask(__name__)
    store = NoiseStore()
    store.init_db()
    backtest = BacktestStore(store)
    backtest.init_tables()
    app.extensions["noise_store"] = store
    app.extensions["backtest_store"] = backtest
    if config.BACKTEST_WORKER_ENABLED:
        backtest.start_background_worker(config.BACKTEST_WORKER_INTERVAL)

    def _parse_payload():
        """同时支持 application/json 与网页表单（表单里放 JSON 文本）。"""
        if request.is_json:
            return request.get_json(force=False, silent=False)
        form = request.form.get("records", "").strip()
        if not form:
            raise ValidationError("请在文本框中粘贴 JSON 记录数组")
        try:
            return json.loads(form)
        except json.JSONDecodeError as exc:
            raise ValidationError(f"JSON 解析失败：{exc}") from exc

    def _wants_json() -> bool:
        return request.is_json or request.path.startswith("/api/")

    @app.get("/")
    def index():
        return render_template("index.html")

    @app.post("/submit")
    @app.post("/api/submit")
    def submit_upsert():
        return _handle_submit(ACTION_UPSERT)

    @app.post("/submit/withdraw")
    @app.post("/api/submit/withdraw")
    def submit_withdraw():
        return _handle_submit(ACTION_WITHDRAW)

    @app.post("/api/query")
    def api_query_only():
        result = _handle_query()
        if isinstance(result, tuple):
            return result
        return jsonify(result), 200

    def _handle_submit(action: str):
        try:
            payload = _parse_payload()
            result = store.submit_batch(action, payload)
        except (ValidationError, BatchRejected) as exc:
            status = 409 if isinstance(exc, BatchRejected) and exc.rejected else 400
            if _wants_json():
                return jsonify({"status": "rejected", "error": str(exc)}), status
            return render_template("index.html", error=str(exc), active_tab=action), status
        if _wants_json():
            return jsonify(result), 200
        return render_template(
            "index.html",
            message=json.dumps(result, ensure_ascii=False, indent=2),
            active_tab=action,
        )

    def _handle_query():
        street = request.values.get("street", "")
        utc_date = request.values.get("utc_date", "")
        try:
            return store.query(street, utc_date)
        except ValidationError as exc:
            if _wants_json():
                return jsonify({"error": str(exc)}), 400
            return render_template("index.html", error=str(exc), active_tab="query"), 400

    @app.route("/query", methods=["GET", "POST"])
    def query():
        if request.method == "GET":
            return render_template("index.html", active_tab="query")
        result = _handle_query()
        if isinstance(result, tuple):  # 错误响应
            return result
        if _wants_json():
            return jsonify(result), 200
        return render_template("index.html", query_result=result, active_tab="query")

    @app.get("/state")
    def state():
        return render_template("state.html", state=store.state(), progress=backtest.build_progress())

    @app.get("/api/state")
    def api_state():
        return jsonify({**store.state(), "backtest_progress": backtest.build_progress()})

    # ---------- 回测 ----------
    def _parse_backtest_params():
        start_date = request.values.get("start_date", "").strip()
        end_date = request.values.get("end_date", "").strip()
        raw_delays = request.values.get("delays", "").strip()
        raw_ref = request.values.get("ref_batch_id", "").strip()

        delays: list[int] = []
        for token in raw_delays.replace(",", " ").split():
            try:
                n = int(token)
            except ValueError as exc:
                raise BacktestError(f"延迟天数必须是非负整数，收到 {token!r}") from exc
            delays.append(n)

        ref_batch_id = None
        if raw_ref:
            try:
                ref_batch_id = int(raw_ref)
            except ValueError as exc:
                raise BacktestError(f"参考受理批号必须是整数，收到 {raw_ref!r}") from exc
        return start_date, end_date, delays, ref_batch_id

    @app.route("/backtest", methods=["GET", "POST"])
    def backtest_page():
        result = None
        error = None
        latest_batch = backtest.build_progress()["latest_accepted_batch_id"]
        if request.method == "POST":
            try:
                start_date, end_date, delays, ref_batch_id = _parse_backtest_params()
                result = backtest.run_backtest(start_date, end_date, delays, ref_batch_id)
            except BacktestError as exc:
                error = str(exc)
        return render_template(
            "backtest.html",
            result=result,
            error=error,
            progress=backtest.build_progress(),
            latest_batch=latest_batch,
        )

    @app.post("/api/backtest")
    def api_backtest():
        try:
            start_date, end_date, delays, ref_batch_id = _parse_backtest_params()
            result = backtest.run_backtest(start_date, end_date, delays, ref_batch_id)
        except BacktestError as exc:
            return jsonify({"status": "rejected", "error": str(exc)}), 400
        # 补建未完成：明确返回 202，绝不把未补齐的结果当完整
        http_status = 202 if result.get("status") == "building" else 200
        return jsonify(result), http_status

    @app.get("/api/backtest/progress")
    def api_backtest_progress():
        return jsonify(backtest.build_progress())

    @app.post("/api/backtest/backfill")
    def api_backtest_backfill():
        """手动触发一轮补建（主要供自测/运维使用），返回处理批次数与进度。"""
        processed = backtest.process_pending_batches()
        return jsonify({"processed": processed, "progress": backtest.build_progress()})

    @app.get("/healthz")
    def healthz():
        return jsonify({"status": "ok"})

    return app
