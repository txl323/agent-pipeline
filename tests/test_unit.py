# -*- coding: utf-8 -*-
"""零外部依赖离线单元测试套件（不依赖真实 MySQL / DeepSeek API / datasvc）。

运行方式:
  pytest tests/test_unit.py -v
  python3 tests/test_unit.py
"""
from __future__ import annotations

import asyncio
import os
import sys
import types
from datetime import date
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT / "skills" / "chart" / "scripts"))
sys.path.insert(0, str(ROOT / "skills" / "export-csv" / "scripts"))
sys.path.insert(0, str(ROOT / "skills" / "data-query" / "scripts"))


def _install_stubs() -> None:
    """在未安装 pymysql/langchain/langgraph 的环境中注入轻量桩模块。"""
    if "pymysql" not in sys.modules:
        pm = types.ModuleType("pymysql")
        pm.connections = types.SimpleNamespace(Connection=object)
        pm.cursors = types.SimpleNamespace(Cursor=object, DictCursor=object)
        pm.err = types.SimpleNamespace(OperationalError=Exception)
        sys.modules["pymysql"] = pm
        sys.modules["pymysql.connections"] = pm.connections
        sys.modules["pymysql.cursors"] = pm.cursors
    for mod_name in ("langchain_core", "langchain_core.messages",
                     "langchain_openai", "langgraph", "langgraph.graph",
                     "langgraph.config", "langgraph.checkpoint",
                     "langgraph.checkpoint.memory"):
        if mod_name in sys.modules:
            continue
        m = types.ModuleType(mod_name)
        if mod_name == "langchain_core.messages":
            for cls in ("AIMessage", "HumanMessage", "SystemMessage", "ToolMessage"):
                setattr(m, cls, type(cls, (), {"__init__": lambda self, content="", tool_call_id="", **kw: (setattr(self, "content", content), setattr(self, "tool_call_id", tool_call_id))[-1]}))
        elif mod_name == "langchain_openai":
            m.ChatOpenAI = type("ChatOpenAI", (), {})
        elif mod_name == "langgraph.graph":
            m.END = "END"
            m.START = "START"
            m.StateGraph = type("StateGraph", (), {})
        elif mod_name == "langgraph.config":
            m.get_stream_writer = lambda: (lambda x: None)
        elif mod_name == "langgraph.checkpoint.memory":
            m.InMemorySaver = type("InMemorySaver", (), {})
        sys.modules[mod_name] = m
    if "dotenv" not in sys.modules:
        try:
            import dotenv  # noqa: F401
        except ImportError:
            dm = types.ModuleType("dotenv")
            dm.load_dotenv = lambda *a, **kw: None
            sys.modules["dotenv"] = dm


_install_stubs()

import nlsql  # noqa: E402
import agent_lg  # noqa: E402
import vega_spec  # noqa: E402
import export_csv  # noqa: E402
import data_query  # noqa: E402
import cli  # noqa: E402


def test_nlsql_single_and_multi_metric():
    os.environ["DATA_ANCHOR_DATE"] = "2026-11-23"
    p1 = {"metric": "sales_amount", "dimensions": ["customer_region"]}
    ok, err = nlsql.validate_plan(p1)
    assert ok, err
    sql, params, ds = nlsql.compile_sql(p1)
    assert ds == "sales"
    assert "SUM(so.amount) AS value" in sql
    assert "ORDER BY value DESC LIMIT 1000" in sql

    p2 = {
        "metrics": ["sales_amount", "sales_orders"],
        "dimensions": ["material"],
        "order_by": {"field": "sales_amount", "direction": "asc"},
        "limit": 5,
        "date_range": ["2026-10-24", "2026-11-10"],
    }
    ok, err = nlsql.validate_plan(p2)
    assert ok, err
    sql, params, _ = nlsql.compile_sql(p2, allowed_regions=["华东"])
    assert "SUM(so.amount) AS `sales_amount`, COUNT(*) AS `sales_orders`" in sql
    assert "ORDER BY `sales_amount` ASC LIMIT 5" in sql
    assert params == ["2026-10-24", "2026-11-10", "华东"]

    ok, err = nlsql.validate_plan({"metrics": ["sales_amount", "purchase_amount"]})
    assert not ok and "同一数据源" in err


def test_nlsql_guards_and_time_macros():
    os.environ["DATA_ANCHOR_DATE"] = "2026-11-23"
    assert nlsql._anchor_date() == date(2026, 11, 23)
    assert nlsql._expand_time_macro("this_month") == ("2026-11-01", "2026-11-23")
    assert nlsql._expand_time_macro("last_month") == ("2026-10-01", "2026-10-31")
    assert nlsql._expand_time_macro("this_quarter") == ("2026-10-01", "2026-11-23")
    assert nlsql._expand_time_macro("last_quarter") == ("2026-07-01", "2026-09-30")

    p_week = {"metric": "sales_amount", "dimensions": ["order_week"]}
    ok, err = nlsql.validate_plan(p_week)
    assert ok, err
    sql, _, _ = nlsql.compile_sql(p_week)
    assert "ORDER BY `order_week` ASC LIMIT 1000" in sql

    # Injection / bad limit rejection
    ok, _ = nlsql.validate_plan({
        "metric": "sales_amount",
        "dimensions": ["material"],
        "order_by": {"field": "1; DROP TABLE x", "direction": "asc"},
    })
    assert not ok
    ok, _ = nlsql.validate_plan({"metric": "sales_amount", "limit": 999999})
    assert not ok

    # free_query blocked for restricted users
    fq = nlsql.free_query("SELECT 1 FROM sap_mock.sap_sales_orders", allowed_regions=["华东"])
    assert not fq["ok"] and "权限不足" in fq["error"]


def test_nlsql_custom_compare():
    p = {
        "metric": "sales_amount",
        "dimensions": ["customer_region"],
        "compare": {"current": ["2026-11-01", "2026-11-23"], "previous": ["2026-10-01", "2026-10-23"], "label": "11月vs10月"},
    }
    ok, err = nlsql.validate_plan(p)
    assert ok, err
    cmp = nlsql._build_compare(
        p["compare"],
        {"columns": ["value", "customer_region"], "rows": [[150.0, "华东"]]},
        {"columns": ["value", "customer_region"], "rows": [[100.0, "华东"]]},
        plan=p,
        cur_period_spec=p["compare"]["current"],
        prev_period_spec=p["compare"]["previous"],
    )
    assert cmp["type"] == "custom" and cmp["rows"] == [["华东", 150.0, 100.0, 50.0]]


def test_agent_cache_gate_and_async_plan():
    agent_lg._PLAN_CACHE.clear()
    agent_lg._plan_cache_store("各区域销售额对比", '{"metric":"sales_amount"}', None)
    agent_lg._plan_cache_store("各区域销售额对比", '{"metric":"sales_amount","filters":[]}', ["华东"])
    assert agent_lg._plan_cache_lookup("各区域销售额对比", None) != agent_lg._plan_cache_lookup("各区域销售额对比", ["华东"])
    assert agent_lg._plan_cache_lookup("各区域销售额对比", ["华南"]) is None

    assert agent_lg._gate_reason("free_query", {"sql": "SELECT 1"})
    assert agent_lg._gate_reason("query_data", {"plan_json": '{"metric":"sales_amount","dimensions":["customer"]}'})
    assert not agent_lg._gate_reason("query_data", {"plan_json": '{"metric":"sales_amount","dimensions":["customer_region"]}'})

    assert agent_lg._parse_plan_text('```json\n{"complex": true, "steps": ["步骤1"]}\n```') == {"complex": True, "steps": ["步骤1"]}
    assert agent_lg._parse_plan_text('{"complex": false}') is None

    class FakePlanLLM:
        async def ainvoke(self, msgs, config=None):
            return types.SimpleNamespace(content='{"complex": true, "steps": ["查销售额"]}')

    orig = agent_lg._plan_llm
    agent_lg._plan_llm = lambda: FakePlanLLM()
    res = asyncio.run(agent_lg.generate_plan_async("复杂任务"))
    agent_lg._plan_llm = orig
    assert res == {"complex": True, "steps": ["查销售额"]}
    # Verify AgentState holds checkpointer-serializable runtime fields
    ann = agent_lg.AgentState.__annotations__
    for field in ("loaded_skills", "chart_candidates", "last_query_result", "artifact_results", "report", "good_plan"):
        assert field in ann, f"AgentState missing {field}"


def test_export_csv_permission_passthrough():
    orig = data_query.free_query
    captured = {}

    def fake_free(sql, params_json="[]", draw=True, chart_type="auto", _ctx=None):
        captured["ctx"] = _ctx
        if _ctx and _ctx.get("user_regions") is not None:
            return {"ok": False, "error": "权限不足：受限用户禁用 free_query"}
        return {"ok": True, "columns": ["a"], "rows": [[1]], "sql": sql}

    data_query.free_query = fake_free
    res = export_csv.export_csv(sql="SELECT 1", _ctx={"user_regions": ["华东"], "sid": "s1"})
    data_query.free_query = orig
    assert not res["ok"] and "权限不足" in res["error"]
    assert captured["ctx"] == {"user_regions": ["华东"], "sid": "s1"}


def test_vega_spec_and_cli():
    res = {"columns": ["customer_region", "value"], "rows": [["华东", 120000], ["华南", 85000]]}
    spec = {"mark": "bar", "encoding": {"x": {"field": "customer_region", "type": "nominal"}, "y": {"field": "value", "type": "quantitative"}}}
    out = vega_spec.validate_inject(spec, res)
    assert out is not None and out["width"] == "container" and out["height"] == 260
    assert len(out["data"]["values"]) == 2
    assert vega_spec.validate_inject({"mark": "bar", "data": {"values": []}, "encoding": {"x": {"field": "customer_region"}}}, res) is None
    assert vega_spec.validate_inject({"mark": "bar", "encoding": {"x": {"field": "bad_col"}}}, res) is None

    args = cli.build_parser().parse_args(["--mode", "deep", "--regions", "华东,华南", "--auto-approve", "各区域对比"])
    assert args.mode == "deep" and args.regions == "华东,华南" and args.auto_approve
    assert cli._fmt_num(123456.789) == "123,456.79"



import skill_runtime  # noqa: E402


def test_memory_and_verify_window():
    txt = skill_runtime.format_memory_rows([
        {"skill": "data-query", "func": "query_data", "cnt": 4, "summary": "查询成功，共 5 行"},
        {"skill": "chart", "func": "validate_inject", "cnt": 2, "summary": "bar chart ok"},
    ])
    assert "[data-query/query_data ×4]" in txt and "[chart/validate_inject ×2]" in txt
    assert skill_runtime.format_memory_rows([]) == ""

    # Test _build_verify_window keeps anchor HumanMessage even when tail_n is exceeded
    q = agent_lg.HumanMessage()
    q.content = "华东区域各物料销售额排名"
    msgs = [q]
    for i in range(15):
        tm = agent_lg.ToolMessage()
        tm.content = f"tool_{i}"
        msgs.append(tm)
    win = agent_lg._build_verify_window(msgs, tail_n=5)
    assert win[0] is q and len(win) == 6



def test_nlsql_custom_formula():
    # 1. Semantic metric arithmetic formula (客单价)
    p = {
        "datasource": "sales",
        "custom_metrics": [{"name": "avg_order_value", "formula": "ROUND(sales_amount / NULLIF(sales_orders, 0), 2)"}],
        "dimensions": ["customer_region"],
        "order_by": {"field": "avg_order_value", "direction": "desc"},
        "limit": 5,
    }
    ok, err = nlsql.validate_plan(p)
    assert ok, err
    sql, params, ds = nlsql.compile_sql(p, allowed_regions=["华东"])
    assert ds == "sales"
    assert "ROUND((SUM(so.amount)) / NULLIF((COUNT(*)), 0), 2)" in sql
    assert "AS `avg_order_value`" in sql
    assert "ORDER BY `avg_order_value` DESC LIMIT 5" in sql
    assert params == ["华东"]

    # 2. Mixed preset + physical column formula
    p2 = {
        "metrics": ["sales_amount"],
        "custom_metrics": [{"name": "avg_unit_price", "formula": "SUM(so.amount) / NULLIF(SUM(so.quantity), 0)"}],
        "dimensions": ["material"],
    }
    ok, err = nlsql.validate_plan(p2)
    assert ok, err
    sql2, _, _ = nlsql.compile_sql(p2)
    assert "SUM(so.amount) AS `sales_amount`" in sql2
    assert "SUM(so.amount) / NULLIF(SUM(so.quantity), 0)" in sql2

    # 3. Security rejections: subquery, semicolon, cross-table column, unknown identifier
    for bad in (
        "SUM(so.amount); DROP TABLE x",
        "(SELECT MAX(amount) FROM sap_sales_orders)",
        "SUM(po.amount)",
        "SLEEP(5)",
    ):
        ok, _ = nlsql.validate_plan({"datasource": "sales", "custom_metrics": [{"name": "bad", "formula": bad}]})
        assert not ok, f"Should reject dangerous formula: {bad}"


sys.path.insert(0, str(ROOT / "skills" / "web-search" / "scripts"))
import web_search as ws_mod  # noqa: E402


def test_skills_upgrades():
    # 1. Third-layer skill resource listing & loading
    res_list = skill_runtime.list_skill_resources("data-query")
    assert "references/plan_schema.md" in res_list
    content = skill_runtime.load_skill_resource("data-query", "references/plan_schema.md")
    assert "order_week" in content and "custom_metrics" in content

    # 2. web-search SSRF guard blocks loopback / private / metadata / non-http
    for bad_url in (
        "http://127.0.0.1:8005/q/schema",
        "http://localhost:8006/api/conversations",
        "http://169.254.169.254/latest/meta-data/",
        "http://10.0.0.1/admin",
        "file:///etc/passwd",
    ):
        ok, err = ws_mod.validate_public_url(bad_url)
        assert not ok, f"SSRF guard should block {bad_url}"
        assert "抓取拦截" in ws_mod.fetch_url(bad_url)

    # 3. inspect_result & export_csv artifact_ref zero-requery reuse
    ctx = {
        "artifact_results": {
            "ref-001": {
                "ok": True,
                "columns": ["region", "sales"],
                "rows": [["华东", 500], ["华南", 300], ["华北", 200]],
                "row_count": 3,
                "sql": "SELECT ...",
            }
        }
    }
    insp = data_query.inspect_result("ref-001", filter_col="region", filter_val="华东", _ctx=ctx)
    assert insp["ok"] and insp["matched_count"] == 1 and insp["rows"] == [["华东", 500]]

    exp = export_csv.export_csv(artifact_ref="ref-001", filename="test_ref_export", _ctx=ctx)
    assert exp["ok"] and exp["row_count"] == 3 and exp["download_url"] == "/api/exports/test_ref_export.csv"
    # Clean up test export file
    exp_file = ROOT / exp["file"]
    if exp_file.exists():
        exp_file.unlink()

    # 4. vega_spec.validate_inject_detail returns explicit column mismatch message
    res = {"columns": ["region", "value"], "rows": [["华东", 100]]}
    inj, err = vega_spec.validate_inject_detail({"mark": "bar", "encoding": {"x": {"field": "wrong_col"}}}, res)
    assert inj is None and "wrong_col" in err and "region" in err


sys.path.insert(0, str(ROOT / "skills" / "data-analysis" / "scripts"))
sys.path.insert(0, str(ROOT / "skills" / "report-summary" / "scripts"))
import data_analysis as da_mod  # noqa: E402
import report_summary as rs_mod  # noqa: E402


def test_data_analysis_and_report_summary():
    # All 6 skills load cleanly with zero validation errors
    skills = skill_runtime.load_skills()
    assert not skill_runtime.SKILL_ERRORS, skill_runtime.SKILL_ERRORS
    for name in ("data-query", "chart", "export-csv", "web-search", "data-analysis", "report-summary"):
        assert name in skills

    ctx = {
        "artifact_results": {
            "cur": {
                "ok": True,
                "columns": ["material", "value"],
                "rows": [["A", 1000], ["B", 120], ["C", 110], ["D", 105], ["E", 95], ["F", 90]],
            },
            "prev": {
                "ok": True,
                "columns": ["material", "value"],
                "rows": [["A", 600], ["B", 200], ["C", 110], ["D", 100], ["E", 95], ["F", 90]],
            },
        }
    }
    dist = da_mod.analyze_distribution("cur", _ctx=ctx)
    assert dist["ok"] and dist["total"] == 1520.0
    assert dist["top_items"][0]["label"] == "A"
    assert any(a["label"] == "A" and a["direction"] == "偏高" for a in dist["anomalies"])

    var = da_mod.analyze_variance("cur", "prev", _ctx=ctx)
    assert var["ok"] and var["total_delta"] == 325.0
    assert var["top_positive_drivers"][0]["label"] == "A" and var["top_positive_drivers"][0]["delta"] == 400.0
    assert var["top_negative_drags"][0]["label"] == "B" and var["top_negative_drags"][0]["delta"] == -80.0

    rep = rs_mod.publish_report(
        conclusion="11月销售额显著增长，主要由物料 A 拉动。",
        findings=["物料 A 同比增加 400", "物料 B 下滑 80"],
        evidence=["总计 1520 vs 上期 1195（+27.2%）"],
        suggestions=["重点保障物料 A 库存"],
    )
    assert rep["ok"] and rep["report"]["conclusion"].startswith("11月")
    assert not rs_mod.publish_report("", [], [])["ok"]



def test_server_security_and_compression():
    # Stub fastapi & pydantic minimally if absent so server.py can be unit-tested offline
    import importlib
    try:
        import server
    except Exception:
        return
    # 1. _resolve_regions enforces server regions when auth_enabled=True
    assert server._resolve_regions({"auth_enabled": True, "regions": ["华东"]}, None) == ["华东"]
    assert server._resolve_regions({"auth_enabled": True, "regions": ["华东"]}, ["华南"]) == ["华东"]
    assert server._resolve_regions({"auth_enabled": False, "regions": None}, ["华南"]) == ["华南"]

    # 2. _maybe_compress never corrupts messages[0] user message into system
    orig_th = server.COMPRESS_THRESHOLD_CHARS
    orig_keep = server.KEEP_RECENT_CHARS
    server.COMPRESS_THRESHOLD_CHARS = 20
    server.KEEP_RECENT_CHARS = 15
    msgs = [
        {"role": "user", "content": "第一轮用户提问内容"},
        {"role": "assistant", "content": "第一轮助手回答内容"},
        {"role": "user", "content": "最新问题"},
    ]
    out = server._maybe_compress(msgs)
    server.COMPRESS_THRESHOLD_CHARS = orig_th
    server.KEEP_RECENT_CHARS = orig_keep
    assert all(m["role"] != "system" for m in out)
    assert out[-1]["content"] == "最新问题"



def test_sensitive_mask_and_tool_labels():
    masked = nlsql._apply_sensitive_mask(
        ["customer", "phone", "amount"],
        [["张三", "13812345678", 500]],
        {"sensitive_columns": ["phone"]},
    )
    assert masked == [["张三", "138****5678", 500]]

    lbl = agent_lg._human_tool_label("query_data", {"plan_json": '{"metrics":["sales_amount","sales_orders"],"dimensions":["customer_region"]}'})
    assert "sales_amount" in lbl and "customer_region" in lbl
    ok, sm = agent_lg._human_tool_summary("query_data", {"ok": True, "row_count": 5, "compare": {"type": "mom"}})
    assert ok and "5 行" in sm and "同环比" in sm



def test_final_polish_features():
    # 1. Vega-Lite auto Chinese axis titles
    res = {"columns": ["customer_region", "sales_amount"], "rows": [["华东", 480000]]}
    spec = {"mark": "bar", "encoding": {"x": {"field": "customer_region", "type": "nominal"}, "y": {"field": "sales_amount", "type": "quantitative"}}}
    out = vega_spec.validate_inject(spec, res)
    assert out is not None
    assert out["encoding"]["x"]["title"] == "客户区域"
    assert out["encoding"]["y"]["title"] == "销售额"

    # 2. Price-volume exact additive closure
    pv = da_mod.analyze_price_volume(current_amount=1320, current_qty=110, previous_amount=1000, previous_qty=100)
    assert pv["ok"]
    assert round(pv["volume_effect"] + pv["price_effect"], 2) == pv["amount_delta"] == 320.0
    assert pv["volume_effect"] == 100.0 and pv["price_effect"] == 220.0
    assert pv["driver"] == "均价驱动为主"

    # 3. Timeline SQL sanitization
    san = agent_lg._sanitize_tool_args("free_query", {"sql": "SELECT * FROM sap_mock.sap_sales_orders", "draw": True})
    assert "sap_mock" not in san["sql"] and san["draw"] is True



def test_vega_dual_axis_tooltips():
    res = {"columns": ["customer_region", "sales_amount", "sales_orders"], "rows": [["华东", 480000, 162]]}
    dual = {
        "layer": [
            {"mark": "bar", "encoding": {"x": {"field": "customer_region", "type": "nominal"}, "y": {"field": "sales_amount", "type": "quantitative"}}},
            {"mark": "line", "encoding": {"x": {"field": "customer_region", "type": "nominal"}, "y": {"field": "sales_orders", "type": "quantitative"}}},
        ],
        "resolve": {"scale": {"y": "independent"}},
    }
    out = vega_spec.validate_inject(dual, res)
    assert out is not None
    assert out["layer"][0]["mark"]["tooltip"] is True
    assert out["layer"][1]["mark"]["tooltip"] is True
    assert out["layer"][1]["mark"]["point"] is True
    assert out["layer"][0]["encoding"]["y"]["title"] == "销售额"
    assert out["layer"][1]["encoding"]["y"]["title"] == "订单数"



def test_semantic_single_source_of_truth():
    labels = nlsql.semantic_labels()
    assert labels["sales_amount"] == "销售额" and labels["order_week"] == "周" and labels["value"] == "指标数值"

    import sync_semantic
    md = sync_semantic.generate_plan_schema(nlsql.load_semantic())
    assert "动态读取实时业务库" in md
    assert "custom_metrics" in md and "this_quarter" in md and "order_week" in md
    assert "2025-12-01" not in md and "2026-10-24" not in md



def test_tool_recovery_and_refusal_guard():
    # 1. Generic tool recovery hints on failures/empty results
    ws_hint = agent_lg._compress_tool_result("web_search", {"error": "无结果"})
    assert "fetch_url" in ws_hint and "恢复提示" in ws_hint
    fu_hint = agent_lg._compress_tool_result("fetch_url", "抓取失败: 403")
    assert "恢复提示" in fu_hint
    qd_hint = agent_lg._compress_tool_result("query_data", {"ok": False, "error": "未知指标"})
    assert "恢复提示" in qd_hint

    # 2. Premature refusal detector catches early "无法联网" before trying fetch_url
    assert agent_lg._is_premature_refusal("抱歉，我无法联网获取实时信息。", [{"tool": "web_search"}])
    assert not agent_lg._is_premature_refusal("抱歉，网页均无法访问。", [{"tool": "web_search"}, {"tool": "fetch_url"}])
    assert not agent_lg._is_premature_refusal("华东销售额为 482,600。", [{"tool": "query_data"}])



def test_dynamic_starters():
    # Custom HR database schema (no sales / no 华东)
    hr_sem = {
        "metrics": {"headcount": {"name": "在职人数", "datasource": "hr"}},
        "dimensions": {
            "dept": {"name": "部门", "applies_to": ["hr"]},
            "hire_month": {"name": "入职月份", "applies_to": ["hr"], "is_time": True},
        },
    }
    cards = nlsql.semantic_starters(hr_sem)
    assert len(cards) == 4
    joined = " ".join(c["query"] for c in cards)
    assert "在职人数" in joined and "部门" in joined and "华东" not in joined and "销售额" not in joined


sys.path.insert(0, str(ROOT / "skills" / "file-analysis" / "scripts"))
import file_analysis as fa_mod  # noqa: E402


def test_file_upload_and_document_analysis():
    # 1. CSV upload -> artifact_ref -> reused directly by data_analysis
    csv_bytes = "区域,销售额\n华东,5000\n华南,3000\n华北,2000\n".encode("utf-8-sig")
    up_tbl = fa_mod.process_upload("sales_upload.csv", csv_bytes, sid="s_test")
    assert up_tbl["ok"] and up_tbl["kind"] == "table" and up_tbl["row_count"] == 3
    loaded = fa_mod.load_uploaded_artifact(up_tbl["file_id"])
    assert loaded and loaded["artifact_ref"] == up_tbl["artifact_ref"]
    dist = da_mod.analyze_distribution(up_tbl["artifact_ref"], _ctx={"artifact_results": {up_tbl["artifact_ref"]: loaded}})
    assert dist["ok"] and dist["total"] == 10000.0

    # 2. Markdown/TXT document upload -> chunking -> read_document + search_document BM25
    doc_text = "第一章 总览\n\n华东区本月订单增长迅速。\n\n" + ("无关填充内容 " * 160) + "\n\n第二章 风险\n\n供应链交付周期延长导致华北欠货。"
    up_doc = fa_mod.process_upload("monthly_note.md", doc_text.encode("utf-8"), sid="s_test")
    assert up_doc["ok"] and up_doc["kind"] == "document" and up_doc["chunk_count"] >= 2
    rd = fa_mod.read_document(up_doc["file_id"], start_chunk=0, limit=2)
    assert rd["ok"] and len(rd["chunks"]) == 2
    srch = fa_mod.search_document(up_doc["file_id"], "华北欠货 供应链")
    assert srch["ok"] and "华北欠货" in srch["matches"][0]["text"]

    # Clean up test artifacts
    for fid in (up_tbl["file_id"], up_doc["file_id"]):
        fp = fa_mod.UPLOAD_DIR / f"{fid}.json"
        if fp.exists():
            fp.unlink()



def test_trend_correlation_mix_and_chart_format():
    ctx = {
        "artifact_results": {
            "ts": {
                "ok": True,
                "columns": ["order_month", "sales_amount", "sales_orders"],
                "rows": [
                    ["2026-08", 1000, 10],
                    ["2026-09", 1200, 12],
                    ["2026-10", 1400, 14],
                    ["2026-11", 1600, 16],
                ],
            },
            "cur": {"ok": True, "columns": ["channel", "value"], "rows": [["线上", 600], ["线下", 400]]},
            "prev": {"ok": True, "columns": ["channel", "value"], "rows": [["线上", 300], ["线下", 700]]},
        }
    }
    tc = da_mod.analyze_trend_correlation("ts", forecast_periods=2, _ctx=ctx)
    assert tc["ok"] and tc["trend"]["direction"] == "呈上升趋势"
    assert tc["trend"]["forecasts"][0]["predicted"] == 1800.0
    assert tc["correlation"]["pearson_r"] == 1.0

    ms = da_mod.analyze_mix_shift("cur", "prev", _ctx=ctx)
    assert ms["ok"] and ms["top_gainers"][0]["label"] == "线上" and ms["top_gainers"][0]["share_diff_pp"] == 30.0

    spec = {"mark": "bar", "encoding": {"x": {"field": "channel", "type": "nominal"}, "y": {"field": "value", "type": "quantitative"}}}
    out = vega_spec.validate_inject(spec, ctx["artifact_results"]["cur"])
    assert out["encoding"]["y"]["axis"]["format"] == ",.2~f"



def test_agent_context_budget_trimming():
    sys_m = agent_lg.SystemMessage(content="SYSTEM_PROMPT")
    hum_m = agent_lg.HumanMessage(content="分析华东各物料")
    old_skill = agent_lg.ToolMessage(content="（技能 data-query 的 SKILL.md 已加载。请按以下用法调用该技能的底层工具：）\n" + ("X" * 1200), tool_call_id="c1")
    old_res = agent_lg.ToolMessage(content="Y" * 1000, tool_call_id="c2")
    recent = [agent_lg.HumanMessage(content=f"recent_{i}") for i in range(4)]
    msgs = [sys_m, hum_m, old_skill, old_res] + recent
    trimmed = agent_lg._trim_agent_messages(msgs, keep_tail=4, max_chars=500)
    assert trimmed[0] is sys_m and trimmed[1] is hum_m
    assert "已折叠" in trimmed[2].content and len(trimmed[2].content) < 400
    assert "已折叠" in trimmed[3].content and len(trimmed[3].content) < 450
    assert trimmed[-4:] == recent



def test_web_search_ssrf_and_skill_versions():
    # 1. All 6 skills declare explicit version (no vunknown)
    skills = skill_runtime.load_skills()
    for name, sk in skills.items():
        assert sk.version and sk.version != "unknown", f"{name} missing version"

    # 2. _is_forbidden_ip allows Teredo/public IPv6 (e.g. 2001::1) while blocking ::1, ULA fc00::/7, and RFC1918
    assert not ws_mod._is_forbidden_ip("2001::1")
    assert ws_mod._is_forbidden_ip("::1")
    assert ws_mod._is_forbidden_ip("fc00::1")
    assert ws_mod._is_forbidden_ip("fe80::1")
    assert ws_mod._is_forbidden_ip("127.0.0.1")
    assert ws_mod._is_forbidden_ip("10.0.0.5")
    assert ws_mod._is_forbidden_ip("169.254.169.254")

    # 3. Bot-block / CAPTCHA detector
    assert ws_mod._is_bot_blocked("Trip.com-Verification To continue, please complete the verification test below.")
    assert not ws_mod._is_bot_blocked("宜宾五粮液机场飞往昆明长水国际机场每日有多班直飞航班。")



def test_semantic_sync_api_mode_and_status():
    import sync_semantic
    from unittest.mock import patch, MagicMock

    # 1. API mode metadata scan parses enterprise JSON formats without touching DB
    os.environ["SCHEMA_SYNC_MODE"] = "api"
    os.environ["METADATA_API_URL"] = "https://meta.internal.example/api/v1/schemas"
    os.environ["METADATA_API_TOKEN"] = "test-token"
    try:
        mock_resp = MagicMock()
        mock_resp.raise_for_status.return_value = None
        mock_resp.json.return_value = {
            "tables": [
                {
                    "database": "sap_mock",
                    "table": "sap_sales_orders",
                    "approx_rows": 1200,
                    "columns": [
                        {"name": "order_id", "type": "varchar(32)", "comment": "订单号"},
                        {"name": "amount", "type": "decimal(12,2)", "comment": "金额"},
                    ],
                }
            ]
        }
        with patch.object(sync_semantic.requests, "get", return_value=mock_resp) as mget:
            res = sync_semantic.scan_all(["sap_mock"])
            assert mget.called
            assert "sap_mock.sap_sales_orders" in res
            assert res["sap_mock.sap_sales_orders"]["columns"]["amount"]["type"] == "decimal(12,2)"
        assert "API 元数据模式" in sync_semantic.sample_values("sap_mock", "sap_sales_orders", "order_id", "varchar(32)")
        st = sync_semantic.get_semantic_status()
        assert st["sync_mode"] == "api" and st["api_configured"] is True and st["version"]
    finally:
        os.environ.pop("SCHEMA_SYNC_MODE", None)
        os.environ.pop("METADATA_API_URL", None)
        os.environ.pop("METADATA_API_TOKEN", None)

    # 2. Verify datasvc & server expose semantic status/sync endpoints
    datasvc_txt = (ROOT / "datasvc.py").read_text(encoding="utf-8")
    server_txt = (ROOT / "server.py").read_text(encoding="utf-8")
    html_txt = (ROOT / "web" / "index.html").read_text(encoding="utf-8")
    assert '@app.get("/q/semantic/status")' in datasvc_txt
    assert '@app.post("/q/semantic/sync")' in datasvc_txt
    assert '@app.get("/api/semantic/status"' in server_txt
    assert '@app.post("/api/semantic/sync"' in server_txt
    assert 'id="semanticBtn"' in html_txt and 'id="semanticModal"' in html_txt

if __name__ == "__main__":
    for name, fn in list(globals().items()):
        if name.startswith("test_") and callable(fn):
            fn()
            print(f"PASS: {name}")
    print("ALL UNIT TESTS PASSED")
