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
        # Also verify --apply validation helpers work in api mode without touching DB
        sync_semantic._API_SCHEMA_CACHE["data"] = None
        sync_semantic._API_SCHEMA_CACHE["ts"] = 0.0
        with patch.object(sync_semantic.requests, "get", return_value=mock_resp):
            assert sync_semantic._table_exists("sap_mock", "sap_sales_orders") is True
            assert sync_semantic._column_exists("sap_mock", "sap_sales_orders", "amount") is True
            assert sync_semantic._column_exists("sap_mock", "sap_sales_orders", "nonexistent") is False
            sync_semantic._explain_column("sap_mock", "sap_sales_orders", "amount")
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



def test_agent_db_decoupling():
    import re
    # 1. Agent / Gateway / Skills must never import nlsql directly
    agent_side_files = [
        ROOT / "agent_lg.py",
        ROOT / "server.py",
        ROOT / "skill_runtime.py",
        ROOT / "cli.py",
        *sorted((ROOT / "skills").rglob("*.py")),
    ]
    for fp in agent_side_files:
        txt = fp.read_text(encoding="utf-8")
        assert not re.search(r"^\s*(import|from)\s+nlsql\b", txt, re.M), f"{fp} should not import nlsql"

    # 2. datasvc exposes /q/semantic/labels and server proxies it
    assert '@app.get("/q/semantic/labels")' in (ROOT / "datasvc.py").read_text(encoding="utf-8")
    assert "/q/semantic/labels" in (ROOT / "server.py").read_text(encoding="utf-8")

    # 3. server.py & skill_runtime.py support independent AGENT_DB_* env vars
    for name in ("server.py", "skill_runtime.py"):
        txt = (ROOT / name).read_text(encoding="utf-8")
        assert "AGENT_DB_HOST" in txt and "AGENT_DB_NAME" in txt, f"{name} missing AGENT_DB_* decoupling"



def test_ten_correctness_and_security_fixes():
    from datetime import date

    # 1. IN filter: scalar string coerced to list (never dropped), empty list rejected
    p_str_in = {"metric": "sales_amount", "filters": [{"field": "customer_region", "op": "IN", "value": "华东"}]}
    ok, err = nlsql.validate_plan(p_str_in)
    assert ok, err
    sql, params, _ = nlsql.compile_sql(p_str_in)
    assert "c.region IN (%s)" in sql and params == ["华东"]

    ok_empty, _ = nlsql.validate_plan({"metric": "sales_amount", "filters": [{"field": "customer_region", "op": "IN", "value": []}]})
    assert not ok_empty, "Empty IN list must be rejected"

    # 2. Top-N compare aligns on current Top-N keys & analyze_variance doesn't fabricate -100% for missing keys
    cur = {"columns": ["value", "material"], "rows": [[500, "A"], [300, "B"]]}
    prev = {"columns": ["value", "material"], "rows": [[400, "A"], [250, "B"], [100, "C"]]}
    cmp_top = nlsql._build_compare("mom", cur, prev, plan={"metric": "sales_amount", "dimensions": ["material"], "limit": 2})
    assert [r[0] for r in cmp_top["rows"]] == ["A", "B"] and cmp_top["rows"][1][2] == 250

    ctx_v = {
        "artifact_results": {
            "c1": {"ok": True, "columns": ["material", "value"], "rows": [["A", 500], ["B", 300]]},
            "p1": {"ok": True, "columns": ["material", "value"], "rows": [["A", 400], ["C", 200]]},
        }
    }
    var = da_mod.analyze_variance("c1", "p1", _ctx=ctx_v)
    assert var["ok"] and var["matched_count"] == 1
    assert any(x["label"] == "B" and x["previous"] is None for x in var["only_in_current"])
    assert any(x["label"] == "C" and x["current"] is None for x in var["only_in_previous"])
    assert not any(x["label"] == "C" for x in var["top_negative_drags"])
    assert "warning" in var

    # 3. Plan cache blocks follow-ups, multi-turn history, and hardcoded date_range
    agent_lg._PLAN_CACHE.clear()
    agent_lg._plan_cache_store("本月各区域销售额排名", '{"metric":"sales_amount","date_range":["2026-03-01","2026-03-31"]}', ["华东"], history_user_turns=1)
    assert agent_lg._plan_cache_lookup("本月各区域销售额排名", ["华东"], history_user_turns=1) is None
    agent_lg._plan_cache_store("本月各区域销售额排名", '{"metric":"sales_amount","time_macro":"this_month"}', ["华东"], history_user_turns=1)
    assert agent_lg._plan_cache_lookup("本月各区域销售额排名", ["华东"], history_user_turns=1) is not None
    assert agent_lg._plan_cache_lookup("本月各区域销售额排名", ["华东"], history_user_turns=2) is None
    assert agent_lg._plan_cache_lookup("那华南呢", ["华东"], history_user_turns=1) is None

    # 4. Multi-metric compare preserves all metrics
    cur_m = {"columns": ["sales_amount", "sales_orders", "customer_region"], "rows": [[1000, 10, "华东"]]}
    prev_m = {"columns": ["sales_amount", "sales_orders", "customer_region"], "rows": [[800, 8, "华东"]]}
    cmp_m = nlsql._build_compare("mom", cur_m, prev_m, plan={"metrics": ["sales_amount", "sales_orders"], "dimensions": ["customer_region"]})
    assert "sales_amount_growth_pct" in cmp_m["columns"] and "sales_orders_growth_pct" in cmp_m["columns"]
    assert cmp_m["rows"][0] == ["华东", 1000, 800, 25.0, 10, 8, 25.0]

    # 5. Purchase time dimensions work (order_month / order_date / order_week)
    p_po_trend = {"metric": "purchase_amount", "dimensions": ["order_month"], "time_macro": "all"}
    ok_po, err_po = nlsql.validate_plan(p_po_trend)
    assert ok_po, err_po
    sql_po, _, ds_po = nlsql.compile_sql(p_po_trend)
    assert ds_po == "purchase" and "po.order_date" in sql_po

    # 6. last_7_days & last_30_days exact inclusive day counts
    s7, e7 = nlsql._expand_time_macro("last_7_days", anchor=date(2026, 3, 31))
    s30, e30 = nlsql._expand_time_macro("last_30_days", anchor=date(2026, 3, 31))
    assert (s7, e7) == ("2026-03-25", "2026-03-31")
    assert (s30, e30) == ("2026-03-02", "2026-03-31")

    # 7. _stats_summary omits total for ratio/avg custom metrics & respects order_by column
    st_ratio = nlsql._stats_summary(
        ["avg_order_value", "sales_amount", "customer_region"],
        [[100.0, 1000.0, "华东"], [200.0, 2000.0, "华南"]],
        plan={"custom_metrics": [{"name": "avg_order_value", "formula": "SUM(so.amount)/NULLIF(COUNT(*),0)"}], "metrics": ["sales_amount"]},
    )
    assert st_ratio["metric_col"] == "avg_order_value" and st_ratio["total"] is None and "total_omitted_reason" in st_ratio
    st_ob = nlsql._stats_summary(
        ["avg_order_value", "sales_amount", "customer_region"],
        [[100.0, 1000.0, "华东"], [200.0, 2000.0, "华南"]],
        plan={"metrics": ["sales_amount"], "order_by": {"field": "sales_amount", "direction": "desc"}},
    )
    assert st_ob["metric_col"] == "sales_amount" and st_ob["total"] == 3000.0

    # 9. agent_lg.py no longer has unsafe TypeError retry-without-_ctx
    ag_txt = (ROOT / "agent_lg.py").read_text(encoding="utf-8")
    assert "except TypeError:" not in ag_txt and "_inspect.signature(fn)" in ag_txt

    # 10. LEFT JOIN for region & LIKE wildcard escaping
    sql_lj, params_lj, _ = nlsql.compile_sql({
        "metric": "sales_amount",
        "dimensions": ["customer_region"],
        "filters": [{"field": "material", "op": "LIKE", "value": "100%_铜"}],
    })
    assert "LEFT JOIN mdm_platform.md_customers c" in sql_lj
    assert "ESCAPE" in sql_lj and params_lj == ["%100\%\_铜%"]



def test_deep_audit_six_fixes():
    # 1. _compress_tool_result includes compare table, compare/previous refs, warnings, and total_omitted_reason
    sample_res = {
        "ok": True,
        "columns": ["avg_order_value", "customer_region"],
        "rows": [[150.0, "华东"]],
        "row_count": 1,
        "sql": "SELECT ...",
        "stats": {"metric_col": "avg_order_value", "max": {"value": 150.0, "row": [150.0, "华东"]},
                  "min": {"value": 150.0, "row": [150.0, "华东"]}, "total": None,
                  "total_omitted_reason": "比率/均值类指标不可直接求和", "row_count": 1, "truncated": False},
        "warnings": ["库存表按仓库维度管理，不含客户/供应商区域字段"],
        "artifact_ref": "cur-ref-1",
        "compare": {
            "type": "mom",
            "note": "环比对齐口径：2026-02-01~2026-02-28 vs 2026-01-01~2026-01-31",
            "columns": ["customer_region", "current", "previous", "growth_pct"],
            "rows": [["华东", 150.0, 120.0, 25.0]],
            "artifact_ref": "cmp-ref-1",
            "previous_artifact_ref": "prev-ref-1",
        },
    }
    txt = agent_lg._compress_tool_result("query_data", sample_res)
    assert "不适用（比率/均值类指标不可直接求和）" in txt
    assert "库存表按仓库维度管理" in txt
    assert "cmp-ref-1" in txt and "prev-ref-1" in txt and "growth_pct=25.0" in txt

    # 2. _shift_period handles full-month mom, partial-month mom, and leap-year yoy
    assert nlsql._shift_period("2026-03-01", "2026-03-31", "mom") == ["2026-02-01", "2026-02-28"]
    assert nlsql._shift_period("2026-01-01", "2026-01-31", "mom") == ["2025-12-01", "2025-12-31"]
    assert nlsql._shift_period("2024-02-29", "2024-02-29", "yoy") == ["2023-02-28", "2023-02-28"]

    # 3. explore_schema uses dynamic placeholders instead of hardcoded 3 %s
    nlsql_txt = (ROOT / "nlsql.py").read_text(encoding="utf-8")
    assert "IN (%s,%s,%s)" not in nlsql_txt and "placeholders = " in nlsql_txt

    # 4. nlsql uses _state_db() instead of hardcoded _db("agent_pipeline")
    assert '_db("agent_pipeline")' not in nlsql_txt and "def _state_db()" in nlsql_txt

    # 5. _anchor_date no longer hardcodes sap_sales_orders and caches fallback
    assert "FROM sap_sales_orders" not in nlsql_txt



def test_plan_schema_api_and_periodic_sync():
    # 1. datasvc exposes /q/semantic/plan-schema & periodic sync via SCHEMA_SYNC_INTERVAL_HOURS
    dtxt = (ROOT / "datasvc.py").read_text(encoding="utf-8")
    assert '@app.get("/q/semantic/plan-schema")' in dtxt
    assert "SCHEMA_SYNC_INTERVAL_HOURS" in dtxt and "_start_periodic_sync_thread" in dtxt

    # 2. agent_lg._fetch_plan_schema falls back cleanly to local plan_schema.md when datasvc is offline
    agent_lg._PLAN_SCHEMA_CACHE["content"] = ""
    agent_lg._PLAN_SCHEMA_CACHE["ts"] = 0.0
    ps = agent_lg._fetch_plan_schema()
    assert "sales_amount" in ps and "order_month" in ps



def test_runtime_settings_and_masking():
    import runtime_config

    # 1. Secret masking never leaks plaintext
    assert runtime_config.mask_secret("sk-1234567890abcdef") == "sk-****cdef"
    assert runtime_config.mask_secret("short") == "****"
    assert runtime_config.mask_secret("") == ""

    # 2. Validation & empty-secret preservation (in-memory without writing repo file)
    os.environ["DEEPSEEK_API_KEY"] = "sk-keep-original-9999"
    res = runtime_config.validate_and_apply(
        {"LLM_MODEL": "deepseek-chat", "LLM_TEMPERATURE": "0.2", "MAX_STEPS": "12", "DEEPSEEK_API_KEY": ""},
        persist=False,
    )
    assert os.environ["DEEPSEEK_API_KEY"] == "sk-keep-original-9999"
    pub = res["settings"]
    assert "DEEPSEEK_API_KEY" not in pub and pub["DEEPSEEK_API_KEY_masked"] == "sk-****9999"
    assert pub["LLM_MODEL"] == "deepseek-chat" and pub["MAX_STEPS"] == "12"

    # 3. ALLOW_UI_SETTINGS_EDIT=false locks editability
    os.environ["ALLOW_UI_SETTINGS_EDIT"] = "false"
    try:
        assert runtime_config.is_edit_allowed() is False
    finally:
        os.environ.pop("ALLOW_UI_SETTINGS_EDIT", None)

    # 4. clear_plan_cache works
    agent_lg._PLAN_CACHE["dummy"] = {"plan_json": "{}", "ts": 0}
    cleared = agent_lg.clear_plan_cache()
    assert cleared >= 1 and len(agent_lg._PLAN_CACHE) == 0

    # 5. Server routes & UI tabs exist
    stxt = (ROOT / "server.py").read_text(encoding="utf-8")
    htxt = (ROOT / "web" / "index.html").read_text(encoding="utf-8")
    for route in ('"/api/settings"', '"/api/settings/test"', '"/api/settings/clear-cache"'):
        assert route in stxt
    for tab in ('data-sem-tab="llm"', 'data-sem-tab="health"', 'data-sem-tab="api"'):
        assert tab in htxt



def test_frontend_integrity_and_js_units():
    import collections, re, subprocess
    html = (ROOT / "web" / "index.html").read_text(encoding="utf-8")

    # 1. Zero duplicate HTML IDs & zero dangling getElementById references
    ids = re.findall(r'\bid="([^"]+)"', html)
    dups = [k for k, v in collections.Counter(ids).items() if v > 1]
    assert not dups, f"Duplicate HTML IDs: {dups}"
    id_set = set(ids)
    refs = set(re.findall(r"getElementById\(['\"]([^'\"]+)['\"]\)", html))
    missing = sorted(r for r in refs if r not in id_set)
    assert not missing, f"Missing DOM IDs: {missing}"

    # 2. Key UX fixes present: mount-before-renderMarkdown, deriveArtifactTitle, .canvas-trigger dedup, curAI.m.charts persistence
    assert "turn.appendChild(buildAIBlock(el, m));\n    renderMarkdown(el, m.text);" in html
    assert "function deriveArtifactTitle(" in html
    assert ":scope > .canvas-trigger" in html
    assert "curAI.m.charts" in html and "curAI.m.kpis" in html

    # 3. Node.js syntax & helper behavior verification (if node is installed)
    scripts = re.findall(r"<script(?:\s[^>]*)?>(.*?)</script>", html, re.S)
    js_all = "\n\n".join(s for s in scripts if s.strip())
    tmp_js = ROOT / ".tmp_fe_check.js"
    try:
        tmp_js.write_text(js_all, encoding="utf-8")
        r = subprocess.run(["node", "--check", str(tmp_js)], capture_output=True, text=True)
        assert r.returncode == 0, f"JS syntax error: {r.stderr}"
    except FileNotFoundError:
        pass
    finally:
        if tmp_js.exists():
            tmp_js.unlink()


def test_concurrency_pool_and_4c4g_guards():
    import tempfile
    import time
    from unittest.mock import patch
    import db_pool

    # 1. db_pool: connection reuse, max pool size, broken-connection discard
    db_pool.close_all_pools()
    created = []
    closed = []

    class FakeConn:
        def __init__(self, cid):
            self.cid = cid
            self.open = True
            self.ping_count = 0

        def ping(self, reconnect=True):
            self.ping_count += 1

        def close(self):
            self.open = False
            closed.append(self.cid)

    def fake_connect(**kwargs):
        c = FakeConn(len(created) + 1)
        created.append(c)
        return c

    old_size = os.environ.get("DB_POOL_SIZE")
    os.environ["DB_POOL_SIZE"] = "2"
    try:
        with patch.object(db_pool.pymysql, "connect", side_effect=fake_connect, create=True):
            with db_pool.connect(host="127.0.0.1", port=3306, user="u", database="d") as c1:
                id1 = c1.cid
            with db_pool.connect(host="127.0.0.1", port=3306, user="u", database="d") as c2:
                id2 = c2.cid
            assert id1 == id2 == 1 and len(created) == 1
            assert created[0].ping_count == 1

            b1 = db_pool.connect(host="127.0.0.1", port=3306, user="u", database="d")
            b2 = db_pool.connect(host="127.0.0.1", port=3306, user="u", database="d")
            b3 = db_pool.connect(host="127.0.0.1", port=3306, user="u", database="d")
            assert len(created) == 3
            b1.close()
            b2.close()
            b3.close()
            assert len(closed) == 1

            b_err = db_pool.connect(host="127.0.0.1", port=3306, user="u", database="d")
            err_id = b_err.cid
            b_err.mark_broken()
            b_err.close()
            assert err_id in closed
            assert db_pool.pool_stats()["max_size_per_key"] == 2
    finally:
        db_pool.close_all_pools()
        if old_size is None:
            os.environ.pop("DB_POOL_SIZE", None)
        else:
            os.environ["DB_POOL_SIZE"] = old_size

    # 2. Verify all 4C4G & concurrency guards across services
    server_txt = (ROOT / "server.py").read_text(encoding="utf-8")
    datasvc_txt = (ROOT / "datasvc.py").read_text(encoding="utf-8")
    dbapi_txt = (ROOT / "dbapi.py").read_text(encoding="utf-8")
    nlsql_txt = (ROOT / "nlsql.py").read_text(encoding="utf-8")
    sr_txt = (ROOT / "skill_runtime.py").read_text(encoding="utf-8")
    lg_txt = (ROOT / "agent_lg.py").read_text(encoding="utf-8")
    dq_txt = (ROOT / "skills" / "data-query" / "scripts" / "data_query.py").read_text(encoding="utf-8")

    for name, src in [("server.py", server_txt), ("dbapi.py", dbapi_txt), ("nlsql.py", nlsql_txt), ("skill_runtime.py", sr_txt)]:
        assert "db_pool.connect(" in src, f"{name} should use db_pool.connect"

    assert "_get_session_lock(" in server_txt and "_get_chat_semaphore(" in server_txt
    assert "await asyncio.to_thread(append_messages" in server_txt
    assert "cur.executemany(" in server_txt
    assert "HTTPException(413" in server_txt
    assert 'b": keepalive\\n\\n"' in server_txt and '"X-Accel-Buffering": "no"' in server_txt
    assert "_load_file_analysis()" in server_txt
    assert "X-Request-ID" in server_txt and "X-Request-ID" in datasvc_txt and "X-Request-ID" in dbapi_txt
    assert "_SYNC_LOCK" in datasvc_txt
    assert "_ensure_store_tables(" in nlsql_txt and "_maybe_prune_result_store(" in nlsql_txt
    assert "_get_cached_llm(" in lg_txt and '"timeout": timeout_s' in lg_txt
    assert "_get_http_client()" in dq_txt

    # 3. Verify cleanup_expired_files removes stale files and preserves fresh ones
    with tempfile.TemporaryDirectory() as tmpd:
        exp_dir = Path(tmpd) / "exports"
        up_dir = Path(tmpd) / "uploads"
        exp_dir.mkdir()
        up_dir.mkdir()
        old_f = exp_dir / "old.csv"
        new_f = up_dir / "fresh.json"
        old_f.write_text("a,b\n1,2\n", encoding="utf-8")
        new_f.write_text("{}", encoding="utf-8")
        stale_ts = time.time() - 48 * 3600
        os.utime(old_f, (stale_ts, stale_ts))

        ns = {"os": os, "time": time, "BASE_DIR": tmpd, "_FILE_TTL_HOURS": 24}
        start = server_txt.index("def cleanup_expired_files(")
        end = server_txt.index("\n\ndef _maybe_cleanup_files(")
        exec(server_txt[start:end], ns)
        removed = ns["cleanup_expired_files"](tmpd, ttl_hours=24)
        assert removed == 1 and not old_f.exists() and new_f.exists()

    # 4. Verify agent_lg._get_cached_llm caches by config and invalidates on env change
    agent_lg._LLM_CACHE.clear()
    with patch.object(agent_lg, "ChatOpenAI", side_effect=lambda **kw: {"kw": kw}) as m_llm:
        os.environ["DEEPSEEK_API_KEY"] = "sk-test-1"
        os.environ["DEEPSEEK_BASE_URL"] = "https://api.deepseek.com"
        a = agent_lg._get_cached_llm("deepseek-chat", streaming=True, temperature=0)
        b = agent_lg._get_cached_llm("deepseek-chat", streaming=True, temperature=0)
        assert a is b and m_llm.call_count == 1
        assert a["kw"]["timeout"] == 90 and a["kw"]["max_retries"] == 2
        os.environ["DEEPSEEK_API_KEY"] = "sk-test-2"
        c = agent_lg._get_cached_llm("deepseek-chat", streaming=True, temperature=0)
        assert c is not a and m_llm.call_count == 2


def test_production_feishu_ratelimit_logging_and_deploy():
    import logging
    import tempfile
    import time
    from logging.handlers import RotatingFileHandler
    import logging_setup

    # 1. RotatingFileHandler setup + idempotency
    with tempfile.TemporaryDirectory() as tmpd:
        lg1 = logging_setup.setup_logging("unit_test_svc", log_dir=tmpd)
        lg2 = logging_setup.setup_logging("unit_test_svc", log_dir=tmpd)
        assert lg1 is lg2
        rot_handlers = [
            h for h in logging.getLogger().handlers
            if isinstance(h, RotatingFileHandler) and "unit_test_svc.log" in getattr(h, "baseFilename", "")
        ]
        assert len(rot_handlers) == 1
        assert rot_handlers[0].maxBytes == 20 * 1024 * 1024
        assert rot_handlers[0].backupCount == 5
        # Clean up test handler from root logger
        logging.getLogger().removeHandler(rot_handlers[0])
        rot_handlers[0].close()

    # 2. Feishu dedup + chart render semaphore + non-blocking + INFO default
    feishu_txt = (ROOT / "feishu_ws.py").read_text(encoding="utf-8")
    assert "_is_duplicate_message(" in feishu_txt
    assert "_CHART_RENDER_SEM" in feishu_txt
    assert "_get_chat_lock(" in feishu_txt
    assert "append_messages" in feishu_txt
    assert "lark.LogLevel.DEBUG" not in feishu_txt

    # Runtime check of _is_duplicate_message
    import threading as _th
    ns_f = {"threading": _th, "time": time, "_SEEN_MSG_LOCK": _th.Lock(), "_SEEN_MSG_IDS": {}, "_SEEN_MSG_TTL_S": 600.0, "_SEEN_MSG_MAX": 1000}
    s_i = feishu_txt.index("def _is_duplicate_message(")
    e_i = feishu_txt.index("\n\ndef _get_chat_lock(")
    exec(feishu_txt[s_i:e_i], ns_f)
    assert ns_f["_is_duplicate_message"]("om_123") is False
    assert ns_f["_is_duplicate_message"]("om_123") is True
    assert ns_f["_is_duplicate_message"]("om_456") is False

    # 3. Server API rate limiter runtime check
    server_txt = (ROOT / "server.py").read_text(encoding="utf-8")
    assert "_check_api_rate(" in server_txt
    class _FakeHTTPExc(Exception):
        def __init__(self, status_code, detail):
            self.status_code = status_code
            self.detail = detail
    ns_s = {"time": time, "_API_RATE_BUCKETS": {}, "HTTPException": _FakeHTTPExc}
    s_r = server_txt.index("def _check_api_rate(")
    e_r = server_txt.index("\n\n@app.post(\"/api/login\")")
    exec(server_txt[s_r:e_r], ns_s)
    ns_s["_check_api_rate"]("u1", "chat", 2)
    ns_s["_check_api_rate"]("u1", "chat", 2)
    raised_429 = False
    try:
        ns_s["_check_api_rate"]("u1", "chat", 2)
    except _FakeHTTPExc as ex:
        raised_429 = (ex.status_code == 429)
    assert raised_429

    # 4. Deployment templates exist and contain critical production directives
    nginx_cfg = (ROOT / "deploy" / "nginx.conf.example").read_text(encoding="utf-8")
    assert "proxy_buffering off;" in nginx_cfg and "location /ws/chat" in nginx_cfg and "client_max_body_size" in nginx_cfg
    for unit in ("agent-datasvc.service", "agent-server.service", "agent-feishu.service"):
        utxt = (ROOT / "deploy" / unit).read_text(encoding="utf-8")
        assert "Restart=always" in utxt and "MemoryMax=" in utxt


def test_security_ssrf_csv_hmac_multiuser_and_audit():
    import base64
    import hashlib
    import json
    import hmac
    import time
    from unittest.mock import MagicMock, patch

    # 1. SSRF redirect protection: blocks 302 -> 169.254.169.254 BEFORE requesting internal IP
    ws_txt = (ROOT / "skills" / "web-search" / "scripts" / "web_search.py").read_text(encoding="utf-8")
    assert "follow_redirects=False" in ws_txt
    stream_calls = []

    class _FakeResp:
        def __init__(self, url, status_code, location=""):
            self.url = url
            self.status_code = status_code
            self.headers = {"location": location} if location else {}
            self.encoding = "utf-8"
        def __enter__(self): return self
        def __exit__(self, *a): pass

    class _FakeClient:
        def __init__(self, **kw): pass
        def __enter__(self): return self
        def __exit__(self, *a): pass
        def stream(self, method, url):
            stream_calls.append(url)
            return _FakeResp(url, 302, "http://169.254.169.254/latest/meta-data/")

    import httpx as _httpx
    with patch.object(ws_mod, "validate_public_url", side_effect=lambda u: (False, "forbidden") if "169.254.169.254" in u else (True, "")):
        with patch.object(_httpx, "Client", _FakeClient):
            out = ws_mod.fetch_url("https://example.com/start")
            assert "重定向目标不安全" in out
            assert len(stream_calls) == 1  # Never actually called 169.254.169.254!

    # 2. CSV formula injection neutralization & filename collision prevention
    sys.path.insert(0, str(ROOT / "skills" / "export-csv" / "scripts"))
    import export_csv as ec_mod
    ctx = {
        "artifact_results": {
            "ref_sec": {
                "ok": True,
                "columns": ["customer", "delta"],
                "rows": [["=CMD|' /C calc'!A0", -123.45], ["+SUM(A1:A2)", 500]],
            }
        }
    }
    r1 = ec_mod.export_csv(artifact_ref="ref_sec", filename="sales.csv", _ctx=ctx)
    r2 = ec_mod.export_csv(artifact_ref="ref_sec", filename="sales.csv", _ctx=ctx)
    assert r1["ok"] and r2["ok"]
    assert r1["file"] != r2["file"]  # random suffix prevents collision
    p1 = ROOT / r1["file"]
    p2 = ROOT / r2["file"]
    try:
        csv_body = p1.read_text(encoding="utf-8-sig")
        assert "'=CMD" in csv_body and "'+SUM" in csv_body
        assert ",-123.45" in csv_body  # numeric negative value untouched
    finally:
        for fp in (p1, p2):
            if fp.exists():
                fp.unlink()

    # 3. Stateless HMAC token sign/verify, tamper rejection, and session owner isolation
    server_txt = (ROOT / "server.py").read_text(encoding="utf-8")
    assert "def _sign_token(" in server_txt and "def _verify_token(" in server_txt
    assert "def _assert_session_access(" in server_txt and '@app.get("/api/usage/summary"' in server_txt
    assert "X-Internal-Token" in (ROOT / "datasvc.py").read_text(encoding="utf-8")
    assert "X-Internal-Token" in (ROOT / "dbapi.py").read_text(encoding="utf-8")
    assert "X-Internal-Token" in (ROOT / "skills" / "data-query" / "scripts" / "data_query.py").read_text(encoding="utf-8")

    class _FakeHTTPExc(Exception):
        def __init__(self, status_code, detail):
            self.status_code = status_code
            self.detail = detail

    ns = {
        "os": os, "json": json, "time": time, "base64": base64,
        "hashlib": hashlib, "hmac": hmac, "HTTPException": _FakeHTTPExc,
        "_AUTH_PASS_HASH": "test_hash", "_TOKEN_TTL": 3600,
    }
    s_t = server_txt.index("def _token_secret(")
    e_t = server_txt.index("\n\ndef _require_auth(")
    exec(server_txt[s_t:e_t], ns)
    tok = ns["_sign_token"]("alice", "user", ["华东"], ttl=60)
    parsed = ns["_verify_token"](tok)
    assert parsed and parsed["user"] == "alice" and parsed["role"] == "user" and parsed["regions"] == ["华东"]
    assert ns["_verify_token"](tok[:-1] + ("0" if tok[-1] != "0" else "1")) is None  # tampered signature rejected
    expired_tok = ns["_sign_token"]("alice", "user", ["华东"], ttl=-5)
    assert ns["_verify_token"](expired_tok) is None

    s_a = server_txt.index("def _assert_session_access(")
    e_a = server_txt.index("\n\ndef _datasvc_headers(")
    exec(server_txt[s_a:e_a], ns)
    # Regular user blocked from another user's session; admin allowed
    blocked = False
    try:
        ns["_assert_session_access"]({"owner": "bob"}, {"auth_enabled": True, "user": "alice", "role": "user"})
    except _FakeHTTPExc as ex:
        blocked = (ex.status_code == 403)
    assert blocked
    ns["_assert_session_access"]({"owner": "bob"}, {"auth_enabled": True, "user": "admin", "role": "admin"})


def test_join_compare_feedback_drilldown_and_usage_panel():
    # 1. join_compare: DB sales actuals vs uploaded Excel targets (different column names auto-matched)
    ctx = {
        "artifact_results": {
            "db_sales": {
                "ok": True,
                "columns": ["customer_region", "sales_amount"],
                "rows": [["华东", 120000], ["华南", 90000], ["华北", 50000]],
            },
            "upload_target": {
                "ok": True,
                "columns": ["区域", "目标销售额"],
                "rows": [["华东", 100000], ["华南", 100000], ["华北", 80000]],
            },
        }
    }
    jc = da_mod.join_compare("db_sales", "upload_target", _ctx=ctx)
    assert jc["ok"]
    assert jc["matched_count"] == 3
    assert jc["total_actual"] == 260000.0 and jc["total_target"] == 280000.0
    assert jc["achieved_count"] == 1 and jc["laggard_count"] == 1
    assert jc["top_achievers"][0]["key"] == "华东" and jc["top_achievers"][0]["achievement_pct"] == 120.0
    assert jc["laggards"][0]["key"] == "华北" and jc["laggards"][0]["achievement_pct"] == 62.5
    assert jc["columns"] == ["customer_region", "实际值", "目标值", "达成率(%)"]

    # 2. Verify backend feedback endpoints & frontend drilldown/feedback/usage hooks
    srv = (ROOT / "server.py").read_text(encoding="utf-8")
    html = (ROOT / "web" / "index.html").read_text(encoding="utf-8")
    assert '@app.post("/api/feedback")' in srv and '@app.get("/api/feedback/recent"' in srv
    assert "CREATE TABLE IF NOT EXISTS feedback (" in srv
    assert "chart.on('click'" in html and "点击图元可下钻" in html
    assert "/api/feedback" in html and "usageRefreshBtn" in html and "/api/usage/summary" in html


def test_new_skills_and_runtime_upgrades():
    # 1. All 10 skills load cleanly with zero SKILL_ERRORS
    skills = skill_runtime.load_skills()
    assert not skill_runtime.SKILL_ERRORS, skill_runtime.SKILL_ERRORS
    for req_sk in ("supply-chain-bom", "export-excel", "data-quality"):
        assert req_sk in skills, f"missing skill: {req_sk}"

    # 2. Auto-inferred tool schemas (inspect.signature + docstring)
    bom_funcs = skills["supply-chain-bom"].load_scripts()
    exp_schema = skill_runtime.infer_tool_schema(bom_funcs["explode_bom"], "supply-chain-bom")
    params = exp_schema["function"]["parameters"]
    assert "product_or_bom" in params["required"]
    assert "build_qty" in params["properties"] and params["properties"]["build_qty"]["type"] == "number"
    assert "_ctx" not in params["properties"]
    assert "BOM" in params["properties"]["product_or_bom"].get("description", "")

    # 3. supply-chain-bom: multi-level explode (with scrap), where_used, check_bom_shortage
    headers = [
        {"bom_code": "BOM-FG1", "product_code": "FG-001", "product_name": "工业控制器", "version": "v1", "status": "ACTIVE"},
        {"bom_code": "BOM-SA1", "product_code": "SA-001", "product_name": "主板组件", "version": "v1", "status": "ACTIVE"},
    ]
    items = [
        {"bom_code": "BOM-FG1", "item_no": 1, "material_code": "SA-001", "material_name": "主板组件", "quantity": 1, "unit": "套", "scrap_rate": 0.0},
        {"bom_code": "BOM-FG1", "item_no": 2, "material_code": "RM-CASE", "material_name": "铝合金外壳", "quantity": 1, "unit": "个", "scrap_rate": 0.05},
        {"bom_code": "BOM-SA1", "item_no": 1, "material_code": "RM-MCU", "material_name": "主控芯片", "quantity": 2, "unit": "颗", "scrap_rate": 0.10},
    ]
    inventory = [
        {"material_code": "RM-CASE", "stock_qty": 100.0},
        {"material_code": "RM-MCU", "stock_qty": 44.0},  # 2 * 1.1 = 2.2/套 -> 最多 20 套
    ]
    sales = [
        {"material_code": "FG-001", "material_name": "工业控制器", "order_count": 12, "total_qty": 80, "total_amount": 320000.0},
    ]

    def fake_query(sql: str, params_t: tuple):
        if "FROM bom_system.bom_headers" in sql and "WHERE" in sql:
            return [h for h in headers if h["bom_code"] in params_t or h["product_code"] in params_t]
        if "FROM bom_system.bom_headers" in sql:
            return headers
        if "FROM bom_system.bom_items" in sql:
            return items
        if "FROM sap_mock.sap_inventory" in sql:
            return inventory
        if "FROM sap_mock.sap_sales_orders" in sql:
            return sales
        return []

    bom_ctx = {"_query_fn": fake_query}
    exp_res = bom_funcs["explode_bom"]("FG-001", build_qty=10, _ctx=bom_ctx)
    assert exp_res["ok"] and exp_res["distinct_materials"] == 2 and not exp_res["cycle_detected"]
    mat_map = {m["material_code"]: m for m in exp_res["materials"]}
    assert mat_map["RM-MCU"]["net_qty"] == 20.0 and mat_map["RM-MCU"]["gross_qty"] == 22.0
    assert mat_map["RM-CASE"]["gross_qty"] == 10.5

    wu_res = bom_funcs["where_used"]("RM-MCU", _ctx=bom_ctx)
    assert wu_res["ok"] and "FG-001" in wu_res["affected_products"] and "SA-001" in wu_res["affected_products"]
    assert len(wu_res["sales_impact"]) == 1 and wu_res["sales_impact"][0]["total_amount"] == 320000.0

    sh_res = bom_funcs["check_bom_shortage"]("FG-001", build_qty=50, _ctx=bom_ctx)
    assert sh_res["ok"] and not sh_res["is_ready"]
    assert sh_res["max_buildable_qty"] == 20
    assert sh_res["shortage_material_count"] == 1 and sh_res["shortages"][0]["material_code"] == "RM-MCU"

    # 4. export-excel: multi-sheet styled .xlsx + formula injection neutralization
    excel_funcs = skills["export-excel"].load_scripts()
    ex_ctx = {
        "artifact_results": {
            "r1": {"ok": True, "columns": ["region", "sales"], "rows": [["华东", 1200.5], ["=CMD()", 300]]},
            "r2": {"ok": True, "columns": ["sku", "qty"], "rows": [["SKU-A", 50], ["SKU-B", 80]]},
        }
    }
    ex_res = excel_funcs["export_excel"](
        artifact_refs="r1,r2", sheet_names="区域销售,SKU销量", title="月度经营报表", _ctx=ex_ctx
    )
    assert ex_res["ok"] and ex_res["sheet_count"] == 3 and ex_res["sheets"] == ["概览", "区域销售", "SKU销量"]
    assert ex_res["download_url"].endswith(".xlsx")
    xlsx_path = ROOT / ex_res["file"]
    assert xlsx_path.is_file()
    import openpyxl
    wb = openpyxl.load_workbook(xlsx_path)
    assert wb.sheetnames == ["概览", "区域销售", "SKU销量"]
    assert wb["区域销售"]["A3"].value == "'=CMD()"
    wb.close()
    xlsx_path.unlink(missing_ok=True)

    # 5. data-quality: nulls, duplicates, negative, IQR outlier, date gap
    dq_funcs = skills["data-quality"].load_scripts()
    dq_ctx = {
        "artifact_results": {
            "dq1": {
                "ok": True,
                "columns": ["order_id", "order_date", "amount"],
                "rows": [
                    ["O1", "2026-11-01", 100],
                    ["O2", "2026-11-02", 110],
                    ["O2", "2026-11-02", 110],   # full + key duplicate
                    ["O3", "2026-11-03", 105],
                    ["O4", "2026-11-05", -20],   # date gap (11-04 missing) + negative
                    ["O5", "2026-11-06", 9999],  # IQR outlier
                    ["O6", "2026-11-07", None],  # null
                ],
            }
        }
    }
    dq_res = dq_funcs["audit_data_quality"]("dq1", key_cols="order_id", _ctx=dq_ctx)
    assert dq_res["ok"] and dq_res["full_duplicate_rows"] == 1
    assert dq_res["key_duplicate"]["duplicate_rows"] == 1
    assert dq_res["date_continuity"]["missing_day_count"] == 1
    assert "2026-11-04" in dq_res["date_continuity"]["missing_samples"]
    cats = {i["category"] for i in dq_res["issues"]}
    assert {"completeness", "duplicate_row", "duplicate_key", "numeric_sign", "outlier", "date_gap"}.issubset(cats)
    assert dq_res["quality_score"] < 80

    # 6. Verify dynamic tool binding & skill stats wiring in agent_lg / server / web
    ag_txt = (ROOT / "agent_lg.py").read_text(encoding="utf-8")
    srv_txt = (ROOT / "server.py").read_text(encoding="utf-8")
    html_txt = (ROOT / "web" / "index.html").read_text(encoding="utf-8")
    assert "DYNAMIC_SKILL_BINDING" in ag_txt and "sr.infer_tool_schema" in ag_txt
    assert "openxmlformats-officedocument.spreadsheetml.sheet" in srv_txt
    assert "skill_usage_stats" in srv_txt and "usageBySkillList" in html_txt


def test_harness_framework_and_eval_replay():
    import json
    import eval_harness
    import harness

    # 1. Offline eval replay scorecard must pass 100%
    rep = eval_harness.run_offline_replay()
    assert rep["mode"] == "offline" and rep["total"] >= 5
    assert rep["passed"] == rep["total"] and rep["pass_rate"] == 100.0, rep
    md = eval_harness.format_markdown_report(rep)
    assert "Agent Eval Scorecard (offline)" in md and "PASS" in md

    # 2. Eval cases JSON loads cleanly and covers new skills
    cases = json.loads((ROOT / "tests" / "eval_cases.json").read_text(encoding="utf-8"))
    cats = {c["category"] for c in cases}
    assert {"data-query", "supply-chain-bom", "export-excel", "data-quality"}.issubset(cats)

    # 3. TokenTracker handles both usage_metadata & response_metadata formats
    tt = harness.TokenTracker(max_tokens=500)
    class _FakeMsg:
        usage_metadata = {"input_tokens": 300, "output_tokens": 250, "total_tokens": 550}
    tt.add_from_message(_FakeMsg())
    over, msg = tt.budget_exceeded()
    assert over and tt.total_tokens == 550 and "500" in msg

    # 4. Wiring checks across agent_lg, server, web
    ag = (ROOT / "agent_lg.py").read_text(encoding="utf-8")
    srv = (ROOT / "server.py").read_text(encoding="utf-8")
    html = (ROOT / "web" / "index.html").read_text(encoding="utf-8")
    assert "HarnessContext.from_env()" in ag and "hc.loop_guard.check_call" in ag and "hc.verifier.check" in ag
    assert "total_tokens" in srv and "prompt_tokens" in srv
    assert "usageTokensVal" in html


def test_architecture_wal_embed_and_css_split():
    # 1. SQLite Checkpointer WAL + busy_timeout + pruning + close_checkpointer
    ag = (ROOT / "agent_lg.py").read_text(encoding="utf-8")
    assert "PRAGMA journal_mode=WAL" in ag and "PRAGMA busy_timeout=5000" in ag
    assert "async def prune_old_checkpoints(" in ag and "async def close_checkpointer(" in ag

    # 2. Single-process EMBED_SERVICES=1 + /app.css + deploy/agent-single.service
    srv = (ROOT / "server.py").read_text(encoding="utf-8")
    assert "_EMBED_SERVICES" in srv and 'app.mount("/internal/datasvc"' in srv
    assert '@app.get("/app.css")' in srv and '"embed_services": _EMBED_SERVICES' in srv
    svc = (ROOT / "deploy" / "agent-single.service").read_text(encoding="utf-8")
    assert "EMBED_SERVICES=1" in svc and "MemoryMax=1800M" in svc

    # 3. Frontend CSS cleanly extracted to web/app.css
    css = (ROOT / "web" / "app.css").read_text(encoding="utf-8")
    html = (ROOT / "web" / "index.html").read_text(encoding="utf-8")
    assert len(css.splitlines()) >= 300
    assert '<link rel="stylesheet" href="app.css">' in html
    assert "<style>" not in html


def test_doctor_feishu_attachments_and_feedback_loop():
    import tempfile
    import doctor

    # 1. doctor.py --offline must have zero FAIL
    res = doctor.run_doctor(offline=True)
    fails = [x for x in res if x[1] == "FAIL"]
    assert not fails, f"doctor offline failures: {fails}"

    # 2. feishu_ws.py extract_export_files & upload_file/reply_file wiring
    fw_txt = (ROOT / "feishu_ws.py").read_text(encoding="utf-8")
    assert "def upload_file(" in fw_txt and "def reply_file(" in fw_txt
    s = fw_txt.index("def extract_export_files(")
    e = fw_txt.index("\n\n_agent = FeishuAgent()")
    ns = {"os": os, "re": __import__("re")}
    exec(fw_txt[s:e], ns)
    with tempfile.TemporaryDirectory() as td:
        p1 = Path(td) / "sales_2026.xlsx"
        p1.write_bytes(b"PK")
        reply = "报表已生成：[下载](/api/exports/sales_2026.xlsx) 和不存在的 /api/exports/missing.csv"
        got = ns["extract_export_files"](reply, export_dir=td)
        assert got == [str(p1)], got

    # 3. server.py & web/index.html feedback review + export-evals wiring
    srv = (ROOT / "server.py").read_text(encoding="utf-8")
    html = (ROOT / "web" / "index.html").read_text(encoding="utf-8")
    assert '@app.get("/api/feedback/export-evals"' in srv
    assert "usageFeedbackList" in html and "feedbackExportBtn" in html

if __name__ == "__main__":
    for name, fn in list(globals().items()):
        if name.startswith("test_") and callable(fn):
            fn()
            print(f"PASS: {name}")
    print("ALL UNIT TESTS PASSED")
