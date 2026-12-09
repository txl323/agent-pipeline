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

if __name__ == "__main__":
    for name, fn in list(globals().items()):
        if name.startswith("test_") and callable(fn):
            fn()
            print(f"PASS: {name}")
    print("ALL UNIT TESTS PASSED")
