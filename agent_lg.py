"""LangGraph 版 Agent 核心：StateGraph 编排 + Agent Skills 运行时。

图结构：
  START -> agent -> (条件边)
    有工具调用 -> skill_exec -> agent
    无工具调用且需验证 -> verify -> agent
    否则 -> END

- agent 节点：LLM 流式决策（技能选择/回复生成），SSE 事件透传
- skill_exec 节点：执行技能函数（第二层披露：按需加载脚本）+ 技能记忆写入
- verify 节点：数据充分性检查（PASS/补充/REPLAN），不足时注入消息回 agent
- SSE 事件协议与原版 agent.py 一致（前端零改动）
"""

from __future__ import annotations

import json
import os
import re
import time
import asyncio
from typing import Any, Callable, TypedDict

from dotenv import load_dotenv
from langchain_core.messages import AIMessage, HumanMessage, SystemMessage, ToolMessage
from langchain_openai import ChatOpenAI
from langgraph.graph import END, START, StateGraph
from langgraph.config import get_stream_writer
from langgraph.checkpoint.memory import InMemorySaver

import skill_runtime as sr
import nlsql
import logging as _logging

_log = _logging.getLogger("agent_lg")

load_dotenv()
# ---------------- LangGraph 状态能力（阶段③） ----------------
# Checkpointer：默认内存版；设 LG_CHECKPOINT_DB=路径 时用 SQLite 持久化（重启不丢状态）。
# AsyncSqliteSaver 需要 running event loop，延迟到首次 async 调用时创建。
_CHECKPOINT_DB = os.environ.get("LG_CHECKPOINT_DB", "")
_CHECKPOINTER: Any = None


async def _get_checkpointer() -> Any:
    global _CHECKPOINTER
    if _CHECKPOINTER is None:
        if _CHECKPOINT_DB:
            import aiosqlite
            from langgraph.checkpoint.sqlite.aio import AsyncSqliteSaver
            conn = await aiosqlite.connect(_CHECKPOINT_DB)
            _CHECKPOINTER = AsyncSqliteSaver(conn)
        else:
            _CHECKPOINTER = InMemorySaver()
    return _CHECKPOINTER
# 确认门：高基维度（全量无过滤时结果集可能较大）
_HIGH_CARD_DIMS = {"customer", "material_code"}

# ---------------- plan 缓存（阶段B） ----------------
# 问题指纹 → 已确认的查询计划。键含语义层版本：semantic_v1.yaml 变更后自动失效。
_PLAN_CACHE: dict[str, dict] = {}
_PLAN_CACHE_MAX = 100


def _question_fingerprint(question: str, user_regions: list[str] | None = None) -> str:
    """问题归一化指纹：含区域权限隔离键，避免跨权限缓存串扰。"""
    q_norm = re.sub(r"[^0-9A-Za-z一-龥]+", "", question).lower()[:120]
    if not q_norm:
        return ""
    r_key = "*" if user_regions is None else ",".join(sorted(str(r) for r in user_regions))
    return f"{r_key}::{q_norm}"


def _plan_cache_lookup(question: str, user_regions: list[str] | None = None) -> str | None:
    """命中返回缓存的 plan_json（语义层版本不匹配视为未命中并清除）。"""
    fp = _question_fingerprint(question, user_regions)
    if not fp:
        return None
    entry = _PLAN_CACHE.get(fp)
    if not entry:
        return None
    if entry.get("sem_ver") != nlsql.semantic_version():
        _PLAN_CACHE.pop(fp, None)
        return None
    return entry.get("plan_json")


def _plan_cache_store(question: str, plan_json: str, user_regions: list[str] | None = None) -> None:
    fp = _question_fingerprint(question, user_regions)
    if not fp or not plan_json:
        return
    if len(_PLAN_CACHE) >= _PLAN_CACHE_MAX:
        oldest = min(_PLAN_CACHE, key=lambda k: _PLAN_CACHE[k].get("ts", 0))
        _PLAN_CACHE.pop(oldest, None)
    _PLAN_CACHE[fp] = {"plan_json": plan_json, "sem_ver": nlsql.semantic_version(),
                       "ts": time.time()}


def _gate_reason(fname: str, args: dict) -> str:
    """确认门判定：敏感查询（free_query）或大结果集风险（全量+高基维度）需用户确认。"""
    if fname == "free_query":
        return "free_query 自由 SQL（敏感查询）"
    if fname == "query_data":
        pj = args.get("plan_json")
        if isinstance(pj, str):
            try:
                pj = json.loads(pj)
            except json.JSONDecodeError:
                pj = {}
        if isinstance(pj, dict):
            tm = pj.get("time_macro") or "all"
            dims = pj.get("dimensions") or []
            if tm == "all" and not pj.get("filters") and any(d in _HIGH_CARD_DIMS for d in dims):
                return "大结果集风险查询（全量+高基维度，无时间范围与过滤条件）"
    return ""


async def list_state_history(thread_id: str, limit: int = 20) -> list[dict]:
    """状态回放：列出线程的检查点历史（step/步数/待执行工具/回复摘要）。"""
    out: list[dict] = []
    try:
        cp = await _get_checkpointer()
        async for t in cp.alist({"configurable": {"thread_id": thread_id}}, limit=limit):
            cv = t.checkpoint.get("channel_values") or {}
            out.append({
                "checkpoint_id": t.config.get("configurable", {}).get("checkpoint_id", ""),
                "step": t.metadata.get("step"),
                "ts": t.checkpoint.get("ts", ""),
                "steps": cv.get("steps", 0),
                "pending_tools": [c.get("name") for c in (cv.get("pending_calls") or [])],
                "trace_rounds": len(cv.get("trace") or []),
                "reply_preview": (cv.get("final_reply") or "")[:120],
            })
    except Exception:  # noqa: BLE001
        pass
    return out
MAX_STEPS = 15
VERIFY_MAX_ROUNDS = 2

SYSTEM_PROMPT = """你是一个能干的智能助手，通过技能（skills）完成用户的任务。

【技能体系】系统提供以下技能（每个技能是一个目录，含 SKILL.md 说明与实现脚本）。此处只列出技能名与简介，详细用法须加载后获取：
{skill_list}

【技能加载（重要）】调用任何技能的底层工具前，必须先调用 load_skill(skill_name) 加载该技能的 SKILL.md 正文（含参数契约、决策规则与失败处理）。未加载技能直接调用其底层工具会被系统拒绝。

【技能使用规范】
1. 按任务分类选技能：业务取数 → data-query；归因/集中度/异常诊断 → data-analysis；定制复杂图 → chart；明确导出 → export-csv；结构化分析报告 → report-summary；外部公网信息 → web-search；闲聊/翻译 → 直接回答；
2. 技能的详细用法在 load_skill 加载的 SKILL.md 正文中，调用工具时按其参数契约传参；
3. 一次规划：回答前想清楚需要哪几个查询，一次规划好再执行，不要查一步看一步；
4. 数据复用：同一会话内已查到的数据直接复用，严禁对同一数据反复查询；
5. 失败处理：工具返回 ok=false 时，根据 error 提示修正后重试（换指标名/维度名/调整 SQL），不要原样重试；
6. 歧义与未知指标处理：语义层已预设的指标、或用户已说明算法/本会话已确认过口径的指标，直接查询计算，严禁多余反问；仅当用户询问语义层未定义且口径未知的业务指标（如自定毛利率、复购率等）或问法存在真实歧义时，才先反问让用户描述计算公式（回复末尾加【待确认】），收到后立即自动计算并出数；
7. 画图规范：分布/趋势/占比/对比类多行数据 draw=true；结构/字段/单值/清单类 draw=false；中间步骤查询一律 draw=false；用户明确要求图型（双轴/热力/箱线/facet 等）或说『画图』时，必须先 load_skill 加载 chart 技能，按其 SKILL.md 直接编写 Vega-Lite spec（encoding.field 必须是结果集真实列名；禁止写 data 字段和业务数据值；布局数字如 width/maxbins 合法），然后用 validate_inject 校验并注入数据生成图表；非法 spec 按错误提示修正后重试，仍非法走默认图型（无需 load_skill，系统按查询返回的 chart_type 兜底出图）；
8. 导出门槛：export_csv 仅在用户消息中出现明确导出意图（导出/下载/保存文件/要 CSV/拿明细文件）时才可使用；用户只是想看数据时一律用 data-query 查询展示，禁止擅自导出文件；意图模糊时先反问确认；
9. 回答规范：所有数字必须来自工具返回结果，严禁编造；结果已图表化展示时回复只写 3-5 句关键结论；对比类问题必须覆盖最高/最低/差距/异常；引用 URL 必须真实。结果 ≤ 20 行时必须逐项列全每一条，禁止用『第五名』『其余』『另一个』等模糊指代代替未列出的项。

【技能记忆】以下是跨会话的技能使用记录，供参考避免重复失败尝试：
{skill_memory}"""

_VERIFY_SYSTEM = """你是数据分析验证员。根据对话历史判断已有数据是否足以回答用户最后的问题：
- 数据充分、能直接回答 -> 只回复 PASS
- 数据不足/数值明显异常/缺少关键维度或时间范围 -> 用一句话说明缺什么、需要补充什么查询（不要调用工具，不要展开分析）
- 执行计划与实际情况不符（如计划要环比但数据只有一期、计划维度不存在、计划步骤不可行）-> 以 REPLAN: 开头，一句话说明原计划哪步不可行及原因，并给出调整后的做法"""


class AgentState(TypedDict):
    messages: list
    trace: list
    evidences: list
    verify_rounds: int
    steps: int
    pending_calls: list
    final_reply: str


def _build_skill_tools(skills: dict) -> tuple[list[dict], dict, dict]:
    tools: list[dict] = []
    registry: dict[str, Callable] = {}
    skill_of: dict[str, str] = {}   # 底层工具名 -> 所属技能名（门禁用）
    for sk in skills.values():
        try:
            funcs = sk.load_scripts()
        except Exception:  # noqa: BLE001
            continue
        _INTERNAL_HELPERS = {"validate_inject_detail", "validate_public_url"}
        for fname, fn in funcs.items():
            if fname in registry:
                continue
            registry[fname] = fn
            if fname in _INTERNAL_HELPERS:
                continue
            skill_of[fname] = sk.name
            tools.append({
                "type": "function",
                "function": {
                    "name": fname,
                    "description": f"[{sk.name}] {sk.description[:200]}",
                    "parameters": {"type": "object", "properties": {}},
                },
            })
    return tools, registry, skill_of


_PARAM_SCHEMAS = {
    "query_data": ({"plan_json": {"type": "string", "description": "Plan JSON 字符串，支持 metric / metrics、custom_metrics([{name,formula}])+datasource(按用户确认后的计算公式执行)、dimensions、filters、time_macro、date_range、order_by、limit、compare"},
                    "draw": {"type": "boolean", "description": "是否生成图表"},
                    "chart_type": {"type": "string", "enum": ["bar", "pie", "line", "scatter", "dual", "stacked", "auto"]}}, ["plan_json"]),
    "free_query": ({"sql": {"type": "string", "description": "SELECT 语句，表带库名前缀如 sap_mock.sap_sales_orders"},
                     "params_json": {"type": "string", "description": "参数 JSON 数组"},
                     "draw": {"type": "boolean"},
                     "chart_type": {"type": "string", "enum": ["bar", "pie", "line", "scatter", "dual", "stacked", "auto"]}}, ["sql"]),
    "explore_schema": ({"database": {"type": "string", "description": "库名：bom_system/mdm_platform/sap_mock"},
                        "table": {"type": "string", "description": "表名"}}, []),
    "table_stats": ({"database": {"type": "string"}, "table": {"type": "string"}}, ["database", "table"]),
    "web_search": ({"query": {"type": "string", "description": "搜索关键词"},
                    "max_results": {"type": "integer"}}, ["query"]),
    "fetch_url": ({"url": {"type": "string", "description": "网页地址"}}, ["url"]),
    "export_csv": ({"artifact_ref": {"type": "string", "description": "已有查询结果引用 ID（推荐，零重查库直接导出）"},
                    "plan_json": {"type": "string", "description": "语义层 Plan JSON（受限区域用户推荐）"},
                    "sql": {"type": "string", "description": "SELECT 语句（受限用户请改用 artifact_ref 或 plan_json）"},
                    "filename": {"type": "string", "description": "导出文件名（可选）"}}, []),
    "inspect_result": ({"artifact_ref": {"type": "string", "description": "已有查询结果的 artifact_ref"},
                        "offset": {"type": "integer", "description": "起始行偏移（默认 0）"},
                        "limit": {"type": "integer", "description": "返回行数（默认 20，最大 100）"},
                        "filter_col": {"type": "string", "description": "按列名过滤（可选）"},
                        "filter_val": {"type": "string", "description": "过滤包含值（可选）"}}, ["artifact_ref"]),
    "load_skill_resource": ({"skill_name": {"type": "string", "description": "技能名，如 data-query"},
                             "rel_path": {"type": "string", "description": "相对路径，如 references/plan_schema.md"}}, ["skill_name", "rel_path"]),
    "analyze_distribution": ({"artifact_ref": {"type": "string", "description": "已有查询结果的 artifact_ref"},
                              "value_col": {"type": "string", "description": "数值列名（可选，留空自动识别）"},
                              "dim_col": {"type": "string", "description": "维度列名（可选，留空自动识别）"},
                              "top_n": {"type": "integer", "description": "头部/尾部展示条数（默认 5）"}}, ["artifact_ref"]),
    "analyze_variance": ({"current_ref": {"type": "string", "description": "本期查询结果 artifact_ref"},
                          "previous_ref": {"type": "string", "description": "对比期查询结果 artifact_ref"},
                          "dim_col": {"type": "string", "description": "归因维度列名（可选）"},
                          "value_col": {"type": "string", "description": "数值列名（可选）"},
                          "top_n": {"type": "integer", "description": "Top 拉动/拖累项数量（默认 5）"}}, ["current_ref", "previous_ref"]),
    "publish_report": ({"conclusion": {"type": "string", "description": "1-2 句核心总结论"},
                        "findings": {"type": "array", "items": {"type": "string"}, "description": "关键发现列表"},
                        "evidence": {"type": "array", "items": {"type": "string"}, "description": "真实数据证据列表"},
                        "risks": {"type": "array", "items": {"type": "string"}, "description": "风险与口径局限列表（可选）"},
                        "suggestions": {"type": "array", "items": {"type": "string"}, "description": "可执行业务建议列表（可选）"}}, ["conclusion", "findings", "evidence"]),
    "load_skill": ({"skill_name": {"type": "string", "description": "要加载的技能名，如 data-query / web-search / export-csv"}}, ["skill_name"]),
    "validate_inject": ({"spec_json": {"type": "string", "description": "Vega-Lite spec JSON 字符串：必须含 mark/layer/facet/concat 之一，encoding.field 用结果集真实列名，禁止 data 字段与业务数据值，布局数字（width/maxbins 等）合法"},
                         "artifact_ref": {"type": "string", "description": "可选：指定要绘图的查询结果 artifact_ref（默认使用最近一次成功查询结果）"}}, ["spec_json"]),
}


def _patch_tool_schemas(tools: list[dict]) -> None:
    for t in tools:
        name = t["function"]["name"]
        if name in _PARAM_SCHEMAS:
            props, req = _PARAM_SCHEMAS[name]
            t["function"]["parameters"] = {"type": "object", "properties": props, "required": req}


def _compress_tool_result(tool: str, result) -> str:
    if tool in ("query_data", "free_query") and isinstance(result, dict) and result.get("ok"):
        rows = result.get("rows", [])
        cols = result.get("columns", [])
        row_count = result.get("row_count", len(rows))
        stats = result.get("stats") or {}
        truncated = bool(stats.get("truncated"))

        def _fmt_row(r) -> str:
            return " | ".join(f"{c}={v}" for c, v in zip(cols, r))

        # 三档分级预览：小结果集全量 / 中结果集头尾 / 大或已截断结果集前 3 行
        if row_count <= 20:
            preview = "\n".join(_fmt_row(r) for r in rows)
            cover = f"已展示全部 {row_count} 行。"
        elif row_count <= 100 and not truncated:
            head_n, tail_n = 10, 3
            if row_count <= head_n + tail_n:
                preview = "\n".join(_fmt_row(r) for r in rows)
                cover = f"已展示全部 {row_count} 行。"
            else:
                shown_n = head_n + tail_n
                preview = ("\n".join(_fmt_row(r) for r in rows[:head_n]) + "\n…\n"
                           + "\n".join(_fmt_row(r) for r in rows[-tail_n:]))
                cover = (f"已展示 {shown_n}/{row_count} 行（前 {head_n} + 后 {tail_n}），"
                         f"其余 {row_count - shown_n} 行未展示，仅体现在图表中。"
                         "禁止描述未展示的行；用户若要求全部列举，建议缩小范围或导出。")
        else:
            preview = "\n".join(_fmt_row(r) for r in rows[:3])
            cover = "结果已截断（LIMIT），仅展示前 3 行，分析仅基于已返回行，禁止外推。"

        single = row_count <= 1
        if single:
            chart_note = "注意：结果只有一行，系统未生成图表。如用户要求画图，必须解释原因并建议对比/分布类问法。"
        elif result.get("draw", True):
            if row_count <= 20:
                chart_note = "结果已自动以图表报表形式展示给用户。结果行数少，回复必须逐项列全每一行（名称+数值），禁止用『第五名』『其余』等模糊指代。"
            else:
                chart_note = "结果已自动以图表报表形式展示给用户。回复默认不重复输出数据明细，只写3-5句关键结论与解读。"
        else:
            chart_note = "本次查询未生成图表（draw=false），请用文字清晰回答。"
        stats_line = ""
        if stats.get("metric_col"):
            mx, mn = stats.get("max", {}), stats.get("min", {})
            stats_line = (f"\n统计摘要（代码计算，可信）: 指标列={stats.get('metric_col')}，"
                          f"最高={mx.get('value')}（行={mx.get('row')}），"
                          f"最低={mn.get('value')}（行={mn.get('row')}），"
                          f"总量={stats.get('total')}，行数={stats.get('row_count')}，"
                          f"{'结果已截断（LIMIT），分析仅基于已返回行' if stats.get('truncated') else '未截断'}")
        ref = result.get("artifact_ref") or ""
        ref_line = f"\n完整结果已存 artifact（ref={ref}），追问细节时引用此 ref，不要重查库" if ref else ""
        return (f"查询成功，共 {row_count} 行\n"
                f"列: {cols}\n数据:\n{preview}\n覆盖声明: {cover}\nSQL: {result.get('sql', '')}\n{chart_note}"
                f"{stats_line}{ref_line}\n注意：分析结论中的数字必须使用统计摘要与已展示行中的真实数字，严禁编造或外推未返回的行。")
    if tool == "web_search" and isinstance(result, list):
        lines = []
        for r in result[:6]:
            lines.append(f"- {str(r.get('title', ''))[:60]}\n  {str(r.get('snippet', ''))[:120]}\n  来源: {r.get('url', '')}")
        return "\n".join(lines) if lines else "（无搜索结果）"
    text = str(result)
    return text[:3000] + ("\n…（内容过长已截断）" if len(text) > 3000 else "")


def _collect_evidence(tool: str, args: dict, result, evidences: list) -> None:
    if tool == "web_search" and isinstance(result, list):
        for r in result[:6]:
            url = str(r.get("url", "")).strip()
            if url.startswith("http"):
                evidences.append({"url": url[:768], "title": str(r.get("title", ""))[:256],
                                  "excerpt": str(r.get("snippet", ""))[:500]})
    elif tool == "fetch_url" and isinstance(result, str) and not result.startswith("抓取失败"):
        url = str(args.get("url", "")).strip()
        if url.startswith("http"):
            evidences.append({"url": url[:768], "title": "", "excerpt": result[:500]})


async def run_agent_stream(messages: list[dict], mode: str = "standard",
                           plan: dict | None = None, sid: str = "",
                           user_regions: list[str] | None = None,
                           thread_id: str = "",
                           confirm_handler: Callable[[dict], Any] | None = None):
    """LangGraph 原生流式主入口：异步生成器，逐项产出 (event, payload)。

    - LLM token 流由 graph.astream(stream_mode=["messages","custom"]) 框架事件路由：
      reasoning_content -> thinking；content -> reply（逐 token，不攒）
    - 业务事件（status/tool_start/tool_end/skill_loaded/replan/chart/confirm_request）
      由节点内 get_stream_writer() 写入 custom 流，此处透传
    - 最后产出 ("final", {reply, steps, evidences, trace, report})
    user_regions：区域权限（服务端注入，None 不受限），经 _ctx 下传数据服务，不进 LLM schema。
    confirm_handler：异步回调 async fn(payload) -> bool（确认门，保留回调式，不切原生 HITL）。
    """
    skills = sr.load_skills()
    sr.init_memory()
    tools, registry, skill_of = _build_skill_tools(skills)
    # load_skill 常驻工具：渐进式披露第二层入口（加载技能 SKILL.md 正文）
    tools.append({
        "type": "function",
        "function": {
            "name": "load_skill",
            "description": "加载技能的 SKILL.md 正文（含参数契约与决策规则）。调用任何技能的底层工具前必须先加载对应技能。",
            "parameters": {"type": "object", "properties": {}, "required": []},
        },
    })
    tools.append({
        "type": "function",
        "function": {
            "name": "load_skill_resource",
            "description": "第三层披露：按需读取技能 references/ 目录下的参考文档（如 references/plan_schema.md）。",
            "parameters": {"type": "object", "properties": {}, "required": []},
        },
    })
    _patch_tool_schemas(tools)
    # 已加载技能集合（门禁：未加载技能的底层工具拒绝执行）
    loaded_skills: set[str] = set()
    # 图表候选（统一出图：工具执行只暂存，验证通过/流程收尾后只发最后一张）
    chart_candidate: list[dict] = []
    # 最近成功查询结果槽位（完整 columns/rows）：validate_inject 显式取数，
    # 不依赖会被 clear() 的 chart_candidate，规避时序问题
    last_query_result: dict = {}
    artifact_results: dict[str, dict] = {}
    report_holder: list[dict] = []

    skill_list = "\n".join(f"- {sk.name}: {sk.description}" for sk in skills.values())
    system_text = SYSTEM_PROMPT.replace("{skill_list}", skill_list).replace("{skill_memory}", sr.memory_context())

    model = "deepseek-reasoner" if mode == "deep" else "deepseek-chat"
    llm = ChatOpenAI(model=model, api_key=os.environ["DEEPSEEK_API_KEY"],
                     base_url=os.environ["DEEPSEEK_BASE_URL"],
                     temperature=0, streaming=True).bind_tools(tools)
    verify_llm = ChatOpenAI(model="deepseek-chat", api_key=os.environ["DEEPSEEK_API_KEY"],
                            base_url=os.environ["DEEPSEEK_BASE_URL"], temperature=0.1)

    hist: list = [SystemMessage(content=system_text)]
    for m in messages:
        content = (m.get("content") or "").split("<!--CHART:")[0].split("<!--KPI:")[0].split("<!--REPORT:")[0].rstrip()
        if not content:
            continue
        hist.append(HumanMessage(content=content) if m.get("role") == "user" else AIMessage(content=content))

    # plan 缓存命中（阶段B）：注入已确认计划，跳过重新规划
    _last_question = next((m.get("content") or "" for m in reversed(messages)
                          if m.get("role") == "user"), "")
    _cached_plan = _plan_cache_lookup(_last_question, user_regions)
    if _cached_plan:
        hist[0] = SystemMessage(content=hist[0].content +
            "\n【计划缓存】该问题此前已执行过查询计划且成功，直接复用（不要重新规划）：\n"
            + _cached_plan +
            "\n先 load_skill 加载 data-query 技能，然后按上述计划原样调用 query_data（参数不变），拿到结果后直接作答。")
        yield ("status", {"text": "（命中计划缓存，复用已确认查询计划）"})
    # 本轮成功计划采集容器（首个成功的 query_data 计划）
    _good_plan: list[str] = []
    # ---------------- 图节点 ----------------

    async def agent_node(state: AgentState) -> dict:
        """agent 节点：LLM 流式决策（带过程话术预缓冲与 reply_clear，消除前端闪烁）。"""
        tc_acc: dict[int, dict] = {}
        buffer = ""
        pre_buf = ""
        flushed_reply = False
        has_tc = False
        _PRE_BUF_LIMIT = 48
        writer = get_stream_writer()

        async for chunk in llm.astream(state["messages"]):
            tccs = getattr(chunk, "tool_call_chunks", None) or []
            if tccs and not has_tc:
                has_tc = True
                if flushed_reply:
                    writer(("reply_clear", {}))
                    flushed_reply = False
                pre_buf = ""
            if chunk.content:
                buffer += chunk.content
                if not has_tc:
                    if flushed_reply:
                        writer(("reply", {"text": chunk.content}))
                    else:
                        pre_buf += chunk.content
                        if len(pre_buf) >= _PRE_BUF_LIMIT:
                            writer(("reply", {"text": pre_buf}))
                            pre_buf = ""
                            flushed_reply = True
            for tcc in tccs:
                idx = tcc.get("index") if tcc.get("index") is not None else 0
                acc = tc_acc.setdefault(idx, {"id": "", "name": "", "args": ""})
                if tcc.get("id"):
                    acc["id"] = tcc["id"]
                if tcc.get("name"):
                    acc["name"] = tcc["name"]
                if tcc.get("args"):
                    acc["args"] += tcc["args"]
        if not has_tc and pre_buf:
            writer(("reply", {"text": pre_buf}))
        norm = []
        for i, acc in sorted(tc_acc.items()):
            if not acc["name"]:
                continue
            try:
                args = json.loads(acc["args"]) if acc["args"] else {}
            except json.JSONDecodeError:
                args = {}
            if not isinstance(args, dict):
                args = {}
            norm.append({"name": acc["name"], "args": args,
                         "id": acc["id"] or f"call_{state['steps']}_{i}"})
        # 过程话术分离：有工具调用的轮次 content 只进 status（过程面板），
        # 不混入正式回复与会话历史；最终回复一次性 emit（不逐字流式）
        if norm:
            if buffer:
                get_stream_writer()(("status", {"text": buffer}))
        ai = AIMessage(content=buffer if buffer else "（正在调用工具）")
        if norm:
            ai.tool_calls = norm
        return {"messages": state["messages"] + [ai], "pending_calls": norm,
                "final_reply": buffer, "steps": state["steps"] + 1}

    async def skill_node(state: AgentState) -> dict:
        """skill_exec 节点：执行技能函数 + 记忆写入。"""
        msgs = list(state["messages"])
        trace = list(state["trace"])
        evidences = list(state["evidences"])
        step = state["steps"]
        for tc in state["pending_calls"]:
            fname = tc["name"]
            args = tc.get("args") or {}
            if isinstance(args, str):
                try:
                    args = json.loads(args)
                except json.JSONDecodeError:
                    args = {}
            get_stream_writer()(("tool_start", {"tool": fname, "args": args}))
            if fname == "load_skill":
                # 渐进式披露第二层：按需加载技能正文，并附带 references/ 清单（data-query 自动内联 plan_schema.md）
                sname = str(args.get("skill_name", "")).strip()
                try:
                    body = sr.load_skill_body(sname)
                    sk = skills.get(sname)
                    ver = sk.version if sk else "unknown"
                    res_list = sr.list_skill_resources(sname)
                    if sname == "data-query" and "references/plan_schema.md" in res_list:
                        body = body + "\n\n---\n" + sr.load_skill_resource(sname, "references/plan_schema.md")
                    elif res_list:
                        body = body + "\n\n可用参考资源（可用 load_skill_resource 按需读取）: " + ", ".join(res_list)
                    loaded_skills.add(sname)
                    result = {"ok": True, "skill": sname, "version": ver, "body": body}
                    get_stream_writer()(("skill_loaded", {"skill": sname, "version": ver,
                                          "body_path": f"skills/{sname}/SKILL.md",
                                          "resources": [f"skills/{sname}/SKILL.md"] + [f"skills/{sname}/{r}" for r in res_list]}))
                except Exception as e:  # noqa: BLE001
                    result = {"ok": False, "error": f"技能加载失败: {e}"}
            elif fname == "load_skill_resource":
                sname = str(args.get("skill_name", "")).strip()
                rpath = str(args.get("rel_path", "")).strip()
                try:
                    text = sr.load_skill_resource(sname, rpath)
                    result = {"ok": True, "skill": sname, "rel_path": rpath, "content": text}
                except Exception as e:  # noqa: BLE001
                    result = {"ok": False, "error": f"资源读取失败: {e}"}
            elif skill_of.get(fname) and skill_of[fname] not in loaded_skills:
                # 门禁：未加载技能的底层工具拒绝执行，引导模型先 load_skill
                owner = skill_of[fname]
                result = {"ok": False, "error": f"技能 {owner} 未加载：请先调用 load_skill（skill_name 为 {owner}）加载其 SKILL.md，阅读参数契约后再调用 {fname}"}
            else:
                fn = registry.get(fname)
                if fn is None:
                    result = {"ok": False, "error": f"未知工具: {fname}"}
                else:
                    # 确认门（阶段③）：敏感/大结果集查询须用户确认后才执行
                    reason = _gate_reason(fname, args)
                    if reason:
                        gate_payload = {"tool": fname, "reason": reason,
                                        "args": {k: args.get(k) for k in ("sql", "plan_json") if k in args}}
                        if confirm_handler is not None:
                            # 服务端路径：异步回调等待用户应答（confirm_request 由 server 发出）
                            approved = bool(await confirm_handler(gate_payload))
                        else:
                            # 无确认通道时的兜底：拒绝执行，防止敏感查询旁路
                            approved = False
                        if not approved:
                            get_stream_writer()(("tool_end", {"tool": fname, "preview": "用户已拒绝本次查询"}))
                            trace.append({"round": step, "tool": fname,
                                          "query": "（确认门：用户拒绝）" + str(args)[:100], "urls": []})
                            msgs.append(ToolMessage(content="用户拒绝了本次查询。注意：这是用户明确意愿，禁止再用 free_query 或同类大范围查询重试（会被再次拒绝）。只能：①改用语义层 query_data 并加时间范围/过滤条件缩小结果集；②或直接基于已有数据回答，并向用户说明被拒原因与替代问法",
                                                    tool_call_id=str(tc.get("id") or f"call_{step}")))
                            continue
                    try:
                        _ctx = {"user_regions": user_regions, "sid": sid, "artifact_results": artifact_results}
                        if fname in ("query_data", "free_query", "export_csv", "inspect_result", "analyze_distribution", "analyze_variance"):
                            result = await asyncio.to_thread(fn, **args, _ctx=_ctx)
                        elif fname == "validate_inject":
                            target_ref = str(args.get("artifact_ref") or "").strip()
                            target_res = artifact_results.get(target_ref) if target_ref else last_query_result
                            if not target_res:
                                _log.warning("chart: validate_inject 调用时查询结果槽位为空")
                                result = {"ok": False, "valid": False,
                                          "error": f"未找到可用查询结果（ref={target_ref or 'latest'}）：请先执行 query_data/free_query 再出图"}
                            else:
                                try:
                                    spec = json.loads(args.get("spec_json") or "{}")
                                except Exception as e:  # noqa: BLE001
                                    result = {"ok": False, "valid": False,
                                              "error": f"spec_json 解析失败: {e}",
                                              "columns": target_res.get("columns", [])}
                                else:
                                    detail_fn = registry.get("validate_inject_detail")
                                    if detail_fn is not None:
                                        injected, err_msg = detail_fn(spec, target_res)
                                    else:
                                        injected = fn(spec, target_res)
                                        err_msg = "spec 校验失败：含 data 字段、缺少 mark/layer/facet/concat 结构，或 encoding.field 不在结果集列中"
                                    if injected is None:
                                        result = {"ok": False, "valid": False,
                                                  "error": err_msg,
                                                  "columns": target_res.get("columns", [])}
                                    else:
                                        result = {"ok": True, "valid": True,
                                                  "vega_spec": injected,
                                                  "columns": target_res.get("columns", [])}
                        else:
                            result = await asyncio.to_thread(fn, **args)
                    except TypeError:
                        try:
                            result = await asyncio.to_thread(fn, **args)
                        except Exception as e:  # noqa: BLE001
                            result = {"ok": False, "error": f"执行失败: {e}"}
                    except Exception as e:  # noqa: BLE001
                        result = {"ok": False, "error": f"执行失败: {e}"}
            preview = json.dumps(result, ensure_ascii=False)[:200] if not isinstance(result, str) else result[:200]
            get_stream_writer()(("tool_end", {"tool": fname, "preview": preview}))
            # 单行结果推送轻量 KPI 卡片事件（不进 chart_candidate，保持单值不出图契约）
            if (fname in ("query_data", "free_query") and isinstance(result, dict)
                    and result.get("ok") and result.get("row_count", 0) == 1):
                get_stream_writer()(("kpi", {
                    "columns": result.get("columns", []),
                    "rows": result.get("rows", []),
                    "row_count": 1,
                    "sql": result.get("sql", ""),
                    "sem_ver": result.get("sem_ver", ""),
                    "compare": result.get("compare"),
                }))
            # 图表候选：按 artifact_ref 去重，支持一轮多图（最多保留 4 张）
            if (fname in ("query_data", "free_query") and isinstance(result, dict)
                    and result.get("ok") and result.get("draw", True)
                    and result.get("row_count", 0) > 1):
                rc = result.get("row_count", 0)
                aref = str(result.get("artifact_ref") or f"chart_{step}")
                payload_c = {
                    "artifact_ref": aref,
                    "columns": result.get("columns", []),
                    "rows": result.get("rows", [])[:100],
                    "row_count": rc,
                    "top_n": min(100, rc),
                    "total_count": rc,
                    "truncated": rc > 100,
                    "sql": result.get("sql", ""),
                    "sem_ver": result.get("sem_ver", ""),
                    "chart_type": result.get("chart_type", "auto"),
                }
                idx_existing = next((i for i, c in enumerate(chart_candidate) if c.get("artifact_ref") == aref), -1)
                if idx_existing >= 0:
                    chart_candidate[idx_existing] = payload_c
                else:
                    chart_candidate.append(payload_c)
                    if len(chart_candidate) > 4:
                        del chart_candidate[:-4]
            # 查询结果槽位（职责独立于自动出图）：任何成功查询（含 draw=false 的中间步骤）
            # 都记录完整结果，供 validate_inject 取数；出不出默认图仍由上面的 chart_candidate 控制
            if (fname in ("query_data", "free_query") and isinstance(result, dict)
                    and result.get("ok") and result.get("artifact_ref")):
                artifact_results[str(result["artifact_ref"])] = {
                    "ok": True,
                    "columns": result.get("columns", []),
                    "rows": result.get("rows", []),
                    "row_count": result.get("row_count", 0),
                    "sql": result.get("sql", ""),
                }
            if (fname in ("query_data", "free_query") and isinstance(result, dict)
                    and result.get("ok") and result.get("row_count", 0) > 1):
                last_query_result.clear()
                last_query_result.update({
                    "columns": result.get("columns", []),
                    "rows": result.get("rows", [])[:100],
                    "row_count": result.get("row_count", 0),
                })
                _log.info("chart: 查询结果槽位已更新 columns=%d rows=%d",
                          len(last_query_result["columns"]), len(last_query_result["rows"]))
            if fname == "publish_report" and isinstance(result, dict) and result.get("ok") and result.get("report"):
                report_holder.clear()
                report_holder.append(result["report"])
                get_stream_writer()(("report", result["report"]))
            if fname == "validate_inject" and isinstance(result, dict) and result.get("ok") and result.get("vega_spec"):
                tref = str(args.get("artifact_ref") or "").strip()
                tidx = next((i for i, c in enumerate(chart_candidate) if tref and c.get("artifact_ref") == tref), -1)
                if tidx >= 0:
                    chart_candidate[tidx].update({"kind": "vega", "vega_spec": result["vega_spec"]})
                elif chart_candidate:
                    chart_candidate[-1].update({"kind": "vega", "vega_spec": result["vega_spec"]})
                else:
                    chart_candidate.append({
                        "artifact_ref": tref or f"vega_{step}",
                        "kind": "vega",
                        "vega_spec": result["vega_spec"],
                        "columns": result.get("columns", []),
                    })
                _log.info("chart: validate_inject 成功，vega_spec 已合并进图表候选")
            if fname == "query_data" and isinstance(result, dict) and result.get("ok") and not _good_plan:
                _good_plan.append(str(args.get("plan_json") or ""))
            _collect_evidence(fname, args, result, evidences)
            ok = not (isinstance(result, dict) and result.get("ok") is False)
            if fname != "load_skill":
                sr.remember_skill(skill_of.get(fname, fname), fname, sid, ok, preview[:120])
            trace.append({"round": step, "tool": fname, "query": str(args)[:120], "urls": []})
            if fname == "load_skill" and isinstance(result, dict) and result.get("ok"):
                content = ("（技能 " + str(result.get("skill")) + " 的 SKILL.md 已加载。请按以下用法调用该技能的底层工具：）" + chr(10) + chr(10) + str(result.get("body")))
            else:
                content = _compress_tool_result(fname, result)
            msgs.append(ToolMessage(content=content,
                                    tool_call_id=str(tc.get("id") or f"call_{step}")))
        return {"messages": msgs, "trace": trace, "evidences": evidences, "pending_calls": []}

    async def verify_node(state: AgentState) -> dict:
        """verify 节点：数据充分性检查（PASS/补充/REPLAN）。"""
        msgs = list(state["messages"])
        trace = list(state["trace"])
        try:
            window = _build_verify_window(msgs, tail_n=12)
            resp = await verify_llm.ainvoke([SystemMessage(content=_VERIFY_SYSTEM)] + window)
            text = (resp.content or "").strip()
        except Exception:  # noqa: BLE001
            text = ""
        if not text or text.upper().startswith("PASS"):
            return {"verify_rounds": state["verify_rounds"] + 1}
        step = state["steps"]
        if text.startswith("REPLAN:"):
            adjust = text[len("REPLAN:"):].strip()
            trace.append({"round": step, "tool": "replan", "query": "计划调整：" + adjust[:120], "urls": []})
            get_stream_writer()(("replan", {"reason": adjust[:200]}))
            msgs.append(HumanMessage(content=f"（计划调整：原计划部分步骤不可行，{adjust}。请按调整后的做法继续执行，完成剩余步骤后给出最终回复。）"))
        else:
            trace.append({"round": step, "tool": "verify", "query": "数据不足：" + text[:120], "urls": []})
            msgs.append(HumanMessage(content=f"（验证环节：已有数据不足以完整回答，原因：{text}。请继续调用工具补充查询，然后给出最终回复。）"))
        return {"messages": msgs, "trace": trace, "verify_rounds": state["verify_rounds"] + 1}

    def route_after_agent(state: AgentState) -> str:
        if state["pending_calls"]:
            return "skill_exec"
        if (mode != "off" and state["verify_rounds"] < VERIFY_MAX_ROUNDS
                and any(t.get("tool") in ("query_data", "free_query") for t in state["trace"])):
            return "verify"
        return END

    def route_after_verify(state: AgentState) -> str:
        last = state["messages"][-1] if state["messages"] else None
        if isinstance(last, HumanMessage) and last.content.startswith("（"):
            return "agent"  # 验证不通过，注入了补充指令
        return END

    # ---------------- 构图 ----------------
    g = StateGraph(AgentState)
    g.add_node("agent", agent_node)
    g.add_node("skill_exec", skill_node)
    g.add_node("verify", verify_node)
    g.add_edge(START, "agent")
    g.add_conditional_edges("agent", route_after_agent, {"skill_exec": "skill_exec", "verify": "verify", END: END})
    g.add_edge("skill_exec", "agent")
    g.add_conditional_edges("verify", route_after_verify, {"agent": "agent", END: END})
    graph = g.compile(checkpointer=await _get_checkpointer())
    # 线程绑定（阶段③）：thread_id 绑会话，检查点跨调用持久化，支持状态回放
    cfg = {"configurable": {"thread_id": thread_id or sid or "default"},
           "recursion_limit": 4 * MAX_STEPS}

    init: AgentState = {"messages": hist, "trace": [], "evidences": [],
                        "verify_rounds": 0, "steps": 0, "pending_calls": [], "final_reply": ""}
    # 原生流式主循环：一次 graph.astream 跑完整张图（recursion_limit 兜底步数上限），
    # messages 模式路由 LLM 逐 token 流，custom 模式透传节点内 get_stream_writer 业务事件。
    final_state = init
    async for mode_, chunk in graph.astream(init, config=cfg, stream_mode=["messages", "custom"]):
        if mode_ == "messages":
            msg, meta = chunk
            if not isinstance(meta, dict) or meta.get("langgraph_node") != "agent":
                continue
            if getattr(msg, "type", "") != "ai":  # 只转发 AI 生成 token，跳过 System/Human 输入回放
                continue
            rc = getattr(msg, "additional_kwargs", {}).get("reasoning_content")
            if rc:
                yield ("thinking", {"text": rc})
            # reply 不经 messages 通道转发：该通道回放节点完成后的整条消息，
            # 逐 token 流式已由 agent_node 内 get_stream_writer 推送，此处转发会重复
        else:  # custom：业务事件透传
            if isinstance(chunk, (tuple, list)) and len(chunk) == 2:
                yield (chunk[0], chunk[1])
            else:
                yield ("status", {"text": str(chunk)})
    # 图执行完成后从检查点取最终状态（checkpointer 保留，供 /api/history 状态回放）
    snap = await graph.aget_state(cfg)
    if snap is not None and getattr(snap, "values", None):
        final_state = snap.values

    # 统一出图：按 artifact_ref 去重后输出本轮全部图表（上限 4 张；单查询仍恰好 1 张）
    for cp in chart_candidate[-4:]:
        yield ("chart", cp)
    # plan 缓存写入（阶段B）：本轮有成功计划且最终回复非空时缓存
    if _good_plan and final_state.get("final_reply"):
        _plan_cache_store(_last_question, _good_plan[0], user_regions)
    yield ("final", {"reply": final_state.get("final_reply", ""),
                     "steps": final_state.get("steps", 0),
                     "evidences": final_state.get("evidences", []),
                     "trace": final_state.get("trace", []), "report": report_holder[-1] if report_holder else None})


def _build_verify_window(msgs: list, tail_n: int = 12) -> list:
    """构造验证窗口：确保原始用户问题不因长对话或 SKILL.md 截断而丢失。"""
    tail = msgs[-tail_n:]
    anchor = None
    for m in reversed(msgs):
        if isinstance(m, HumanMessage):
            c = str(getattr(m, "content", "") or "")
            if not c.startswith("（验证环节：") and not c.startswith("（计划调整："):
                anchor = m
                break
    if anchor is not None and anchor not in tail:
        return [anchor] + tail
    return tail


def _verify_passed(state: AgentState) -> bool:
    return state["verify_rounds"] >= VERIFY_MAX_ROUNDS or not any(
        t.get("tool") in ("query_data", "free_query") for t in state["trace"])


def _client():
    """兼容层：返回同步 OpenAI 客户端（历史压缩等同步路径用）。"""
    from openai import OpenAI
    return OpenAI(api_key=os.environ["DEEPSEEK_API_KEY"],
                  base_url=os.environ["DEEPSEEK_BASE_URL"])


def _async_client():
    """异步 OpenAI 客户端（供 FastAPI 异步路由非阻塞调用）。"""
    from openai import AsyncOpenAI
    return AsyncOpenAI(api_key=os.environ["DEEPSEEK_API_KEY"],
                       base_url=os.environ["DEEPSEEK_BASE_URL"])


_PLAN_SYSTEM = "你是任务规划师。判断任务复杂度：简单问题（单次查询/单次搜索/查天气/闲聊/翻译/单条数据统计）只回复 {\"complex\": false}；复杂任务（多工具组合/多阶段分析/跨库对比/导出报告）回复 {\"complex\": true, \"steps\": [\"步骤1\", \"步骤2\", ...]}，步骤 2-6 个，每步一句话，必须具体到要调用的工具和要处理的数据对象（如『查询 sap_sales_orders 各区域销售额』），禁止『明确需求』『整理结果』『汇总反馈』这类无信息量的模板步骤。只输出 JSON，不要其他内容。输出格式必须是 {\"complex\": false} 或 {\"complex\": true, \"steps\": [\"...\", ...]}，顶层只允许 complex 和 steps 两个键，禁止 task/analysis/plan 等其他结构。"


def _parse_plan_text(text: str) -> dict | None:
    text = (text or "").strip()
    if text.startswith("```"):
        text = text.strip("`\n")
        if text.startswith("json"):
            text = text[4:]
    plan = json.loads(text)
    if not isinstance(plan, dict):
        return None
    steps = plan.get("steps")
    if not steps and isinstance(plan.get("plan"), list):
        steps = []
        for s in plan["plan"]:
            if isinstance(s, str):
                steps.append(s)
            elif isinstance(s, dict):
                steps.append(str(s.get("step") or s.get("description") or s.get("action") or "").strip())
        steps = [s for s in steps if s]
    complex_flag = plan.get("complex")
    if complex_flag is None:
        complex_flag = bool(steps)
    if complex_flag and steps:
        return {"complex": True, "steps": steps}
    return None


def generate_plan(task: str) -> dict | None:
    """同步任务规划（兼容 CLI/脚本调用）。"""
    try:
        client = _client()
        resp = client.chat.completions.create(
            model="deepseek-chat",
            messages=[{"role": "system", "content": _PLAN_SYSTEM},
                      {"role": "user", "content": task}],
            temperature=0.1,
            max_tokens=600,
        )
        return _parse_plan_text(resp.choices[0].message.content or "")
    except Exception:  # noqa: BLE001
        return None


async def generate_plan_async(task: str) -> dict | None:
    """异步任务规划（供 FastAPI 异步路由调用，不阻塞事件循环）。"""
    try:
        client = _async_client()
        resp = await client.chat.completions.create(
            model="deepseek-chat",
            messages=[{"role": "system", "content": _PLAN_SYSTEM},
                      {"role": "user", "content": task}],
            temperature=0.1,
            max_tokens=600,
        )
        return _parse_plan_text(resp.choices[0].message.content or "")
    except Exception:  # noqa: BLE001
        return None


if __name__ == "__main__":
    import sys
    import asyncio
    m = sys.argv[1] if len(sys.argv) > 1 else "standard"
    q = " ".join(sys.argv[2:]) or "各区域销售额对比"

    async def _demo():
        async for ev, data in run_agent_stream([{"role": "user", "content": q}], m):
            if ev == "reply":
                print(data.get("text", ""), end="", flush=True)
            elif ev == "tool_start":
                print(f"\n[tool] {data.get('tool')} {data.get('args')}")
            elif ev == "final":
                print(f"\n--- steps={data['steps']} trace={len(data['trace'])}")

    asyncio.run(_demo())
