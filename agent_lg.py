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

import asyncio
import json
import os
import re
import time
from typing import Any, Callable, TypedDict

from dotenv import load_dotenv
from langchain_core.messages import AIMessage, HumanMessage, SystemMessage, ToolMessage
from langchain_openai import ChatOpenAI
from langgraph.graph import END, START, StateGraph
from langgraph.config import get_stream_writer
from langgraph.checkpoint.memory import InMemorySaver

import skill_runtime as sr
from harness import HarnessContext
import logging as _logging

_log = _logging.getLogger("agent_lg")

load_dotenv()
# ---------------- LangGraph 状态能力（阶段③） ----------------
# Checkpointer：默认内存版；设 LG_CHECKPOINT_DB=路径 时用 SQLite 持久化（重启不丢状态）。
# AsyncSqliteSaver 需要 running event loop，延迟到首次 async 调用时创建。
_CHECKPOINT_DB = os.environ.get("LG_CHECKPOINT_DB", "")
_CHECKPOINT_MODE = os.environ.get("CHECKPOINT_MODE", "sqlite").strip().lower()
_CHECKPOINT_MAX_THREADS = max(50, int(os.environ.get("CHECKPOINT_MAX_THREADS", "500") or "500"))
_CHECKPOINTER: Any = None
_CHECKPOINT_CONN: Any = None
_LAST_CP_PRUNE_TS: float = 0.0
_CP_PRUNE_INTERVAL_S = 6 * 3600


async def _get_checkpointer() -> Any:
    global _CHECKPOINTER, _CHECKPOINT_CONN
    if _CHECKPOINTER is None:
        if _CHECKPOINT_DB and _CHECKPOINT_MODE != "memory":
            import aiosqlite
            from langgraph.checkpoint.sqlite.aio import AsyncSqliteSaver
            db_dir = os.path.dirname(os.path.abspath(_CHECKPOINT_DB))
            if db_dir:
                os.makedirs(db_dir, exist_ok=True)
            conn = await aiosqlite.connect(_CHECKPOINT_DB)
            # WAL + busy_timeout 防 10 人并发写锁冲突，synchronous=NORMAL 兼顾性能与安全
            await conn.execute("PRAGMA journal_mode=WAL")
            await conn.execute("PRAGMA synchronous=NORMAL")
            await conn.execute("PRAGMA busy_timeout=5000")
            await conn.execute("PRAGMA temp_store=MEMORY")
            await conn.commit()
            _CHECKPOINT_CONN = conn
            _CHECKPOINTER = AsyncSqliteSaver(conn)
        else:
            _CHECKPOINTER = InMemorySaver()
    return _CHECKPOINTER


async def prune_old_checkpoints(max_threads: int | None = None, force: bool = False) -> int:
    """定期清理过期的 SQLite checkpoint 线程，防 4C4G 磁盘与内存无限膨胀。"""
    global _LAST_CP_PRUNE_TS
    if _CHECKPOINT_CONN is None:
        return 0
    now = time.time()
    if not force and (now - _LAST_CP_PRUNE_TS) < _CP_PRUNE_INTERVAL_S:
        return 0
    _LAST_CP_PRUNE_TS = now
    keep = max(10, int(max_threads if max_threads is not None else _CHECKPOINT_MAX_THREADS))
    removed = 0
    try:
        cur = await _CHECKPOINT_CONN.execute(
            "SELECT thread_id FROM checkpoints GROUP BY thread_id "
            "ORDER BY MAX(checkpoint_id) DESC LIMIT -1 OFFSET ?",
            (keep,),
        )
        stale = [r[0] for r in await cur.fetchall()]
        await cur.close()
        if stale:
            placeholders = ",".join(["?"] * len(stale))
            await _CHECKPOINT_CONN.execute(f"DELETE FROM checkpoints WHERE thread_id IN ({placeholders})", stale)
            try:
                await _CHECKPOINT_CONN.execute(f"DELETE FROM writes WHERE thread_id IN ({placeholders})", stale)
            except Exception:  # noqa: BLE001
                pass
            await _CHECKPOINT_CONN.commit()
            await _CHECKPOINT_CONN.execute("PRAGMA wal_checkpoint(TRUNCATE)")
            removed = len(stale)
    except Exception as e:  # noqa: BLE001
        _log.debug("checkpoint prune skipped: %s", e)
    return removed


async def close_checkpointer() -> None:
    """优雅关闭 SQLite Checkpointer 连接。"""
    global _CHECKPOINTER, _CHECKPOINT_CONN
    if _CHECKPOINT_CONN is not None:
        try:
            await _CHECKPOINT_CONN.close()
        except Exception:  # noqa: BLE001
            pass
        _CHECKPOINT_CONN = None
        _CHECKPOINTER = None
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


_SEM_VER_CACHE = {"ver": "1.0.0", "ts": 0.0}


def _semantic_version() -> str:
    """通过 datasvc HTTP API 获取语义层版本号（30s 本地缓存），Agent 进程绝不直接 import nlsql 或读取业务库配置。"""
    now = time.time()
    if now - _SEM_VER_CACHE["ts"] < 30.0 and _SEM_VER_CACHE["ts"] > 0:
        return _SEM_VER_CACHE["ver"]
    durl = os.environ.get("DATASVC_URL", "http://127.0.0.1:8005").rstrip("/")
    try:
        import urllib.request
        _req_lbl = urllib.request.Request(f"{durl}/q/semantic/labels", headers={"X-Internal-Token": os.environ.get("INTERNAL_API_TOKEN", "").strip()} if os.environ.get("INTERNAL_API_TOKEN", "").strip() else {})
        with urllib.request.urlopen(_req_lbl, timeout=2.0) as resp:
            data = json.loads(resp.read().decode("utf-8")) or {}
            ver = str(data.get("version") or _SEM_VER_CACHE["ver"])
            _SEM_VER_CACHE["ver"] = ver
            _SEM_VER_CACHE["ts"] = now
            return ver
    except Exception:  # noqa: BLE001
        _SEM_VER_CACHE["ts"] = now
        return _SEM_VER_CACHE["ver"]


_FOLLOWUP_RE = re.compile(r"^(那|换|改|再|还有|另外|继续|同样|对比|加上|去掉|只看|排除|上个|下个|它|这个|那个)")


def _is_contextual_followup(question: str, history_user_turns: int = 1) -> bool:
    """多轮追问或依赖上下文的短句（如“那华南呢”“换成上个月”）不可命中跨会话计划缓存。"""
    if history_user_turns > 1:
        return True
    q = (question or "").strip()
    if len(q) < 6 or _FOLLOWUP_RE.search(q):
        return True
    return False


def _plan_has_hardcoded_dates(plan_json: str) -> bool:
    """含写死 date_range 或自定义日期区间的计划不缓存，避免跨月复用过期日期。"""
    try:
        obj = json.loads(plan_json) if isinstance(plan_json, str) else plan_json
    except Exception:  # noqa: BLE001
        return True
    if not isinstance(obj, dict):
        return True
    if obj.get("date_range"):
        return True
    cp = obj.get("compare")
    if isinstance(cp, dict):
        if isinstance(cp.get("current"), list) or isinstance(cp.get("previous"), list):
            return True
    return False


_PLAN_SCHEMA_CACHE = {"content": "", "ts": 0.0}


def _fetch_plan_schema() -> str:
    """优先通过 datasvc HTTP API（/q/semantic/plan-schema）拉取最新字段约束手册并缓存 30s，离线时回退本地文件。"""
    now = time.time()
    if now - _PLAN_SCHEMA_CACHE["ts"] < 30.0 and _PLAN_SCHEMA_CACHE["content"]:
        return _PLAN_SCHEMA_CACHE["content"]
    durl = os.environ.get("DATASVC_URL", "http://127.0.0.1:8005").rstrip("/")
    try:
        import urllib.request
        _req_ps = urllib.request.Request(f"{durl}/q/semantic/plan-schema", headers={"X-Internal-Token": os.environ.get("INTERNAL_API_TOKEN", "").strip()} if os.environ.get("INTERNAL_API_TOKEN", "").strip() else {})
        with urllib.request.urlopen(_req_ps, timeout=2.0) as resp:
            data = json.loads(resp.read().decode("utf-8")) or {}
            content = str(data.get("content") or "")
            if content:
                _PLAN_SCHEMA_CACHE["content"] = content
                _PLAN_SCHEMA_CACHE["ts"] = now
                return content
    except Exception:  # noqa: BLE001
        pass
    try:
        return sr.load_skill_resource("data-query", "references/plan_schema.md")
    except Exception:  # noqa: BLE001
        return _PLAN_SCHEMA_CACHE["content"]


def _plan_cache_lookup(question: str, user_regions: list[str] | None = None,
                       history_user_turns: int = 1) -> str | None:
    """命中返回缓存的 plan_json（多轮追问不命中；跨天或语义层版本变更自动失效）。"""
    if _is_contextual_followup(question, history_user_turns):
        return None
    fp = _question_fingerprint(question, user_regions)
    if not fp:
        return None
    entry = _PLAN_CACHE.get(fp)
    if not entry:
        return None
    today_tag = time.strftime("%Y-%m-%d")
    if entry.get("sem_ver") != _semantic_version() or entry.get("day") != today_tag:
        _PLAN_CACHE.pop(fp, None)
        return None
    return entry.get("plan_json")


def _plan_cache_store(question: str, plan_json: str, user_regions: list[str] | None = None,
                      history_user_turns: int = 1) -> None:
    if _is_contextual_followup(question, history_user_turns) or _plan_has_hardcoded_dates(plan_json):
        return
    fp = _question_fingerprint(question, user_regions)
    if not fp or not plan_json:
        return
    if len(_PLAN_CACHE) >= _PLAN_CACHE_MAX:
        oldest = min(_PLAN_CACHE, key=lambda k: _PLAN_CACHE[k].get("ts", 0))
        _PLAN_CACHE.pop(oldest, None)
    _PLAN_CACHE[fp] = {
        "plan_json": plan_json,
        "sem_ver": _semantic_version(),
        "day": time.strftime("%Y-%m-%d"),
        "ts": time.time(),
    }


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


def _runtime_max_steps() -> int:
    try:
        v = int(os.environ.get("MAX_STEPS", str(MAX_STEPS)) or MAX_STEPS)
        return max(3, min(v, 30))
    except ValueError:
        return MAX_STEPS


def _runtime_model(mode: str = "standard") -> str:
    if mode == "deep":
        return os.environ.get("LLM_DEEP_MODEL", "").strip() or "deepseek-reasoner"
    return os.environ.get("LLM_MODEL", "").strip() or "deepseek-chat"


def _runtime_temp() -> float:
    try:
        v = float(os.environ.get("LLM_TEMPERATURE", "0") or "0")
        return max(0.0, min(v, 2.0))
    except ValueError:
        return 0.0


def clear_plan_cache() -> int:
    n = len(_PLAN_CACHE)
    _PLAN_CACHE.clear()
    _SEM_VER_CACHE["ts"] = 0.0
    _PLAN_SCHEMA_CACHE["ts"] = 0.0
    return n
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
5. 失败自愈与反早退铁律：工具返回失败、空结果或仅是部分摘要时，**严禁直接回复“无法联网/无法获取/做不到/不支持”**——必须根据工具恢复提示切换策略重试（换关键词、改用 `fetch_url` 直连权威公开页面、或改用 `LIKE`/`table_stats` 核对口径），至少尝试一种备选路径仍受阻后再如实说明具体障碍；
6. 歧义与未知指标处理：语义层已预设的指标、或用户已说明算法/本会话已确认过口径的指标，直接查询计算，严禁多余反问；仅当用户询问语义层未定义且口径未知的业务指标（如自定毛利率、复购率等）或问法存在真实歧义时，才先反问让用户描述计算公式（回复末尾加【待确认】），收到后立即自动计算并出数；
7. 两套出图机制 + AI 主动图表提示：
   - **按需出图与默认智能组**：出几张图完全由用户需求决定——**用于探索结构、算上期基数、或归因拆解的中间辅助查询一律 `draw=false`**；仅对直接服务于用户最终要看的视角设 `draw=true`（用户问 1 个视角出 1 张，要看多视角才出多张）。多行数据按特征选 `chart_type`（趋势 `line`、正数占比≤8项 `pie`、长名排行 `barh`、对比 `bar`、双指标悬殊 `dual`、二维交叉 `stacked`）；单行自动内嵌 KPI 卡；
   - **用户显式组（用户明确要求某图型）**：严格按用户指定执行，绝不擅自改图型——基础图型（`bar`/`barh`/`line`/`pie`/`dual`/`stacked`/`scatter`）直接传对应 `chart_type`；高级图型（热力图/箱线图/分面/多图层）先 `load_skill("chart")` 编写不含 `data` 的 Vega-Lite spec 并调用 `validate_inject` 校验注入；
   - **AI 主动图表提示**：若用户指定图型与数据硬冲突（如含负数画饼图、单行画趋势图），说明原因并给出最合适替代图；若软不适配（如超过 10 项画饼图），照常出图并主动附一句简短优化建议（如“分类较多饼图偏挤，可在画布右上角一键切为水平条形图”）。
8. 导出门槛：export_csv 仅在用户消息中出现明确导出意图（导出/下载/保存文件/要 CSV/拿明细文件）时才可使用；用户只是想看数据时一律用 data-query 查询展示，禁止擅自导出文件；意图模糊时先反问确认；
9. 结构化回答规范（重要）：
   - 所有数字与 URL 必须严格来自工具返回结果，严禁编造；结果 ≤ 20 行时必须逐项列全，禁止用『第五名』『其余』等模糊指代；
   - **结论先行**：首句加粗直接给出核心结论与关键数值（统一千分位，大额可附万/亿，同环比必须标注两期日期口径与 +/- 涨跌幅）；
   - **层次清晰**：使用简洁的加粗引导要点或紧凑 Markdown 表格呈现核心对比，主动覆盖最高/最低、差距倍数、头部占比或异常波动；图表与完整明细会在右侧画布展示，对话正文保持精炼易扫读；
   - **推荐追问**：每次数据分析回答末尾（非【待确认】反问轮）另起一行输出 2~3 个具体可执行的下一步追问，严格按格式 `【推荐追问】问题1 | 问题2 | 问题3`（前端会自动渲染为可点击按钮）。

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
    loaded_skills: list[str]
    chart_candidates: list[dict]
    last_query_result: dict
    artifact_results: dict[str, dict]
    report: dict | None
    good_plan: str


def _build_skill_tools(skills: dict) -> tuple[list[dict], dict, dict]:
    tools: list[dict] = []
    registry: dict[str, Callable] = {}
    skill_of: dict[str, str] = {}   # 底层工具名 -> 所属技能名（门禁用）
    for sk in skills.values():
        try:
            funcs = sk.load_scripts()
        except Exception:  # noqa: BLE001
            continue
        _INTERNAL_HELPERS = {"validate_inject_detail", "validate_public_url", "process_upload", "load_uploaded_artifact"}
        for fname, fn in funcs.items():
            if fname in registry:
                continue
            registry[fname] = fn
            if fname in _INTERNAL_HELPERS:
                continue
            skill_of[fname] = sk.name
            tools.append(sr.infer_tool_schema(fn, sk.name, sk.description))
    return tools, registry, skill_of


_PARAM_SCHEMAS = {
    "query_data": ({"plan_json": {"type": "string", "description": "Plan JSON 字符串，支持 metric / metrics、custom_metrics([{name,formula}])+datasource(按用户确认后的计算公式执行)、dimensions、filters、time_macro、date_range、order_by、limit、compare"},
                    "draw": {"type": "boolean", "description": "是否生成图表"},
                    "chart_type": {"type": "string", "enum": ["bar", "barh", "pie", "line", "scatter", "dual", "stacked", "auto"]}}, ["plan_json"]),
    "free_query": ({"sql": {"type": "string", "description": "SELECT 语句，表名必须带库名前缀（先用 explore_schema 查看可用库表）"},
                     "params_json": {"type": "string", "description": "参数 JSON 数组"},
                     "draw": {"type": "boolean"},
                     "chart_type": {"type": "string", "enum": ["bar", "barh", "pie", "line", "scatter", "dual", "stacked", "auto"]}}, ["sql"]),
    "explore_schema": ({"database": {"type": "string", "description": "业务库名（留空返回全部白名单库及表清单）"},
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
    "analyze_price_volume": ({"current_amount": {"type": "number", "description": "本期总金额"},
                              "current_qty": {"type": "number", "description": "本期总数量/订单数"},
                              "previous_amount": {"type": "number", "description": "上期总金额"},
                              "previous_qty": {"type": "number", "description": "上期总数量/订单数"}}, ["current_amount", "current_qty", "previous_amount", "previous_qty"]),
    "read_document": ({"file_id": {"type": "string", "description": "已上传文档的 file_id"},
                      "start_chunk": {"type": "integer", "description": "起始段落索引（默认 0）"},
                      "limit": {"type": "integer", "description": "一次读取段数（默认 5，最大 10）"}}, ["file_id"]),
    "search_document": ({"file_id": {"type": "string", "description": "已上传文档的 file_id"},
                        "query": {"type": "string", "description": "检索关键词或问题"},
                        "top_k": {"type": "integer", "description": "返回最相关段数（默认 4）"}}, ["file_id", "query"]),
    "analyze_trend_correlation": ({"artifact_ref": {"type": "string", "description": "已有查询结果 artifact_ref"},
                                    "x_col": {"type": "string", "description": "时间或顺序维度列（可选）"},
                                    "y_col": {"type": "string", "description": "主预测指标列（可选）"},
                                    "y2_col": {"type": "string", "description": "用于算相关性的第二指标列（可选）"},
                                    "forecast_periods": {"type": "integer", "description": "向后预测期数（默认 3）"}}, ["artifact_ref"]),
    "analyze_mix_shift": ({"current_ref": {"type": "string", "description": "本期查询结果 artifact_ref"},
                           "previous_ref": {"type": "string", "description": "对比期查询结果 artifact_ref"},
                           "dim_col": {"type": "string", "description": "结构维度列（可选）"},
                           "value_col": {"type": "string", "description": "数值列（可选）"}}, ["current_ref", "previous_ref"]),
    "join_compare": ({"actual_ref": {"type": "string", "description": "实际数据结果 artifact_ref（通常来自 query_data）"},
                      "target_ref": {"type": "string", "description": "目标/基准表 artifact_ref（如上传 Excel/CSV 或另一份查询结果）"},
                      "join_key": {"type": "string", "description": "关联维度列名（可选，自动识别）"},
                      "actual_col": {"type": "string", "description": "实际数值列名（可选，自动识别）"},
                      "target_col": {"type": "string", "description": "目标数值列名（可选，自动识别）"}}, ["actual_ref", "target_ref"]),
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




def _sanitize_tool_args(fname: str, args: dict) -> dict:
    """发往前端时间线的参数脱敏：不暴露底层物理 SQL 语句。"""
    if not isinstance(args, dict):
        return {}
    out = dict(args)
    if "sql" in out:
        out["sql"] = "（受控只读查询，已隐藏底层语句）"
    return out


def _human_tool_label(fname: str, args: dict) -> str:
    """将底层工具调用转为人类可读的中文步骤标题。"""
    if fname == "load_skill":
        return f"加载技能：{args.get('skill_name', '')}"
    if fname == "load_skill_resource":
        return f"读取技能参考：{args.get('rel_path', '')}"
    if fname == "query_data":
        try:
            pj = json.loads(args.get("plan_json") or "{}") if isinstance(args.get("plan_json"), str) else (args.get("plan_json") or {})
        except Exception:  # noqa: BLE001
            pj = {}
        ms = pj.get("metrics") or ([pj.get("metric")] if pj.get("metric") else [c.get("name") for c in (pj.get("custom_metrics") or [])])
        dims = pj.get("dimensions") or []
        m_txt = "、".join(str(x) for x in ms if x) or "业务指标"
        d_txt = f"（按{'/'.join(str(d) for d in dims)}）" if dims else ""
        return f"查询语义数据：{m_txt}{d_txt}"
    if fname == "free_query":
        return "执行受控 SQL 查询"
    if fname == "explore_schema":
        db = args.get("database") or "全部业务库"
        tbl = f".{args['table']}" if args.get("table") else ""
        return f"探索数据结构：{db}{tbl}"
    if fname == "table_stats":
        return f"统计表概况：{args.get('database', '')}.{args.get('table', '')}"
    if fname == "inspect_result":
        return f"复用已有结果：{args.get('artifact_ref', '')[:16]}"
    if fname == "validate_inject":
        return "校验并生成定制图表（Vega-Lite）"
    if fname == "analyze_distribution":
        return "执行分布集中度与异常值诊断"
    if fname == "analyze_variance":
        return "执行双期涨跌归因拆解"
    if fname == "analyze_price_volume":
        return "执行量价双因素拆分（销量 vs 均价）"
    if fname == "analyze_trend_correlation":
        return "执行趋势外推预测与相关性计算"
    if fname == "analyze_mix_shift":
        return "执行两期结构占比变化分析"
    if fname == "join_compare":
        return "执行跨源目标达成对比分析"
    if fname == "publish_report":
        return "生成结构化分析报告卡片"
    if fname == "export_csv":
        return f"导出 CSV 文件：{args.get('filename') or '自动命名'}"
    if fname == "export_excel":
        return f"导出多 Sheet Excel：{args.get('filename') or '自动命名'}"
    if fname == "explode_bom":
        return f"展开 BOM 清单：{args.get('product_or_bom', '')}（×{args.get('build_qty', 1)}）"
    if fname == "where_used":
        return f"反查物料引用（Where-Used）：{args.get('material_code', '')}"
    if fname == "check_bom_shortage":
        return f"核算 BOM 齐套与缺料：{args.get('product_or_bom', '')}（×{args.get('build_qty', 100)}）"
    if fname == "audit_data_quality":
        return f"执行数据质量体检：{str(args.get('artifact_ref', ''))[:16]}"
    if fname == "web_search":
        return f"检索公网信息：{str(args.get('query', ''))[:30]}"
    if fname == "fetch_url":
        return f"抓取网页正文：{str(args.get('url', ''))[:40]}"
    if fname == "read_document":
        return f"阅读上传文档：{args.get('file_id', '')}（第 {args.get('start_chunk', 0)} 段起）"
    if fname == "search_document":
        return f"检索文档关键段落：{str(args.get('query', ''))[:30]}"
    return f"执行工具：{fname}"


def _human_tool_summary(fname: str, result) -> tuple[bool, str]:
    """提炼工具执行结果的单行中文摘要与成功状态。"""
    if isinstance(result, dict):
        ok = result.get("ok") is not False
        if not ok:
            return False, str(result.get("error") or "执行失败")[:120]
        if fname in ("query_data", "free_query"):
            rc = result.get("row_count", len(result.get("rows") or []))
            extra = " · 含同环比" if result.get("compare") else ""
            return True, f"成功返回 {rc} 行数据{extra}"
        if fname == "load_skill":
            return True, f"已加载 {result.get('skill')} (v{result.get('version', '1.0')})"
        if fname == "validate_inject":
            return True, "图表规范校验通过并已注入数据"
        if fname == "analyze_distribution":
            return True, f"总量 {result.get('total')}，检出 {len(result.get('anomalies') or [])} 个异常点"
        if fname == "analyze_variance":
            return True, f"总变化 {result.get('total_delta')}（{result.get('total_growth_pct')}%）"
        if fname == "analyze_price_volume":
            return True, f"{result.get('driver', '')}（量变 {result.get('volume_effect')} / 价变 {result.get('price_effect')}）"
        if fname == "analyze_trend_correlation":
            tr = result.get("trend") or {}
            return True, f"{tr.get('direction', '')}（R²={tr.get('r_squared')}）"
        if fname == "analyze_mix_shift":
            tg = (result.get("top_gainers") or [{}])[0]
            return True, f"最大份额扩张：{tg.get('label', '—')} (+{tg.get('share_diff_pp', 0)}pp)"
        if fname == "join_compare":
            pct = result.get("overall_achievement_pct")
            return True, f"总体达成率 {pct}%（达标 {result.get('achieved_count', 0)} / 落后 {result.get('laggard_count', 0)}）"
        if fname == "publish_report":
            return True, "结构化分析报告已推送到右侧画布"
        if fname == "export_csv":
            return True, f"已导出 {result.get('row_count', 0)} 行至 {result.get('download_url') or result.get('file', '')}"
        if fname == "export_excel":
            return True, f"已导出 {result.get('sheet_count', 0)} 个工作表（{result.get('total_rows', 0)} 行）至 {result.get('download_url') or result.get('file', '')}"
        if fname == "explode_bom":
            return True, f"BOM {result.get('bom_code', '')} 展开完成，共 {result.get('distinct_materials', 0)} 种物料"
        if fname == "where_used":
            return True, f"关联 {result.get('affected_count', 0)} 条 BOM 引用，涉及 {len(result.get('affected_products') or [])} 个成品"
        if fname == "check_bom_shortage":
            return True, f"最大可齐套生产 {result.get('max_buildable_qty', 0)} 套（缺料 {result.get('shortage_material_count', 0)} 种）"
        if fname == "audit_data_quality":
            return True, f"数据质量评分 {result.get('quality_score', 0)}（{result.get('grade', '')} 级），检出 {result.get('issue_count', 0)} 项问题"
        if fname == "inspect_result":
            return True, f"命中 {result.get('matched_count', 0)} 行（当前展示 {result.get('row_count', 0)} 行）"
        if fname == "read_document":
            return True, f"已读取《{result.get('filename', '')}》{len(result.get('chunks') or [])}/{result.get('total_chunks', 0)} 段"
        if fname == "search_document":
            return True, f"在《{result.get('filename', '')}》匹配到 {len(result.get('matches') or [])} 个相关段落"
        return True, "执行完成"
    if isinstance(result, list):
        return True, f"返回 {len(result)} 条结果"
    s = str(result or "")
    if s.startswith("抓取拦截") or s.startswith("抓取失败"):
        return False, s[:120]
    return True, s[:100] or "执行完成"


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
        if row_count == 0:
            chart_note = "注意：查询返回 0 行。【恢复提示】请核对过滤条件（可用 LIKE 模糊匹配）或调用 table_stats 检查数据时间边界，确认非条件写错后再作答。"
        elif single:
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
            tot_txt = (
                f"不适用（{stats.get('total_omitted_reason')}）"
                if stats.get("total") is None and stats.get("total_omitted_reason")
                else str(stats.get("total"))
            )
            stats_line = (f"\n统计摘要（代码计算，可信）: 指标列={stats.get('metric_col')}，"
                          f"最高={mx.get('value')}（行={mx.get('row')}），"
                          f"最低={mn.get('value')}（行={mn.get('row')}），"
                          f"总量={tot_txt}，行数={stats.get('row_count')}，"
                          f"{'结果已截断（LIMIT），分析仅基于已返回行' if stats.get('truncated') else '未截断'}")
        warn_list = result.get("warnings") or []
        warn_line = ("\n【重要提示（须向用户说明）】" + "；".join(str(w) for w in warn_list)) if warn_list else ""
        cmp_line = ""
        cmp_obj = result.get("compare")
        if isinstance(cmp_obj, dict):
            if cmp_obj.get("error"):
                cmp_line = f"\n同环比对比失败: {cmp_obj.get('error')}"
            else:
                ccols = cmp_obj.get("columns") or []
                crows = cmp_obj.get("rows") or []
                c_preview = "\n".join(" | ".join(f"{c}={v}" for c, v in zip(ccols, r)) for r in crows[:20])
                if len(crows) > 20:
                    c_preview += f"\n…（共 {len(crows)} 行对比结果，仅展示前 20 行）"
                c_refs = []
                if cmp_obj.get("artifact_ref"):
                    c_refs.append(f"对比表 ref={cmp_obj['artifact_ref']}")
                if cmp_obj.get("previous_artifact_ref"):
                    c_refs.append(f"上期 ref={cmp_obj['previous_artifact_ref']}")
                c_ref_txt = ("（" + "，".join(c_refs) + "，可直接用于 export_csv / analyze_variance）") if c_refs else ""
                cmp_line = (f"\n同环比对比结果（{cmp_obj.get('note', '')}）{c_ref_txt}:\n"
                            f"列: {ccols}\n{c_preview}")
        ref = result.get("artifact_ref") or ""
        ref_line = f"\n完整结果已存 artifact（ref={ref}），追问细节时引用此 ref，不要重查库" if ref else ""
        return (f"查询成功，共 {row_count} 行\n"
                f"列: {cols}\n数据:\n{preview}\n覆盖声明: {cover}\nSQL: {result.get('sql', '')}\n{chart_note}"
                f"{stats_line}{warn_line}{cmp_line}{ref_line}\n注意：分析结论中的数字必须使用统计摘要与已展示行中的真实数字，严禁编造或外推未返回的行。")
    if tool in ("query_data", "free_query") and isinstance(result, dict) and not result.get("ok"):
        return f"查询失败: {result.get('error', '未知错误')}\n【恢复提示】请根据报错修正指标/维度/过滤操作符或日期范围后重试；若不确定表结构或时间边界，先调用 explore_schema / table_stats。"
    if tool == "web_search":
        if isinstance(result, list) and result:
            lines = []
            for r in result[:6]:
                lines.append(f"- {str(r.get('title', ''))[:60]}\n  {str(r.get('snippet', ''))[:160]}\n  来源: {r.get('url', '')}")
            return "\n".join(lines) + "\n（若摘要信息不足，请挑选最相关的来源 URL 调用 fetch_url 读取正文）"
        err_msg = result.get("error", "无搜索结果") if isinstance(result, dict) else "无搜索结果"
        return f"搜索未返回结果: {err_msg}\n【恢复提示】你具备完整的公网 HTTP 访问能力（fetch_url）。请：①精简或更换关键词重搜；或 ②直接用 fetch_url 访问权威公开网站获取实时内容，禁止向用户说“无法联网/无法获取”。"
    if tool == "fetch_url":
        text = str(result or "")
        if text.startswith("抓取拦截") or text.startswith("抓取失败") or text.startswith("抓取受阻"):
            return f"{text}\n【恢复提示】当前页面受反爬或校验限制无法读取正文。若已尝试 2~3 个来源仍受阻，请停止继续抓取，直接基于搜索摘要汇总已知事实并说明需前往官网/App 实时核对。"
        return text[:3000] + ("\n…（内容过长已截断）" if len(text) > 3000 else "")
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
                           confirm_handler: Callable[[dict], Any] | None = None,
                           initial_artifacts: dict[str, dict] | None = None):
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
    # 运行时状态全部收口至 AgentState（可被 LangGraph Checkpointer 完整快照与回放）

    skill_list = "\n".join(f"- {sk.name}: {sk.description}" for sk in skills.values())
    system_text = SYSTEM_PROMPT.replace("{skill_list}", skill_list).replace("{skill_memory}", sr.memory_context())

    model = _runtime_model(mode)
    raw_llm = _get_cached_llm(
        model=model,
        streaming=True,
        temperature=None if mode == "deep" else _runtime_temp(),
    )
    dynamic_binding = os.environ.get("DYNAMIC_SKILL_BINDING", "1").strip() != "0"
    core_tools = [t for t in tools if t["function"]["name"] in ("load_skill", "load_skill_resource")]
    tools_by_skill: dict[str, list[dict]] = {}
    for t in tools:
        sname = skill_of.get(t["function"]["name"])
        if sname:
            tools_by_skill.setdefault(sname, []).append(t)
    bound_llm_cache: dict[frozenset[str], Any] = {}

    def _get_bound_llm(loaded_skills_list: list[str]):
        if not dynamic_binding:
            key = frozenset(["__ALL__"])
            if key not in bound_llm_cache:
                bound_llm_cache[key] = raw_llm.bind_tools(tools)
            return bound_llm_cache[key]
        key = frozenset(loaded_skills_list or [])
        if key not in bound_llm_cache:
            active_tools = list(core_tools)
            for s in sorted(key):
                active_tools.extend(tools_by_skill.get(s, []))
            bound_llm_cache[key] = raw_llm.bind_tools(active_tools)
        return bound_llm_cache[key]

    llm = _get_bound_llm([])
    hc = HarnessContext.from_env()
    verify_llm = _get_cached_llm(
        model=_runtime_model("standard"),
        streaming=False,
        temperature=0.1,
    )

    hist: list = [SystemMessage(content=system_text)]
    for m in messages:
        content = (m.get("content") or "").split("<!--THINK:")[0].split("<!--CHART:")[0].split("<!--KPI:")[0].split("<!--REPORT:")[0].rstrip()
        if not content:
            continue
        hist.append(HumanMessage(content=content) if m.get("role") == "user" else AIMessage(content=content))

    # plan 缓存命中（阶段B）：注入已确认计划，跳过重新规划
    _user_turns = sum(1 for m in messages if m.get("role") == "user" and (m.get("content") or "").strip())
    _last_question = next((m.get("content") or "" for m in reversed(messages)
                          if m.get("role") == "user"), "")
    _cached_plan = _plan_cache_lookup(_last_question, user_regions, history_user_turns=_user_turns)
    if _cached_plan:
        hist[0] = SystemMessage(content=hist[0].content +
            "\n【计划缓存】该问题此前已执行过查询计划且成功，直接复用（不要重新规划）：\n"
            + _cached_plan +
            "\n先 load_skill 加载 data-query 技能，然后按上述计划原样调用 query_data（参数不变），拿到结果后直接作答。")
        yield ("status", {"text": "（命中计划缓存，复用已确认查询计划）"})
    # ---------------- 图节点 ----------------

    async def agent_node(state: AgentState) -> dict:
        """agent 节点：LLM 流式决策（修复 DeepSeek reasoning_content 流式透传与保留 + 防闪烁预缓冲）。"""
        tc_acc: dict[int, dict] = {}
        buffer = ""
        reasoning_buf = ""
        pre_buf = ""
        flushed_reply = False
        has_tc = False
        _PRE_BUF_LIMIT = 48
        writer = get_stream_writer()

        # 预算收口保护：最后一步强制切换无工具 raw_llm 并注入收尾指令，保证必定输出最终回答（绝不空手结束）
        in_msgs = _trim_agent_messages(state["messages"])
        active_llm = _get_bound_llm(state.get("loaded_skills") or [])
        over_budget, budget_msg = hc.token_tracker.budget_exceeded()
        if state["steps"] >= _runtime_max_steps() - 1 or over_budget:
            active_llm = raw_llm
            wrap_hint = budget_msg if over_budget else "（系统提示：已达本轮最大执行步数，请立即停止调用工具，直接基于目前已获取的信息给出清晰、诚实的最终答复；未获取到的数据如实说明原因与替代查询渠道。）"
            in_msgs = list(in_msgs) + [HumanMessage(content=wrap_hint)]
        turn_pt = turn_ct = turn_tt = 0
        async for chunk in active_llm.astream(in_msgs):
            c_pt, c_ct, c_tt = hc.token_tracker.extract_usage(chunk)
            if c_tt > turn_tt or (c_pt + c_ct) > (turn_pt + turn_ct):
                turn_pt, turn_ct, turn_tt = c_pt, c_ct, c_tt
            # 1. 捕获深度思考 reasoning_content（实时推送给前端思考时间线，并保留以兼容 DeepSeek 多轮工具调用）
            ak = getattr(chunk, "additional_kwargs", None) or {}
            rc = ak.get("reasoning_content")
            if rc:
                reasoning_buf += rc
                writer(("thinking", {"text": rc}))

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
        hc.token_tracker.add(turn_pt, turn_ct, turn_tt)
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
        if norm and buffer:
            writer(("status", {"text": buffer}))
        ai_kwargs = {"reasoning_content": reasoning_buf} if reasoning_buf else {}
        ai = AIMessage(content=buffer if buffer else "（正在调用工具）", additional_kwargs=ai_kwargs)
        if norm:
            ai.tool_calls = norm
        return {"messages": state["messages"] + [ai], "pending_calls": norm,
                "final_reply": buffer, "steps": state["steps"] + 1}

    async def skill_node(state: AgentState) -> dict:
        """skill_exec 节点：状态全部读写自 AgentState；无依赖工具通过 asyncio.gather 并行执行。"""
        msgs = list(state["messages"])
        trace = list(state["trace"])
        evidences = list(state["evidences"])
        loaded_skills = list(state.get("loaded_skills") or [])
        loaded_set = set(loaded_skills)
        chart_candidates = [dict(c) for c in (state.get("chart_candidates") or [])]
        last_query_result = dict(state.get("last_query_result") or {})
        artifact_results = dict(state.get("artifact_results") or {})
        report_val = state.get("report")
        good_plan = str(state.get("good_plan") or "")
        step = state["steps"]
        writer = get_stream_writer()

        # 预处理参数
        parsed_calls: list[tuple[int, dict, str, dict]] = []
        for idx, tc in enumerate(state["pending_calls"]):
            fname = tc["name"]
            args = tc.get("args") or {}
            if isinstance(args, str):
                try:
                    args = json.loads(args)
                except json.JSONDecodeError:
                    args = {}
            parsed_calls.append((idx, tc, fname, args))

        # 阶段 1：先顺序处理 load_skill（确保同轮后续工具通过技能门禁）
        results_by_idx: dict[int, tuple[dict | str | list, float, bool]] = {}
        remaining: list[tuple[int, dict, str, dict]] = []
        for item in parsed_calls:
            idx, tc, fname, args = item
            if fname == "load_skill":
                t0 = time.time()
                writer(("tool_start", {"tool": fname, "label": _human_tool_label(fname, args), "args": _sanitize_tool_args(fname, args)}))
                sname = str(args.get("skill_name", "")).strip()
                try:
                    body = sr.load_skill_body(sname)
                    sk = skills.get(sname)
                    ver = sk.version if sk else "unknown"
                    res_list = sr.list_skill_resources(sname)
                    if sname == "data-query":
                        ps_txt = _fetch_plan_schema()
                        if ps_txt:
                            body = body + "\n\n---\n" + ps_txt
                    elif res_list:
                        body = body + "\n\n可用参考资源（可用 load_skill_resource 按需读取）: " + ", ".join(res_list)
                    if sname not in loaded_set:
                        loaded_set.add(sname)
                        loaded_skills.append(sname)
                    res = {"ok": True, "skill": sname, "version": ver, "body": body}
                    writer(("skill_loaded", {"skill": sname, "version": ver,
                                             "body_path": f"skills/{sname}/SKILL.md",
                                             "resources": [f"skills/{sname}/SKILL.md"] + [f"skills/{sname}/{r}" for r in res_list]}))
                except Exception as e:  # noqa: BLE001
                    res = {"ok": False, "error": f"技能加载失败: {e}"}
                results_by_idx[idx] = (res, t0, False)
            else:
                remaining.append(item)

        # 阶段 2：将需确认门或依赖当前轮查询结果的工具（validate_inject/publish_report）与可并行工具分组
        parallel_batch: list[tuple[int, dict, str, dict]] = []
        serial_batch: list[tuple[int, dict, str, dict]] = []
        for item in remaining:
            _, _, fname, args = item
            if _gate_reason(fname, args) or fname in ("validate_inject", "publish_report"):
                serial_batch.append(item)
            else:
                parallel_batch.append(item)

        async def _exec_one(item: tuple[int, dict, str, dict], cur_artifacts: dict, cur_last: dict) -> tuple[int, dict | str | list, float, bool]:
            idx, tc, fname, args = item
            t0 = time.time()
            writer(("tool_start", {"tool": fname, "label": _human_tool_label(fname, args), "args": _sanitize_tool_args(fname, args)}))
            if fname == "load_skill_resource":
                sname = str(args.get("skill_name", "")).strip()
                rpath = str(args.get("rel_path", "")).strip()
                try:
                    if sname == "data-query" and rpath == "references/plan_schema.md":
                        r_content = _fetch_plan_schema()
                    else:
                        r_content = sr.load_skill_resource(sname, rpath)
                    return idx, {"ok": True, "skill": sname, "rel_path": rpath, "content": r_content}, t0, False
                except Exception as e:  # noqa: BLE001
                    return idx, {"ok": False, "error": f"资源读取失败: {e}"}, t0, False
            if skill_of.get(fname) and skill_of[fname] not in loaded_set:
                owner = skill_of[fname]
                return idx, {"ok": False, "error": f"技能 {owner} 未加载：请先调用 load_skill（skill_name 为 {owner}）加载其 SKILL.md，阅读参数契约后再调用 {fname}"}, t0, False
            fn = registry.get(fname)
            if fn is None:
                return idx, {"ok": False, "error": f"未知工具: {fname}"}, t0, False
            allowed, block_reason = hc.loop_guard.check_call(fname, args)
            if not allowed:
                return idx, {"ok": False, "error": block_reason, "_loop_blocked": True}, t0, False
            reason = _gate_reason(fname, args)
            if reason:
                gate_payload = {"tool": fname, "reason": reason,
                                "args": _sanitize_tool_args(fname, {k: args.get(k) for k in ("sql", "plan_json") if k in args})}
                approved = bool(await confirm_handler(gate_payload)) if confirm_handler is not None else False
                if not approved:
                    return idx, {"ok": False, "error": "用户已拒绝本次查询"}, t0, True
            try:
                _ctx = {"user_regions": user_regions, "sid": sid, "artifact_results": cur_artifacts}
                if fname == "validate_inject":
                    target_ref = str(args.get("artifact_ref") or "").strip()
                    target_res = cur_artifacts.get(target_ref) if target_ref else cur_last
                    if not target_res:
                        res = {"ok": False, "valid": False,
                               "error": f"未找到可用查询结果（ref={target_ref or 'latest'}）：请先执行 query_data/free_query 再出图"}
                    else:
                        try:
                            spec = json.loads(args.get("spec_json") or "{}")
                        except Exception as e:  # noqa: BLE001
                            res = {"ok": False, "valid": False, "error": f"spec_json 解析失败: {e}", "columns": target_res.get("columns", [])}
                        else:
                            detail_fn = registry.get("validate_inject_detail")
                            if detail_fn is not None:
                                injected, err_msg = detail_fn(spec, target_res)
                            else:
                                injected = fn(spec, target_res)
                                err_msg = "spec 校验失败"
                            if injected is None:
                                res = {"ok": False, "valid": False, "error": err_msg, "columns": target_res.get("columns", [])}
                            else:
                                res = {"ok": True, "valid": True, "vega_spec": injected, "columns": target_res.get("columns", [])}
                else:
                    # Fix #9: 调用前按函数签名判断是否接收 _ctx；绝不在 TypeError 时剥离 _ctx 重试（防止区域权限丢失）
                    import inspect as _inspect
                    _sig = _inspect.signature(fn)
                    _accepts_ctx = ("_ctx" in _sig.parameters) or any(
                        p.kind == _inspect.Parameter.VAR_KEYWORD for p in _sig.parameters.values()
                    )
                    if _accepts_ctx:
                        res = await asyncio.to_thread(fn, **args, _ctx=_ctx)
                    else:
                        res = await asyncio.to_thread(fn, **args)
            except Exception as e:  # noqa: BLE001
                res = {"ok": False, "error": f"执行失败: {e}"}
            is_ok = not (isinstance(res, dict) and res.get("ok") is False)
            err_txt = str(res.get("error", "")) if isinstance(res, dict) and not is_ok else ""
            nudge = hc.loop_guard.record_result(fname, args, is_ok, err_txt)
            if nudge and isinstance(res, dict):
                res["_harness_nudge"] = nudge
            hc.record_tool_output(fname, res)
            return idx, res, t0, False

        # 并行执行无门禁的独立工具（如多维度 query_data / web_search）
        if parallel_batch:
            done_parallel = await asyncio.gather(*[_exec_one(it, artifact_results, last_query_result) for it in parallel_batch])
            for idx, res, t0, rejected in done_parallel:
                results_by_idx[idx] = (res, t0, rejected)
                # 提前把新查出的 artifact_ref 写入临时槽位，供同轮串行 validate_inject 使用
                _, _, fn_p, _ = parsed_calls[idx]
                if fn_p in ("query_data", "free_query") and isinstance(res, dict) and res.get("ok"):
                    if res.get("artifact_ref"):
                        artifact_results[str(res["artifact_ref"])] = {
                            "ok": True, "columns": res.get("columns", []),
                            "rows": res.get("rows", []), "row_count": res.get("row_count", 0),
                        }
                    if res.get("row_count", 0) > 1:
                        last_query_result = {
                            "columns": res.get("columns", []),
                            "rows": res.get("rows", [])[:100],
                            "row_count": res.get("row_count", 0),
                        }

        # 顺序执行需确认门或依赖查询结果的工具
        for it in serial_batch:
            idx, res, t0, rejected = await _exec_one(it, artifact_results, last_query_result)
            results_by_idx[idx] = (res, t0, rejected)

        # 按原始 pending_calls 顺序汇总事件、状态与 ToolMessage
        for idx, tc, fname, args in parsed_calls:
            result, _t_tool0, rejected = results_by_idx[idx]
            if rejected:
                writer(("tool_end", {"tool": fname, "ok": False, "summary": "用户已拒绝本次查询", "elapsed_ms": int((time.time() - _t_tool0) * 1000), "preview": "用户已拒绝本次查询"}))
                trace.append({"round": step, "tool": fname, "query": "（确认门：用户拒绝）" + str(args)[:100], "urls": []})
                msgs.append(ToolMessage(
                    content="用户拒绝了本次查询。注意：这是用户明确意愿，禁止再用 free_query 或同类大范围查询重试（会被再次拒绝）。只能：①改用语义层 query_data 并加时间范围/过滤条件缩小结果集；②或直接基于已有数据回答，并向用户说明被拒原因与替代问法",
                    tool_call_id=str(tc.get("id") or f"call_{step}_{idx}"),
                ))
                continue

            preview = json.dumps(result, ensure_ascii=False)[:200] if not isinstance(result, str) else result[:200]
            _ok_t, _sum_t = _human_tool_summary(fname, result)
            writer(("tool_end", {"tool": fname, "ok": _ok_t, "summary": _sum_t, "elapsed_ms": int((time.time() - _t_tool0) * 1000), "preview": preview}))

            if fname in ("query_data", "free_query") and isinstance(result, dict) and result.get("ok"):
                if result.get("row_count", 0) == 1:
                    writer(("kpi", {
                        "columns": result.get("columns", []),
                        "rows": result.get("rows", []),
                        "row_count": 1,
                        "sem_ver": result.get("sem_ver", ""),
                        "compare": result.get("compare"),
                    }))
                if result.get("draw", True) and result.get("row_count", 0) > 1:
                    rc = result.get("row_count", 0)
                    aref = str(result.get("artifact_ref") or f"chart_{step}_{idx}")
                    payload_c = {
                        "artifact_ref": aref,
                        "columns": result.get("columns", []),
                        "rows": result.get("rows", [])[:100],
                        "row_count": rc,
                        "top_n": min(100, rc),
                        "total_count": rc,
                        "truncated": rc > 100,
                        "sem_ver": result.get("sem_ver", ""),
                        "chart_type": result.get("chart_type", "auto"),
                    }
                    idx_ex = next((i for i, c in enumerate(chart_candidates) if c.get("artifact_ref") == aref), -1)
                    if idx_ex >= 0:
                        chart_candidates[idx_ex] = payload_c
                    else:
                        chart_candidates.append(payload_c)
                        if len(chart_candidates) > 4:
                            del chart_candidates[:-4]
                    writer(("chart", payload_c))
                if result.get("artifact_ref"):
                    artifact_results[str(result["artifact_ref"])] = {
                        "ok": True, "columns": result.get("columns", []),
                        "rows": result.get("rows", []), "row_count": result.get("row_count", 0),
                    }
                _cmp = result.get("compare")
                if isinstance(_cmp, dict) and _cmp.get("artifact_ref") and _cmp.get("columns"):
                    artifact_results[str(_cmp["artifact_ref"])] = {
                        "ok": True, "columns": _cmp.get("columns", []),
                        "rows": _cmp.get("rows", []), "row_count": len(_cmp.get("rows") or []),
                    }
                if result.get("row_count", 0) > 1:
                    last_query_result = {
                        "columns": result.get("columns", []),
                        "rows": result.get("rows", [])[:100],
                        "row_count": result.get("row_count", 0),
                    }

            if fname == "publish_report" and isinstance(result, dict) and result.get("ok") and result.get("report"):
                report_val = result["report"]
                writer(("report", report_val))

            if fname == "validate_inject" and isinstance(result, dict) and result.get("ok") and result.get("vega_spec"):
                tref = str(args.get("artifact_ref") or "").strip()
                tidx = next((i for i, c in enumerate(chart_candidates) if tref and c.get("artifact_ref") == tref), -1)
                if tidx >= 0:
                    chart_candidates[tidx].update({"kind": "vega", "vega_spec": result["vega_spec"]})
                    upgraded = chart_candidates[tidx]
                elif chart_candidates:
                    chart_candidates[-1].update({"kind": "vega", "vega_spec": result["vega_spec"]})
                    upgraded = chart_candidates[-1]
                else:
                    upgraded = {
                        "artifact_ref": tref or f"vega_{step}_{idx}",
                        "kind": "vega",
                        "vega_spec": result["vega_spec"],
                        "columns": result.get("columns", []),
                    }
                    chart_candidates.append(upgraded)
                writer(("chart", upgraded))

            if fname == "query_data" and isinstance(result, dict) and result.get("ok") and not good_plan:
                good_plan = str(args.get("plan_json") or "")

            _collect_evidence(fname, args, result, evidences)
            ok = not (isinstance(result, dict) and result.get("ok") is False)
            if fname != "load_skill":
                sr.remember_skill(skill_of.get(fname, fname), fname, sid, ok, preview[:120])
            trace.append({"round": step, "tool": fname, "query": str(args)[:120], "urls": []})
            if fname == "load_skill" and isinstance(result, dict) and result.get("ok"):
                content = ("（技能 " + str(result.get("skill")) + " 的 SKILL.md 已加载。请按以下用法调用该技能的底层工具：）" + chr(10) + chr(10) + str(result.get("body")))
            else:
                content = _compress_tool_result(fname, result)
            msgs.append(ToolMessage(content=content, tool_call_id=str(tc.get("id") or f"call_{step}_{idx}")))

        return {
            "messages": msgs,
            "trace": trace,
            "evidences": evidences,
            "pending_calls": [],
            "loaded_skills": loaded_skills,
            "chart_candidates": chart_candidates,
            "last_query_result": last_query_result,
            "artifact_results": artifact_results,
            "report": report_val,
            "good_plan": good_plan,
        }

    async def verify_node(state: AgentState) -> dict:
        """verify 节点：数据充分性检查（PASS/补充/REPLAN），实时推送核验步骤。"""
        msgs = list(state["messages"])
        trace = list(state["trace"])
        writer = get_stream_writer()
        t0 = time.time()
        if _is_premature_refusal(state.get("final_reply", ""), trace):
            step = state["steps"]
            msg_nudge = "你拥有完整的公网搜索（web_search）与网页正文抓取（fetch_url）能力。严禁直接回复“无法联网/无法获取”！请立即换用更精简的搜索关键词，或直接调用 fetch_url 访问权威公开页面获取信息后再回答。"
            trace.append({"round": step, "tool": "verify", "query": "拦截早退拒答，引导备选工具重试", "urls": []})
            writer(("verify_start", {"label": "拦截过早拒答，引导切换备选工具"}))
            writer(("verify_end", {"ok": False, "elapsed_ms": 0, "summary": "检测到未充分尝试备选工具即拒答，已退回重试"}))
            msgs.append(HumanMessage(content=f"（系统核验：{msg_nudge}）"))
            return {"messages": msgs, "trace": trace, "verify_rounds": state["verify_rounds"] + 1}

        det_violations = hc.verifier.check(
            state.get("final_reply", ""),
            trace,
            state.get("artifact_results"),
            hc.tool_outputs,
        )
        if det_violations:
            hc.deterministic_blocks += 1
            step = state["steps"]
            trace.append({"round": step, "tool": "verify", "query": "确定性核验拦截：" + det_violations[0][:100], "urls": []})
            writer(("verify_start", {"label": "确定性硬校验（链接与关键结论完整性）"}))
            writer(("verify_end", {"ok": False, "elapsed_ms": 0, "summary": det_violations[0][:120]}))
            msgs.append(HumanMessage(content=hc.verifier.format_nudge(det_violations)))
            return {"messages": msgs, "trace": trace, "verify_rounds": state["verify_rounds"] + 1}

        writer(("verify_start", {"label": "核验数据充分性与口径完整性"}))
        try:
            window = _build_verify_window(msgs, tail_n=12)
            resp = await verify_llm.ainvoke([SystemMessage(content=_VERIFY_SYSTEM)] + window)
            hc.token_tracker.add_from_message(resp)
            text = (resp.content or "").strip()
        except Exception:  # noqa: BLE001
            text = ""
        ms = int((time.time() - t0) * 1000)
        if not text or text.upper().startswith("PASS"):
            writer(("verify_end", {"ok": True, "elapsed_ms": ms, "summary": "数据充分，正在整理最终结论"}))
            return {"verify_rounds": state["verify_rounds"] + 1}
        step = state["steps"]
        if text.startswith("REPLAN:"):
            adjust = text[len("REPLAN:"):].strip()
            trace.append({"round": step, "tool": "replan", "query": "计划调整：" + adjust[:120], "urls": []})
            writer(("verify_end", {"ok": False, "elapsed_ms": ms, "summary": f"计划调整：{adjust[:100]}"}))
            writer(("replan", {"reason": adjust[:200]}))
            msgs.append(HumanMessage(content=f"（计划调整：原计划部分步骤不可行，{adjust}。请按调整后的做法继续执行，完成剩余步骤后给出最终回复。）"))
        else:
            trace.append({"round": step, "tool": "verify", "query": "数据不足：" + text[:120], "urls": []})
            writer(("verify_end", {"ok": False, "elapsed_ms": ms, "summary": f"补充查询：{text[:100]}"}))
            msgs.append(HumanMessage(content=f"（验证环节：已有数据不足以完整回答，原因：{text}。请继续调用工具补充查询，然后给出最终回复。）"))
        return {"messages": msgs, "trace": trace, "verify_rounds": state["verify_rounds"] + 1}

    def route_after_agent(state: AgentState) -> str:
        if state["steps"] >= _runtime_max_steps():
            return END
        if state["pending_calls"]:
            return "skill_exec"
        if state["verify_rounds"] < VERIFY_MAX_ROUNDS and _is_premature_refusal(state.get("final_reply", ""), state.get("trace") or []):
            return "verify"
        if (mode != "off" and state["verify_rounds"] < VERIFY_MAX_ROUNDS
                and any(t.get("tool") in ("query_data", "free_query", "export_csv", "export_excel", "check_bom_shortage", "audit_data_quality") for t in state["trace"])):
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
    cfg = {
        "configurable": {"thread_id": thread_id or sid or "default"},
        "recursion_limit": 4 * _runtime_max_steps(),
        "run_name": f"agent_pipeline:{mode}",
        "tags": ["agent-pipeline", f"mode:{mode}"],
        "metadata": {"sid": sid, "mode": mode, "restricted_regions": bool(user_regions)},
    }

    init: AgentState = {
        "messages": hist, "trace": [], "evidences": [],
        "verify_rounds": 0, "steps": 0, "pending_calls": [], "final_reply": "",
        "loaded_skills": [], "chart_candidates": [], "last_query_result": {},
        "artifact_results": dict(initial_artifacts or {}), "report": None, "good_plan": "",
    }
    # 原生流式主循环：一次 graph.astream 跑完整张图（recursion_limit 兜底步数上限），
    # messages 模式路由 LLM 逐 token 流，custom 模式透传节点内 get_stream_writer 业务事件。
    final_state = init
    async for mode_, chunk in graph.astream(init, config=cfg, stream_mode=["custom"]):
        if mode_ == "custom":
            if isinstance(chunk, (tuple, list)) and len(chunk) == 2:
                yield (chunk[0], chunk[1])
            else:
                yield ("status", {"text": str(chunk)})
    # 图执行完成后从检查点取最终状态（checkpointer 保留，供 /api/history 状态回放）
    snap = await graph.aget_state(cfg)
    if snap is not None and getattr(snap, "values", None):
        final_state = snap.values

    # 图表已在工具完成时实时推送（前端按 artifact_ref 自动去重升级）
    # plan 缓存写入（阶段B）：本轮有成功计划且最终回复非空时缓存
    if final_state.get("good_plan") and final_state.get("final_reply"):
        _plan_cache_store(_last_question, final_state["good_plan"], user_regions, history_user_turns=_user_turns)
    yield ("final", {"reply": final_state.get("final_reply", ""),
                     "steps": final_state.get("steps", 0),
                     "evidences": final_state.get("evidences", []),
                     "trace": final_state.get("trace", []),
                     "report": final_state.get("report"),
                     "usage": hc.token_tracker.to_dict(),
                     "harness": hc.summary()})



_REFUSAL_RE = re.compile(r"(无法联网|不能联网|无法访问网络|无法获取实时|无法查询实时|没有联网能力|无法直接访问互联网|做不到实时)")


def _is_premature_refusal(reply: str, trace: list) -> bool:
    """检测工具曾失败/未充分尝试时模型是否过早给出“无法联网/做不到”类拒答。"""
    if not reply or not _REFUSAL_RE.search(reply):
        return False
    # 只要本轮调过 web_search 但从未成功调用过 fetch_url，或工具链较短就拒答，即判定为早退
    used_fetch = any(t.get("tool") == "fetch_url" for t in trace)
    return not used_fetch



def _trim_agent_messages(msgs: list, keep_tail: int = 6, max_chars: int = 36000) -> list:
    """单轮循环内上下文预算裁剪：保留 System、最近用户问题与近 N 条完整消息，折叠早期冗长 ToolMessage（如 SKILL.md 正文）。"""
    if len(msgs) <= keep_tail + 2:
        total = sum(len(str(getattr(m, "content", "") or "")) for m in msgs)
        if total <= max_chars:
            return msgs

    anchor_idx = -1
    for i in range(len(msgs) - 1, -1, -1):
        m = msgs[i]
        if isinstance(m, HumanMessage):
            c = str(getattr(m, "content", "") or "")
            if not c.startswith("（验证环节：") and not c.startswith("（计划调整：") and not c.startswith("（系统核验："):
                anchor_idx = i
                break

    tail_start = max(1, len(msgs) - keep_tail)
    out = [msgs[0]]
    for i in range(1, len(msgs)):
        m = msgs[i]
        if i >= tail_start or i == anchor_idx:
            out.append(m)
            continue
        if isinstance(m, ToolMessage):
            c = str(getattr(m, "content", "") or "")
            if "SKILL.md 已加载" in c and len(c) > 400:
                tc_id = getattr(m, "tool_call_id", "")
                short = c[:220] + "\n…（已加载技能正文，为控制上下文预算已折叠）"
                out.append(ToolMessage(content=short, tool_call_id=tc_id))
                continue
            if len(c) > 600:
                tc_id = getattr(m, "tool_call_id", "")
                short = c[:320] + "\n…（早期中间工具结果已折叠，如需明细请按 artifact_ref 检视）"
                out.append(ToolMessage(content=short, tool_call_id=tc_id))
                continue
        out.append(m)
    return out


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


_LLM_CACHE: dict[tuple, Any] = {}


def _get_cached_llm(
    model: str,
    streaming: bool = False,
    temperature: float | None = None,
    max_tokens: int | None = None,
):
    """按配置缓存复用 ChatOpenAI 实例（含超时与重试），配置热更新时自动切换新实例。"""
    api_key = os.environ.get("DEEPSEEK_API_KEY", "")
    base_url = os.environ.get("DEEPSEEK_BASE_URL", "")
    timeout_s = max(15, int(os.environ.get("LLM_TIMEOUT_S", "90")))
    import hashlib
    key_hash = hashlib.sha256(api_key.encode()).hexdigest()[:12]
    cache_key = (model, base_url, key_hash, streaming, temperature, max_tokens, timeout_s)
    inst = _LLM_CACHE.get(cache_key)
    if inst is not None:
        return inst
    if len(_LLM_CACHE) >= 16:
        _LLM_CACHE.clear()
    kw: dict[str, Any] = {
        "model": model,
        "api_key": api_key,
        "base_url": base_url,
        "streaming": streaming,
        "timeout": timeout_s,
        "max_retries": 2,
    }
    if temperature is not None:
        kw["temperature"] = temperature
    if max_tokens is not None:
        kw["max_tokens"] = max_tokens
    inst = ChatOpenAI(**kw)
    _LLM_CACHE[cache_key] = inst
    return inst


def _plan_llm():
    """规划用 LangChain ChatOpenAI 实例（统一模型抽象，自动接入 LangSmith 追踪）。"""
    return _get_cached_llm(
        model=_runtime_model("standard"),
        streaming=False,
        temperature=0.1,
        max_tokens=600,
    )


_PLAN_SYSTEM = "你是任务规划师。判断任务复杂度：简单问题（单次查询/单次搜索/查天气/闲聊/翻译/单条数据统计）只回复 {\"complex\": false}；复杂任务（多工具组合/多阶段分析/跨库对比/导出报告）回复 {\"complex\": true, \"steps\": [\"步骤1\", \"步骤2\", ...]}，步骤 2-6 个，每步一句话，必须具体到要调用的工具和要处理的数据对象（如『查询各区域销售额与订单数』），禁止『明确需求』『整理结果』『汇总反馈』这类无信息量的模板步骤。只输出 JSON，不要其他内容。输出格式必须是 {\"complex\": false} 或 {\"complex\": true, \"steps\": [\"...\", ...]}，顶层只允许 complex 和 steps 两个键，禁止 task/analysis/plan 等其他结构。"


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
    """异步任务规划（统一通过 ChatOpenAI 执行，不阻塞事件循环且自动进入 LangSmith 追踪）。"""
    try:
        llm = _plan_llm()
        resp = await llm.ainvoke(
            [SystemMessage(content=_PLAN_SYSTEM), HumanMessage(content=task)],
            config={"run_name": "generate_plan", "tags": ["agent-pipeline", "planner"]},
        )
        return _parse_plan_text(getattr(resp, "content", "") or "")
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
