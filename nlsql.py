"""受控取数模块：语义层 + Plan 编译 + 代码守门执行。

设计原则（对应规划文档）：
- LLM 只输出结构化 Plan JSON，不裸写 SQL
- 白名单校验、权限下推、EXPLAIN 护栏、只读执行全部在代码侧
- 每次执行落 trace_artifact，数字可反查 SQL/参数/语义层版本
"""

from __future__ import annotations

import json
import os
import re
import time
import uuid
from datetime import date, datetime, timedelta
from decimal import Decimal

import pymysql
import yaml
from dotenv import load_dotenv

load_dotenv()

SEMANTIC_FILE = os.path.join(os.path.dirname(os.path.abspath(__file__)), "semantic", "semantic_v1.yaml")

MAX_ROWS = 10_000
QUERY_TIMEOUT_S = 30
EXPLAIN_MAX_ROWS = 1_000_000

_semantic_cache: dict | None = None
_semantic_mtime: float | None = None


def load_semantic() -> dict:
    """加载语义层（mtime 热重载：文件变更后自动重新加载，进程内缓存）。"""
    global _semantic_cache, _semantic_mtime
    try:
        mtime = os.path.getmtime(SEMANTIC_FILE)
    except OSError:
        mtime = None
    if _semantic_cache is None or mtime != _semantic_mtime:
        with open(SEMANTIC_FILE, encoding="utf-8") as f:
            _semantic_cache = yaml.safe_load(f)
        _semantic_mtime = mtime
    return _semantic_cache


def semantic_version() -> str:
    return str(load_semantic().get("version", "unknown"))


def semantic_labels() -> dict[str, str]:
    """从 semantic_v1.yaml 动态构建 {英文key: 中文展示名} 映射（热重载，不暴露任何物理库表）。"""
    sem = load_semantic()
    labels: dict[str, str] = {"value": "指标数值"}
    for sec in ("metrics", "dimensions"):
        for k, v in (sem.get(sec) or {}).items():
            if isinstance(v, dict) and v.get("name"):
                labels[str(k)] = str(v["name"])
    return labels



def semantic_starters(sem: dict | None = None) -> list[dict]:
    """根据当前 semantic_v1.yaml 动态生成 4 张开局推荐卡片，换任意业务库都能自动适配。"""
    sem = sem or load_semantic()
    metrics = sem.get("metrics") or {}
    dims = sem.get("dimensions") or {}
    if not metrics:
        return [
            {"title": "🔎 探索业务数据", "query": "当前有哪些业务表和字段可以查询？"},
            {"title": "📊 统计数据概况", "query": "帮我查看各业务表的数据量与时间范围"},
        ]
    # 取主数据源及前两个指标
    m_items = [(k, v) for k, v in metrics.items() if isinstance(v, dict)]
    m0_k, m0 = m_items[0]
    ds0 = m0.get("datasource", "")
    m0_name = str(m0.get("name") or m0_k)
    same_ds_metrics = [(k, str(v.get("name") or k)) for k, v in m_items if v.get("datasource") == ds0]
    m1_name = same_ds_metrics[1][1] if len(same_ds_metrics) > 1 else ""

    # 找适用于该数据源的常规维度与时间维度
    cat_dims = [str(v.get("name") or k) for k, v in dims.items()
                if isinstance(v, dict) and ds0 in (v.get("applies_to") or []) and not v.get("is_time")]
    time_dims = [str(v.get("name") or k) for k, v in dims.items()
                 if isinstance(v, dict) and ds0 in (v.get("applies_to") or []) and v.get("is_time")]
    d0 = cat_dims[0] if cat_dims else ""
    t0 = time_dims[0] if time_dims else ""

    cards: list[dict] = []
    if d0 and m1_name:
        cards.append({"title": f"📊 按{d0}多指标对比", "query": f"按{d0}对比{m0_name}和{m1_name}"})
    elif d0:
        cards.append({"title": f"📊 按{d0}分布对比", "query": f"按{d0}对比{m0_name}"})
    else:
        cards.append({"title": f"🎯 核心指标汇总", "query": f"汇总查询{m0_name}"})

    if t0:
        cards.append({"title": f"📈 {m0_name}趋势分析", "query": f"按{t0}查看{m0_name}走势"})
    else:
        cards.append({"title": f"🎯 {m0_name}环比分析", "query": f"本月{m0_name}环比怎么样"})

    if d0:
        cards.append({"title": "🔍 涨跌归因诊断", "query": f"对比各{d0}的{m0_name}变化，分析主要拉动和拖累因素"})
    else:
        cards.append({"title": "🔎 数据结构探索", "query": "当前有哪些业务表和指标可以查询？"})

    cards.append({"title": "📑 生成分析报告", "query": f"汇总分析当前{m0_name}表现并生成结构化报告"})
    return cards[:4]


def _default_db_for(ds: str = "") -> str:
    """根据语义层 datasources 映射返回对应逻辑库名，兜底取首个配置库。"""
    sem = load_semantic()
    ds_map = sem.get("datasources") or {}
    if ds and ds in ds_map:
        return str(ds_map[ds])
    if ds_map:
        return str(next(iter(ds_map.values())))
    return os.environ.get("DB_NAME", "sap_mock")


def _db(database: str) -> pymysql.connections.Connection:
    return pymysql.connect(
        host=os.environ["DB_HOST"],
        port=int(os.environ["DB_PORT"]),
        user=os.environ["DB_USER"],
        password=os.environ["DB_PASSWORD"],
        database=database,
        charset="utf8mb4",
        autocommit=True,
        cursorclass=pymysql.cursors.Cursor,
        read_timeout=QUERY_TIMEOUT_S,
        write_timeout=QUERY_TIMEOUT_S,
    )


# ---------------- 时间宏展开（归编译器，基于数据锚点日期） ----------------

_ANCHOR_CACHE: tuple[float, date] | None = None
_ANCHOR_TTL_S = 300


def _anchor_date() -> date:
    """获取时间宏基准日：优先读 DATA_ANCHOR_DATE 环境变量，其次取业务库最新 order_date（缓存 5 分钟），兜底 date.today()。"""
    env_d = os.environ.get("DATA_ANCHOR_DATE", "").strip()
    if env_d:
        try:
            return date.fromisoformat(env_d)
        except ValueError:
            pass
    global _ANCHOR_CACHE
    now = time.time()
    if _ANCHOR_CACHE and now - _ANCHOR_CACHE[0] < _ANCHOR_TTL_S:
        return _ANCHOR_CACHE[1]
    try:
        with _db(_default_db_for("sales")) as c, c.cursor() as cur:
            cur.execute("SELECT MAX(order_date) FROM sap_sales_orders")
            row = cur.fetchone()
            if row and row[0]:
                d = row[0] if isinstance(row[0], date) else date.fromisoformat(str(row[0])[:10])
                _ANCHOR_CACHE = (now, d)
                return d
    except Exception:  # noqa: BLE001
        pass
    return date.today()


def _expand_time_macro(macro: str, anchor: date | None = None) -> tuple[str, str] | None:
    """宏名 -> (start, end) 日期字符串（以数据最新日期为基准，避免跨月查空）。"""
    today = anchor or _anchor_date()
    if macro == "all":
        return None
    if macro == "last_month":
        last_day = today.replace(day=1) - timedelta(days=1)
        return last_day.replace(day=1).isoformat(), last_day.isoformat()
    if macro == "this_month":
        return today.replace(day=1).isoformat(), today.isoformat()
    if macro == "last_7_days":
        return (today - timedelta(days=7)).isoformat(), today.isoformat()
    if macro == "last_30_days":
        return (today - timedelta(days=30)).isoformat(), today.isoformat()
    if macro == "this_quarter":
        q_month = ((today.month - 1) // 3) * 3 + 1
        return today.replace(month=q_month, day=1).isoformat(), today.isoformat()
    if macro == "last_quarter":
        q_month = ((today.month - 1) // 3) * 3 + 1
        cur_q_start = today.replace(month=q_month, day=1)
        prev_q_end = cur_q_start - timedelta(days=1)
        pq_month = ((prev_q_end.month - 1) // 3) * 3 + 1
        return prev_q_end.replace(month=pq_month, day=1).isoformat(), prev_q_end.isoformat()
    if macro == "last_month_to_date":
        # 上月同期：上月 1 日 ~ 上月与基准日相同的日（日数超出上月天数时取上月最后一天）
        month_end = today.replace(day=1) - timedelta(days=1)
        day = min(today.day, month_end.day)
        return month_end.replace(day=1).isoformat(), month_end.replace(day=day).isoformat()
    if macro == "last_year_same_month":
        # 去年同期：去年同月 1 日 ~ 去年同月与基准日相同的日（对齐天数，同比口径公平）
        start = today.replace(year=today.year - 1, day=1)
        if start.month == 12:
            month_end = start.replace(year=start.year + 1, month=1, day=1) - timedelta(days=1)
        else:
            month_end = start.replace(month=start.month + 1, day=1) - timedelta(days=1)
        day = min(today.day, month_end.day)
        return start.isoformat(), start.replace(day=day).isoformat()
    return None



# ---------------- 动态计算公式校验与编译（受控 Ad-hoc 公式） ----------------

_FORMULA_ALLOWED_WORDS = {
    "SUM", "COUNT", "AVG", "MIN", "MAX", "ROUND", "ABS", "COALESCE", "NULLIF",
    "CASE", "WHEN", "THEN", "ELSE", "END", "DISTINCT", "AND", "OR", "NOT", "IS", "NULL",
}
_FORMULA_FORBIDDEN = re.compile(
    r"(;|--|\/\*|\*\/|\x27|\x22|`|\b(select|from|where|union|join|into|having|limit|order|group|sleep|benchmark|load_file|outfile|insert|update|delete|drop|alter|create)\b)",
    re.I,
)
_DS_TABLE_PREFIX = {
    "sales": ("so.", "sap_sales_orders so"),
    "purchase": ("po.", "sap_purchase_orders po"),
    "inventory": ("inv.", "sap_inventory inv"),
}
_FORMULA_NAME_RE = re.compile(r"^[a-zA-Z_][a-zA-Z0-9_]{0,63}$")


def _ds_table_info(ds: str, sem: dict | None = None) -> tuple[str, str]:
    """优先从 semantic_v1.yaml 的 metrics.table 动态推导表别名与表名，兜底 _DS_TABLE_PREFIX。"""
    sem = sem or load_semantic()
    for m in (sem.get("metrics") or {}).values():
        if isinstance(m, dict) and m.get("datasource") == ds and m.get("table"):
            t = str(m["table"]).strip()
            parts = t.split()
            alias = parts[-1] if len(parts) >= 2 else parts[0]
            return alias + ".", t
    return _DS_TABLE_PREFIX.get(ds, ("", ""))


def _extract_custom_metrics(plan: dict) -> list[dict]:
    """提取自定义公式指标：支持 custom_metrics 列表或顶层 formula+datasource 简写。"""
    cm = plan.get("custom_metrics")
    if isinstance(cm, list) and cm:
        return [x for x in cm if isinstance(x, dict)]
    if plan.get("formula"):
        return [{"name": str(plan.get("metric_name") or "custom_value"), "formula": str(plan["formula"])}]
    return []


def _compile_formula(formula: str, ds: str, sem: dict) -> tuple[bool, str]:
    """校验并展开计算公式：仅允许安全聚合函数、四则运算、同源语义指标名与白名单表前缀列。"""
    f = (formula or "").strip()
    if not f or len(f) > 300:
        return False, "formula 不能为空且长度不得超过 300 字符"
    if _FORMULA_FORBIDDEN.search(f):
        return False, "formula 包含禁止的关键字或字符（禁止子查询/注释/引号/分号）"
    # 括号配平检查
    depth = 0
    for ch in f:
        if ch == "(":
            depth += 1
        elif ch == ")":
            depth -= 1
            if depth < 0:
                return False, "formula 括号不配平"
    if depth != 0:
        return False, "formula 括号不配平"

    prefix = _ds_table_info(ds, sem)[0]
    if not prefix:
        return False, f"未知数据源: {ds}"

    # 仅允许字母、数字、下划线、点、空格及算术/比较运算符
    if not re.fullmatch(r"[A-Za-z0-9_.+\-*/(),<>=!\s]+", f):
        return False, "formula 包含非法字符"

    # 逐标识符校验与语义指标展开
    tokens = re.findall(r"[A-Za-z_][A-Za-z0-9_]*(?:\.[A-Za-z_][A-Za-z0-9_]*)?|\d+(?:\.\d+)?|[+\-*/(),<>=!]+|\s+", f)
    if "".join(tokens) != f:
        return False, "formula 词法解析失败"

    out_parts: list[str] = []
    for tok in tokens:
        if tok.isspace() or re.fullmatch(r"\d+(?:\.\d+)?|[+\-*/(),<>=!]+", tok):
            out_parts.append(tok)
            continue
        if "." in tok:
            if not tok.startswith(prefix):
                return False, f"formula 列 {tok} 不属于当前数据源 {ds}（应以 {prefix} 开头）"
            out_parts.append(tok)
            continue
        up = tok.upper()
        if up in _FORMULA_ALLOWED_WORDS:
            out_parts.append(up)
            continue
        if tok in sem["metrics"]:
            mspec = sem["metrics"][tok]
            if mspec.get("datasource") != ds:
                return False, f"formula 引用的指标 {tok} 属于 {mspec.get('datasource')}，与当前数据源 {ds} 冲突"
            out_parts.append(f"({mspec['sql']})")
            continue
        return False, f"formula 中包含未授权标识符: {tok}"

    return True, "".join(out_parts)


# ---------------- Plan 校验（白名单） ----------------

def _extract_metrics(plan: dict) -> list[str]:
    """统一提取指标列表：优先 metrics 列表，兼容单指标 metric。"""
    ms = plan.get("metrics")
    if isinstance(ms, list) and ms:
        return [str(x) for x in ms]
    m = plan.get("metric")
    return [str(m)] if m else []


def _valid_date_pair(val) -> bool:
    if not isinstance(val, list) or len(val) != 2:
        return False
    try:
        d0 = date.fromisoformat(str(val[0]))
        d1 = date.fromisoformat(str(val[1]))
        return d0 <= d1
    except ValueError:
        return False


def validate_plan(plan: dict) -> tuple[bool, str]:
    """校验 LLM 输出的 Plan JSON 是否在语义层白名单内。"""
    sem = load_semantic()
    if not isinstance(plan, dict):
        return False, "plan 必须是 JSON 对象"
    metrics = _extract_metrics(plan)
    custom_metrics = _extract_custom_metrics(plan)
    if not metrics and not custom_metrics:
        return False, f"缺少 metric/metrics 或 custom_metrics/formula，预设指标: {list(sem['metrics'])}"
    if len(metrics) + len(custom_metrics) > 5:
        return False, "单次最多查询 5 个指标"

    dss = set()
    for metric in metrics:
        if metric not in sem["metrics"]:
            return False, f"未知指标: {metric}，可选: {list(sem['metrics'])}"
        dss.add(sem["metrics"][metric].get("datasource", ""))
    if plan.get("datasource"):
        if plan["datasource"] not in (sem.get("datasources") or _DS_TABLE_PREFIX):
            return False, f"未知 datasource: {plan['datasource']}，可选: {list(_DS_TABLE_PREFIX)}"
        dss.add(plan["datasource"])
    if len(dss) > 1:
        return False, f"多指标查询要求同一数据源，当前混用: {sorted(dss)}"
    if not dss:
        return False, f"使用 custom_metrics/formula 时必须指定 datasource（{list(_DS_TABLE_PREFIX)}）"
    ds = next(iter(dss))

    custom_names = []
    for cm in custom_metrics:
        cname = str(cm.get("name") or "").strip()
        if not cname or not _FORMULA_NAME_RE.match(cname):
            return False, f"custom_metrics.name 非法: {cname}"
        ok_f, res_f = _compile_formula(str(cm.get("formula") or ""), ds, sem)
        if not ok_f:
            return False, res_f
        custom_names.append(cname)

    dims = plan.get("dimensions") or []
    for d in dims:
        if d not in sem["dimensions"]:
            return False, f"未知维度: {d}"
        if ds not in sem["dimensions"][d].get("applies_to", []):
            return False, f"维度 {d} 不适用于数据源 {ds}"
    for f in plan.get("filters") or []:
        field = f.get("field")
        if field not in sem["filter_fields"].get(ds, {}):
            return False, f"过滤字段不在白名单: {field}"
        op = str(f.get("op", "")).upper()
        f["op"] = op
        if op not in sem["filter_fields"][ds][field]["ops"]:
            return False, f"操作符不允许: {f.get('op')}"
    tm = plan.get("time_macro")
    if tm and tm not in sem.get("time_macros", {}):
        return False, f"未知时间宏: {tm}"
    dr = plan.get("date_range")
    if dr is not None and not _valid_date_pair(dr):
        return False, "date_range 必须是 ['YYYY-MM-DD', 'YYYY-MM-DD'] 且起始<=结束"

    # order_by 校验
    ob = plan.get("order_by")
    if ob is not None:
        if isinstance(ob, dict):
            ob_field = ob.get("field")
            ob_dir = str(ob.get("direction", "desc")).upper()
        elif isinstance(ob, str):
            parts = ob.strip().split()
            ob_field = parts[0] if len(parts) == 2 else None
            ob_dir = (parts[1] if len(parts) == 2 else parts[0]).upper()
        else:
            return False, "order_by 格式非法"
        if ob_dir not in ("ASC", "DESC"):
            return False, f"order_by.direction 仅支持 asc/desc，收到: {ob_dir}"
        allowed_ob = set(metrics) | set(custom_names) | set(dims) | ({"value"} if (not plan.get("metrics") and not custom_metrics) else set())
        if ob_field and ob_field not in allowed_ob:
            return False, f"order_by.field 必须在已选指标或维度中: {sorted(allowed_ob)}"

    # limit 校验
    lim = plan.get("limit")
    if lim is not None:
        if isinstance(lim, bool) or not isinstance(lim, int) or lim < 1 or lim > MAX_ROWS:
            return False, f"limit 必须是 1~{MAX_ROWS} 的整数"

    # compare 校验：mom / yoy / 自定义双期对象
    cp = plan.get("compare")
    if cp is not None:
        if isinstance(cp, str):
            if cp not in ("mom", "yoy"):
                return False, f"未知 compare: {cp}，可选: mom/yoy 或自定义 {{current, previous}}"
        elif isinstance(cp, dict):
            for k in ("current", "previous"):
                p = cp.get(k)
                if not p:
                    return False, f"自定义 compare 缺少 {k}"
                if isinstance(p, str):
                    if p not in sem.get("time_macros", {}):
                        return False, f"compare.{k} 未知时间宏: {p}"
                elif not _valid_date_pair(p):
                    return False, f"compare.{k} 必须是合法时间宏或 ['YYYY-MM-DD', 'YYYY-MM-DD']"
        else:
            return False, "compare 必须是 mom/yoy 或 {current, previous} 对象"
    return True, ""


# ---------------- SQL 编译（权限下推 + 宏展开） ----------------

def compile_sql(plan: dict, allowed_regions: list[str] | None = None) -> tuple[str, list, str]:
    """Plan -> (sql, params, datasource)。权限 region IN 由编译器注入，非 LLM 提供。"""
    sem = load_semantic()
    metrics = _extract_metrics(plan)
    custom_metrics = _extract_custom_metrics(plan)
    multi = (isinstance(plan.get("metrics"), list) and bool(plan.get("metrics"))) or bool(custom_metrics)
    if metrics:
        m0 = sem["metrics"][metrics[0]]
        ds = m0["datasource"]
        base_table = m0["table"]
    else:
        ds = plan["datasource"]
        base_table = _ds_table_info(ds, sem)[1]

    def _dim_col(d: str) -> str:
        """维度物理列：支持字符串或按数据源映射的字典。"""
        col = sem["dimensions"][d]["column"]
        if isinstance(col, dict):
            return col[ds]
        return col

    dims = plan.get("dimensions") or []
    select_parts: list[str] = []
    all_metric_names: list[str] = []
    if multi:
        for mn in metrics:
            select_parts.append(f"{sem['metrics'][mn]['sql']} AS `{mn}`")
            all_metric_names.append(mn)
        for cm in custom_metrics:
            cname = str(cm["name"]).strip()
            _, expr = _compile_formula(str(cm["formula"]), ds, sem)
            select_parts.append(f"({expr}) AS `{cname}`")
            all_metric_names.append(cname)
        default_metric_alias = f"`{all_metric_names[0]}`"
    else:
        select_parts = [sem["metrics"][metrics[0]]["sql"] + " AS value"]
        all_metric_names = [metrics[0]]
        default_metric_alias = "value"

    group_cols: list[str] = []
    for d in dims:
        col = _dim_col(d)
        select_parts.append(f"{col} AS `{d}`")
        group_cols.append(col)

    joins: list[str] = []
    for d in dims:
        j = sem["dimensions"][d].get("join") or ""
        if j and j not in joins:
            joins.append(j)

    where: list[str] = []
    params: list = []

    # 自定义日期区间优先于时间宏
    dr = plan.get("date_range")
    tm = plan.get("time_macro")
    rng = tuple(dr) if dr else (_expand_time_macro(tm) if tm else None)
    if rng and ds in ("sales", "purchase"):
        date_col = "so.order_date" if ds == "sales" else "po.order_date"
        where.append(f"{date_col} BETWEEN %s AND %s")
        params.extend(rng)

    # 过滤条件（白名单列）
    for f in plan.get("filters") or []:
        spec = sem["filter_fields"][ds][f["field"]]
        col = spec["column"]
        if "." in col:
            prefix = col.split(".")[0] + "."
            for dspec in sem["dimensions"].values():
                dcol = dspec["column"]
                if isinstance(dcol, dict):
                    dcol = dcol.get(ds, "")
                if dcol.startswith(prefix) and dspec.get("join") and dspec["join"] not in joins:
                    joins.append(dspec["join"])
        op = f["op"]
        val = f.get("value")
        if op == "IN":
            if not isinstance(val, list) or not val:
                continue
            where.append(f"{col} IN ({', '.join(['%s'] * len(val))})")
            params.extend(val)
        elif op == "BETWEEN":
            if not isinstance(val, list) or len(val) != 2:
                continue
            where.append(f"{col} BETWEEN %s AND %s")
            params.extend(val)
        elif op == "LIKE":
            where.append(f"{col} LIKE %s")
            params.append(f"%{val}%")
        else:
            where.append(f"{col} {op} %s")
            params.append(val)

    # 权限下推：区域过滤注入 SQL 层（不靠事后过滤）
    if allowed_regions is not None:
        region_col = "c.region" if ds == "sales" else "s.region"
        if ds == "sales" and "JOIN mdm_platform.md_customers c ON so.customer_code = c.customer_code" not in joins:
            joins.append("JOIN mdm_platform.md_customers c ON so.customer_code = c.customer_code")
        if ds == "purchase" and "JOIN mdm_platform.md_suppliers s ON po.supplier_code = s.supplier_code" not in joins:
            joins.append("JOIN mdm_platform.md_suppliers s ON po.supplier_code = s.supplier_code")
        if ds in ("sales", "purchase"):
            if not allowed_regions:
                raise PermissionError("无任何区域权限")
            where.append(f"{region_col} IN ({', '.join(['%s'] * len(allowed_regions))})")
            params.extend(allowed_regions)

    sql = f"SELECT {', '.join(select_parts)} FROM {base_table}"
    if joins:
        sql += " " + " ".join(joins)
    if where:
        sql += " WHERE " + " AND ".join(where)
    if group_cols:
        sql += " GROUP BY " + ", ".join(group_cols)
        ob = plan.get("order_by")
        lim = int(plan.get("limit") or 1000)
        if ob is not None:
            if isinstance(ob, dict):
                ob_field = ob.get("field")
                ob_dir = str(ob.get("direction", "desc")).upper()
            else:
                parts = str(ob).strip().split()
                ob_field = parts[0] if len(parts) == 2 else None
                ob_dir = (parts[1] if len(parts) == 2 else parts[0]).upper()
            if not ob_field:
                ob_expr = default_metric_alias
            elif ob_field in dims or (multi and ob_field in all_metric_names):
                ob_expr = f"`{ob_field}`"
            else:
                ob_expr = default_metric_alias
            sql += f" ORDER BY {ob_expr} {ob_dir} LIMIT {lim}"
        else:
            time_dim = next((td for td in ("order_date", "order_week", "order_month") if td in dims), None)
            if time_dim:
                sql += f" ORDER BY `{time_dim}` ASC LIMIT {lim}"
            else:
                sql += f" ORDER BY {default_metric_alias} DESC LIMIT {lim}"
    return sql, params, ds


# ---------------- EXPLAIN 护栏 ----------------

def explain_check(sql: str, params: list, ds: str) -> tuple[bool, str]:
    """EXPLAIN 成本护栏：全表扫描/扫描行数超阈值 -> 拦截。"""
    try:
        with _db(_default_db_for(ds)) as c, c.cursor() as cur:
            cur.execute("EXPLAIN " + sql, params)
            rows = cur.fetchall()
    except Exception as e:  # noqa: BLE001
        return False, f"EXPLAIN 失败: {e}"
    total_rows = 0
    for r in rows:
        # EXPLAIN 列: id,select_type,table,partitions,type,possible_keys,key,key_len,ref,rows,Extra
        rtype = str(r[4] or "").upper()
        est = int(r[9] or 0)
        total_rows += est
        if rtype == "ALL" and est > 100_000:
            return False, f"全表扫描且预估行数过大: {r[1]} est={est}"
    if total_rows > EXPLAIN_MAX_ROWS:
        return False, f"预估扫描行数超阈值: {total_rows} > {EXPLAIN_MAX_ROWS}"
    return True, ""


# ---------------- 只读执行 ----------------


def _mask_sensitive(val):
    if val is None:
        return None
    s = str(val)
    if len(s) <= 4:
        return "***"
    if len(s) <= 8:
        return s[:2] + "***" + s[-1:]
    return s[:3] + "****" + s[-4:]


def _apply_sensitive_mask(cols: list[str], rows: list[list], sem: dict | None = None) -> list[list]:
    """按 semantic_v1.yaml 的 sensitive_columns 配置对结果列脱敏。"""
    sem = sem or load_semantic()
    sens = {str(c).lower() for c in (sem.get("sensitive_columns") or []) if c}
    if not sens or not cols or not rows:
        return rows
    idxs = [i for i, c in enumerate(cols) if str(c).lower() in sens]
    if not idxs:
        return rows
    out = []
    for r in rows:
        nr = list(r)
        for i in idxs:
            if i < len(nr):
                nr[i] = _mask_sensitive(nr[i])
        out.append(nr)
    return out


def execute_readonly(sql: str, params: list, ds: str) -> dict:
    """只读执行（SELECT 强校验），返回 {columns, rows, row_count, elapsed_ms}。"""
    if not re.match(r"^\s*SELECT\b", sql, re.I):
        raise PermissionError("仅允许 SELECT 查询")
    t0 = time.time()
    # 空参数传 None：避免 pymysql 把 SQL 中的 %（如 LIKE '%xx%'）当格式化占位符
    exec_args = params if params else None
    with _db(_default_db_for(ds)) as c, c.cursor() as cur:
        cur.execute(sql, exec_args)
        cols = [d[0] for d in cur.description]
        rows = cur.fetchmany(MAX_ROWS)

    def _conv(v):
        if isinstance(v, Decimal):
            return float(v)
        if isinstance(v, (date, datetime)):
            return v.isoformat()
        return v

    return {
        "columns": cols,
        "rows": _apply_sensitive_mask(cols, [[_conv(v) for v in r] for r in rows]),
        "row_count": len(rows),
        "elapsed_ms": int((time.time() - t0) * 1000),
    }


# ---------------- 主入口：Plan JSON -> 结果 ----------------

def run_plan(plan_json: str, allowed_regions: list[str] | None = None, sid: str = "") -> dict:
    """LLM 工具入口：Plan JSON 字符串 -> 受控执行结果。

    返回 {ok, error, sql, params, sem_ver, columns, rows, row_count, elapsed_ms, artifact_id}
    """
    try:
        plan = json.loads(plan_json) if isinstance(plan_json, str) else plan_json
    except json.JSONDecodeError as e:
        return {"ok": False, "error": f"Plan JSON 解析失败: {e}"}
    ok, err = validate_plan(plan)
    if not ok:
        return {"ok": False, "error": err}
    compare = plan.get("compare")
    cur_period_spec = None
    prev_period_spec = None
    if compare:
        plan = dict(plan)
        if isinstance(compare, str):
            cur_period_spec = "this_month"
            prev_period_spec = "last_month_to_date" if compare == "mom" else "last_year_same_month"
            plan["time_macro"] = cur_period_spec
            plan.pop("date_range", None)
        elif isinstance(compare, dict):
            cur_period_spec = compare["current"]
            prev_period_spec = compare["previous"]
            if isinstance(cur_period_spec, list):
                plan["date_range"] = cur_period_spec
                plan.pop("time_macro", None)
            else:
                plan["time_macro"] = cur_period_spec
                plan.pop("date_range", None)
    try:
        sql, params, ds = compile_sql(plan, allowed_regions)
    except PermissionError as e:
        return {"ok": False, "error": f"权限不足: {e}"}
    ok, err = explain_check(sql, params, ds)
    if not ok:
        return {"ok": False, "error": f"EXPLAIN 护栏拦截: {err}"}
    try:
        result = execute_readonly(sql, params, ds)
    except Exception as e:  # noqa: BLE001
        return {"ok": False, "error": f"执行失败: {e}"}
    result.update({"ok": True, "sql": sql, "params": params, "sem_ver": semantic_version()})
    try:
        result["stats"] = _stats_summary(result.get("columns", []), result.get("rows", []))
        result["artifact_ref"] = save_result(result, sid)
    except Exception:  # noqa: BLE001
        pass
    if compare and prev_period_spec is not None:
        prev_plan = dict(plan)
        prev_plan.pop("compare", None)
        if isinstance(prev_period_spec, list):
            prev_plan["date_range"] = prev_period_spec
            prev_plan.pop("time_macro", None)
        else:
            prev_plan["time_macro"] = prev_period_spec
            prev_plan.pop("date_range", None)
        prev = run_plan(json.dumps(prev_plan, ensure_ascii=False), allowed_regions=allowed_regions, sid=sid)
        if prev.get("ok"):
            result["compare"] = _build_compare(compare, result, prev, plan, cur_period_spec, prev_period_spec)
        else:
            cname = compare if isinstance(compare, str) else "custom"
            result["compare"] = {"type": cname, "error": prev.get("error", "对比期查询失败")}
    return result


def _resolve_period_range(spec) -> list[str]:
    if isinstance(spec, list):
        return [str(spec[0]), str(spec[1])]
    if isinstance(spec, str):
        rng = _expand_time_macro(spec)
        return list(rng) if rng else []
    return []


def _build_compare(compare_spec, cur: dict, prev: dict, plan: dict | None = None,
                   cur_period_spec="this_month", prev_period_spec="last_month_to_date") -> dict:
    """两期结果按维度键对齐并计算增幅（支持单/多指标及自定义双期对比）。"""
    cols = cur.get("columns") or []
    m_cnt = (len(_extract_metrics(plan)) + len(_extract_custom_metrics(plan))) if plan else 1
    dims = cols[m_cnt:]
    cur_map = {tuple(r[m_cnt:]): r[0] for r in cur.get("rows", [])}
    prev_map = {tuple(r[m_cnt:]): r[0] for r in prev.get("rows", [])}
    keys = list(dict.fromkeys(list(cur_map) + list(prev_map)))
    rows = []
    for k in keys:
        c = cur_map.get(k)
        p = prev_map.get(k)
        growth = round((c - p) / p * 100, 1) if (c is not None and p) else None
        rows.append(list(k) + [c, p, growth])
    if isinstance(compare_spec, str):
        ctype = compare_spec
        label = "上月同天数" if compare_spec == "mom" else "去年同月同天数"
        note = f"同期对齐口径：本月至今 vs {label}；growth_pct=(本期-上期)/上期×100，上期为 0/缺失时为 null"
    else:
        ctype = "custom"
        label = str((compare_spec or {}).get("label") or "自定义双期对比")
        note = f"{label}；growth_pct=(本期-上期)/上期×100，上期为 0/缺失时为 null"
    return {
        "type": ctype,
        "periods": {
            "current": _resolve_period_range(cur_period_spec),
            "previous": _resolve_period_range(prev_period_spec),
        },
        "columns": list(dims) + ["current", "previous", "growth_pct"],
        "rows": rows,
        "note": note,
    }


# ---------------- 可追溯：artifact 落库 ----------------

# ---------------- 统计摘要 + 完整结果 artifact ----------------
def _stats_summary(columns: list, rows: list) -> dict:
    """代码计算统计摘要：最高/最低/总量/行数/是否截断。数字来自 SQL 结果，非 LLM 生成。"""
    if not rows or not columns:
        return {"row_count": len(rows), "truncated": False}
    num_idx = [i for i, r in enumerate(rows[0]) if isinstance(r, (int, float)) and not isinstance(r, bool)]
    if not num_idx:
        return {"row_count": len(rows), "truncated": len(rows) >= 1000}
    mi = num_idx[-1] if len(num_idx) > 1 else num_idx[0]
    vals = [(r[mi], r) for r in rows if isinstance(r[mi], (int, float))]
    if not vals:
        return {"row_count": len(rows), "truncated": len(rows) >= 1000}
    hi = max(vals, key=lambda x: x[0])
    lo = min(vals, key=lambda x: x[0])
    return {
        "metric_col": columns[mi],
        "max": {"value": hi[0], "row": list(hi[1])},
        "min": {"value": lo[0], "row": list(lo[1])},
        "total": round(sum(v for v, _ in vals), 2),
        "row_count": len(rows),
        "truncated": len(rows) >= 1000,
    }


def save_result(result: dict, sid: str = "") -> str:
    """完整查询结果落 result_store 表，返回 ref（供追问复用，不重查库）。"""
    ref = str(uuid.uuid4())
    with _db("agent_pipeline") as c, c.cursor() as cur:
        cur.execute(
            "CREATE TABLE IF NOT EXISTS result_store ("
            "id INT AUTO_INCREMENT PRIMARY KEY, ref VARCHAR(64) NOT NULL UNIQUE, "
            "sid VARCHAR(64), result_json MEDIUMTEXT, row_count INT, "
            "created_at DATETIME DEFAULT CURRENT_TIMESTAMP, INDEX idx_ref (ref))"
        )
        cur.execute(
            "INSERT INTO result_store (ref, sid, result_json, row_count) VALUES (%s,%s,%s,%s)",
            (ref, sid, json.dumps(result, ensure_ascii=False), result.get("row_count", 0)),
        )
    return ref


def load_result(ref: str) -> dict:
    """按 ref 取回完整结果（追问复用，不重查库）。"""
    with _db("agent_pipeline") as c, c.cursor() as cur:
        cur.execute("SELECT result_json FROM result_store WHERE ref=%s", (ref,))
        row = cur.fetchone()
    if not row:
        return {"ok": False, "error": f"artifact 不存在: {ref}"}
    try:
        return json.loads(row[0])
    except Exception as e:  # noqa: BLE001
        return {"ok": False, "error": f"artifact 解析失败: {e}"}


def save_artifact(plan: dict, sql: str, params: list, result: dict, sid: str) -> str:
    """执行快照落 trace_artifact 表，返回 ref（UUID）。"""
    ref = str(uuid.uuid4())
    with _db("agent_pipeline") as c, c.cursor() as cur:
        cur.execute(
            "CREATE TABLE IF NOT EXISTS trace_artifact ("
            "id INT AUTO_INCREMENT PRIMARY KEY, ref VARCHAR(64) NOT NULL UNIQUE, "
            "sid VARCHAR(64), plan_json TEXT, sql_text TEXT, params_json TEXT, "
            "result_hash VARCHAR(64), row_count INT, sem_ver VARCHAR(32), "
            "created_at DATETIME DEFAULT CURRENT_TIMESTAMP)",
        )
        import hashlib
        rh = hashlib.sha256(json.dumps(result.get("rows", []), ensure_ascii=False).encode()).hexdigest()[:32]
        cur.execute(
            "INSERT INTO trace_artifact (ref, sid, plan_json, sql_text, params_json, result_hash, row_count, sem_ver) "
            "VALUES (%s,%s,%s,%s,%s,%s,%s,%s)",
            (ref, sid, json.dumps(plan, ensure_ascii=False), sql,
             json.dumps(params, ensure_ascii=False), rh, result.get("row_count", 0), semantic_version()),
        )
    return ref


def query_lineage(ref: str) -> dict:
    """按 ref 反查血缘：SQL 全文/参数/结果 hash/语义层版本/执行时刻。"""
    with _db("agent_pipeline") as c, c.cursor(pymysql.cursors.DictCursor) as cur:
        cur.execute("SELECT * FROM trace_artifact WHERE ref=%s", (ref,))
        row = cur.fetchone()
    return dict(row) if row else {}


# ---------------- 探索：查表结构（information_schema） ----------------

def _load_allowed_dbs() -> tuple[str, ...]:
    env_dbs = os.environ.get("ALLOWED_DATABASES", "").strip()
    if env_dbs:
        return tuple(d.strip() for d in env_dbs.split(",") if d.strip())
    return ("bom_system", "mdm_platform", "sap_mock")


ALLOWED_DATABASES = _load_allowed_dbs()


def explore_schema(database: str = "", table: str = "") -> dict:
    """查看演示库的表结构：表清单/列名/类型/行数。

    database 为空返回三个库的表清单（含行数）；指定库返回该库各表的列定义；
    再指定 table 返回单表列定义。
    """
    if database and database not in ALLOWED_DATABASES:
        return {"ok": False, "error": f"库不在白名单: {database}，可选: {list(ALLOWED_DATABASES)}"}
    try:
        with _db("information_schema") as c:
            if not database:
                with c.cursor() as cur:
                    cur.execute(
                        "SELECT table_schema, table_name, table_rows FROM tables "
                        "WHERE table_schema IN (%s,%s,%s) ORDER BY table_schema, table_name",
                        ALLOWED_DATABASES,
                    )
                    tables = [{"db": r[0], "table": r[1], "approx_rows": int(r[2] or 0)} for r in cur.fetchall()]
                return {"ok": True, "databases": list(ALLOWED_DATABASES), "tables": tables}
            if not table:
                with c.cursor() as cur:
                    cur.execute(
                        "SELECT table_name, column_name, column_type FROM columns "
                        "WHERE table_schema=%s ORDER BY table_name, ordinal_position",
                        (database,),
                    )
                    cols = cur.fetchall()
                by_table: dict = {}
                for r in cols:
                    by_table.setdefault(r[0], []).append({"column": r[1], "type": r[2]})
                return {"ok": True, "database": database, "tables": by_table}
            with c.cursor() as cur:
                cur.execute(
                    "SELECT column_name, column_type FROM columns "
                    "WHERE table_schema=%s AND table_name=%s ORDER BY ordinal_position",
                    (database, table),
                )
                rows = cur.fetchall()
            if not rows:
                return {"ok": False, "error": f"表不存在: {database}.{table}"}
            return {"ok": True, "database": database, "table": table,
                    "columns": [{"column": r[0], "type": r[1]} for r in rows]}
    except Exception as e:  # noqa: BLE001
        return {"ok": False, "error": f"探索失败: {e}"}


# ---------------- 受控自由查询（LLM 写 SQL + 代码守门） ----------------

_FORBIDDEN_SQL = re.compile(
    r"\b(insert|update|delete|drop|alter|create|truncate|grant|revoke|lock|call|load_file|outfile)\b",
    re.I,
)


def free_query(sql: str, params: list | None = None,
              allowed_regions: list[str] | None = None, sid: str = "") -> dict:
    """长尾查询兜底：LLM 直接生成 SQL，代码守门后执行。

    守门规则：
    - 只允许单条 SELECT（禁止任何写操作/多语句）
    - 表必须在三个演示库白名单内（FROM/JOIN 必须带库名前缀）
    - 强制 LIMIT（无 LIMIT 自动加 1000，上限 10000）
    - EXPLAIN 护栏（扫描行数超阈值拦截）
    """
    if allowed_regions is not None:
        return {"ok": False,
                "error": "权限不足：当前用户受区域权限限制，free_query 已禁用。请使用 query_data（语义层查询，区域权限自动下推到 WHERE）"}
    params = params or []
    sql = (sql or "").strip().rstrip(";")
    if not sql:
        return {"ok": False, "error": "SQL 为空"}
    if ";" in sql:
        return {"ok": False, "error": "禁止多语句"}
    if not re.match(r"^SELECT\b", sql, re.I):
        return {"ok": False, "error": "仅允许 SELECT 查询"}
    if _FORBIDDEN_SQL.search(sql):
        return {"ok": False, "error": "SQL 含禁止的关键字"}
    refs = re.findall(r"(?:from|join)\s+([a-z_]+\.[a-z_0-9]+)", sql, re.I)
    if not refs:
        return {"ok": False, "error": "表引用必须带库名前缀，如 sap_mock.sap_sales_orders"}
    for ref in refs:
        db = ref.split(".")[0]
        if db not in ALLOWED_DATABASES:
            return {"ok": False, "error": f"库不在白名单: {db}，可选: {list(ALLOWED_DATABASES)}"}
    if not re.search(r"\blimit\s+\d+", sql, re.I):
        sql += " LIMIT 1000"
    else:
        m = re.search(r"\blimit\s+(\d+)", sql, re.I)
        if int(m.group(1)) > MAX_ROWS:
            sql = sql[:m.start()] + f"LIMIT {MAX_ROWS}"
    try:
        with _db(_default_db_for()) as c, c.cursor() as cur:
            cur.execute("EXPLAIN " + sql, params if params else None)
            plan = cur.fetchall()
        total = sum(int(r[9] or 0) for r in plan)
        if total > EXPLAIN_MAX_ROWS:
            return {"ok": False, "error": f"EXPLAIN 护栏拦截：预估扫描 {total} 行超阈值，请加过滤条件"}
    except Exception as e:  # noqa: BLE001
        return {"ok": False, "error": f"EXPLAIN 失败: {e}"}
    try:
        result = execute_readonly(sql, params, "free")
    except Exception as e:  # noqa: BLE001
        return {"ok": False, "error": f"执行失败: {e}"}
    result.update({"ok": True, "sql": sql, "params": params, "sem_ver": semantic_version()})
    try:
        result["stats"] = _stats_summary(result.get("columns", []), result.get("rows", []))
        result["artifact_ref"] = save_result(result, sid)
    except Exception:  # noqa: BLE001
        pass
    return result


# ---------------- 表统计速查 ----------------

_TABLE_STATS_MAX_COLS = 20


def table_stats(database: str, table: str) -> dict:
    """表统计速查：行数、时间范围、维度基数，辅助口径判断。

    返回 {ok, database, table, row_count, time_range: {min, max}, cardinality: {列名: 去重数}}
    自动识别日期/时间类型列取时间范围；对低基数文本列（去重数<=50）统计基数。
    """
    if database not in ALLOWED_DATABASES:
        return {"ok": False, "error": f"库不在白名单: {database}，可选: {list(ALLOWED_DATABASES)}"}
    try:
        with _db("information_schema") as c:
            with c.cursor() as cur:
                cur.execute(
                    "SELECT column_name, data_type FROM columns "
                    "WHERE table_schema=%s AND table_name=%s ORDER BY ordinal_position",
                    (database, table),
                )
                cols = cur.fetchall()
        if not cols:
            return {"ok": False, "error": f"表不存在: {database}.{table}"}
        col_names = [r[0] for r in cols]
        date_cols = [r[0] for r in cols if r[1] in ("date", "datetime", "timestamp")]
        text_cols = [r[0] for r in cols if r[1] in ("char", "varchar")][:_TABLE_STATS_MAX_COLS]

        with _db(database) as c, c.cursor() as cur:
            cur.execute(f"SELECT COUNT(*) FROM `{database}`.`{table}`")
            row_count = cur.fetchone()[0]

            time_range = None
            if date_cols:
                dc = date_cols[0]
                cur.execute(
                    f"SELECT MIN(`{dc}`), MAX(`{dc}`) FROM `{database}`.`{table}`"
                )
                mn, mx = cur.fetchone()
                if mn is not None:
                    time_range = {"column": dc,
                                  "min": mn.isoformat() if hasattr(mn, "isoformat") else str(mn),
                                  "max": mx.isoformat() if hasattr(mx, "isoformat") else str(mx)}

            cardinality = {}
            for tc in text_cols:
                cur.execute(
                    f"SELECT COUNT(DISTINCT `{tc}`) FROM `{database}`.`{table}`"
                )
                n = cur.fetchone()[0]
                if n <= 50:
                    cardinality[tc] = n

        return {"ok": True, "database": database, "table": table,
                "row_count": row_count, "time_range": time_range,
                "cardinality": cardinality}
    except Exception as e:  # noqa: BLE001
        return {"ok": False, "error": f"统计失败: {e}"}
