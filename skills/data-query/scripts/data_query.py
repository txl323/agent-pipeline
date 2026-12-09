"""data-query 技能实现：通过数据查询服务（datasvc）访问业务库，并支持 artifact_ref 复用检视。
Agent 不直连数据库：SQL 编译、守门校验、执行全部是数据服务内部的实现细节。
区域权限：由 agent 运行时通过内部 _ctx 参数注入（不在 LLM 工具 schema 中，
LLM 无法伪造），经请求体 user_regions 字段传给数据服务。
"""
from __future__ import annotations
import json
import os
_DATASVC = os.environ.get("DATASVC_URL", "http://127.0.0.1:8005")


_HTTP_CLIENT = None


def _get_http_client():
    global _HTTP_CLIENT
    if _HTTP_CLIENT is None:
        import httpx
        _HTTP_CLIENT = httpx.Client(
            limits=httpx.Limits(max_connections=20, max_keepalive_connections=10),
        )
    return _HTTP_CLIENT


def _internal_headers() -> dict[str, str]:
    tok = os.environ.get("INTERNAL_API_TOKEN", "").strip()
    return {"X-Internal-Token": tok} if tok else {}


def _post(path: str, payload: dict, timeout: float = 30.0) -> dict:
    resp = _get_http_client().post(f"{_DATASVC}{path}", json=payload, headers=_internal_headers(), timeout=timeout)
    resp.raise_for_status()
    return resp.json()


def _get(path: str, params: dict, timeout: float = 30.0) -> dict:
    resp = _get_http_client().get(f"{_DATASVC}{path}", params=params, headers=_internal_headers(), timeout=timeout)
    resp.raise_for_status()
    return resp.json()


def _ctx_fields(ctx: dict | None) -> dict:
    """内部上下文 -> 请求体附加字段（区域权限由服务端注入，绝不来自 LLM 参数）。"""
    if ctx and ctx.get("user_regions"):
        return {"user_regions": ctx["user_regions"], "sid": ctx.get("sid", "")}
    return {"sid": (ctx or {}).get("sid", "")}


def query_data(plan_json: str, draw: bool = True, chart_type: str = "auto", _ctx: dict | None = None) -> dict:
    """受控数据查询：Plan JSON -> 语义层校验 -> SQL 编译（区域权限下推 WHERE）-> 只读执行。"""
    try:
        return _post("/q/plan", {"plan_json": plan_json, "draw": draw, "chart_type": chart_type,
                                 **_ctx_fields(_ctx)})
    except Exception as e:  # noqa: BLE001
        return {"ok": False, "error": f"数据服务调用失败: {e}"}


def explore_schema(database: str = "", table: str = "") -> dict:
    """探索数据结构：查看三个业务库有哪些表、字段、行数。"""
    try:
        return _get("/q/schema", {"database": database, "table": table})
    except Exception as e:  # noqa: BLE001
        return {"ok": False, "error": f"数据服务调用失败: {e}"}


def free_query(sql: str, params_json: str = "[]", draw: bool = True, chart_type: str = "auto", _ctx: dict | None = None) -> dict:
    """受控自由查询：SELECT SQL 经五重守门后执行。受限用户（区域权限）被数据服务直接拒绝。"""
    try:
        params = json.loads(params_json) if params_json else []
    except json.JSONDecodeError:
        params = []
    try:
        return _post("/q/sql", {"sql": sql, "params_json": json.dumps(params, ensure_ascii=False),
                                 "draw": draw, "chart_type": chart_type,
                                 **_ctx_fields(_ctx)})
    except Exception as e:  # noqa: BLE001
        return {"ok": False, "error": f"数据服务调用失败: {e}"}


def table_stats(database: str, table: str) -> dict:
    """表统计速查：行数、时间范围、维度基数。"""
    try:
        return _post("/q/stats", {"database": database, "table": table})
    except Exception as e:  # noqa: BLE001
        return {"ok": False, "error": f"数据服务调用失败: {e}"}


def inspect_result(artifact_ref: str, offset: int = 0, limit: int = 20,
                   filter_col: str = "", filter_val: str = "",
                   _ctx: dict | None = None) -> dict:
    """按 artifact_ref 复用已有查询结果（分页/按列筛选，不重查数据库）。"""
    ref = (artifact_ref or "").strip()
    if not ref:
        return {"ok": False, "error": "artifact_ref 不能为空"}
    cached = ((_ctx or {}).get("artifact_results") or {}).get(ref)
    if cached is not None:
        data = cached
    else:
        try:
            data = _get(f"/q/artifact/{ref}", {})
        except Exception as e:  # noqa: BLE001
            return {"ok": False, "error": f"读取 artifact 失败: {e}"}
    if not isinstance(data, dict) or data.get("ok") is False:
        return {"ok": False, "error": (data or {}).get("error", f"artifact 不存在: {ref}")}

    cols = list(data.get("columns") or [])
    rows = list(data.get("rows") or [])
    if filter_col:
        if filter_col not in cols:
            return {"ok": False, "error": f"列 {filter_col} 不存在，可选列: {cols}"}
        ci = cols.index(filter_col)
        fv = str(filter_val or "").lower()
        rows = [r for r in rows if ci < len(r) and fv in str(r[ci] if r[ci] is not None else "").lower()]

    offset = max(0, int(offset or 0))
    limit = max(1, min(int(limit or 20), 100))
    sliced = rows[offset:offset + limit]
    return {
        "ok": True,
        "artifact_ref": ref,
        "columns": cols,
        "rows": sliced,
        "matched_count": len(rows),
        "offset": offset,
        "limit": limit,
        "row_count": len(sliced),
    }
