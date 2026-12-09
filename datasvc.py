"""数据查询服务：把 nlsql 的查询能力包成 HTTP API。
- FastAPI，监听 127.0.0.1:8005
- Agent 不再直连数据库，通过本服务查询；SQL 编译与守门是服务内部实现细节
- 端点：POST /q/plan（Plan JSON 查询）、POST /q/sql（受控自由查询）、
        GET /q/schema（结构探索）、POST /q/stats（表统计）
- 区域权限：调用方（server.py）通过请求头 X-User-Regions 注入（逗号分隔区域列表，
  缺省头表示不受限）。权限由服务端注入，绝不从 LLM 参数传入。
  受限用户：query_data 编译时下推 WHERE region IN (...)；free_query 直接禁用。
"""
from __future__ import annotations
import hmac
import json
import logging
import os
import threading
import time
import uuid
from contextlib import asynccontextmanager
import pymysql
from dotenv import load_dotenv
from fastapi import FastAPI, Request
import db_pool
from pydantic import BaseModel
import nlsql
load_dotenv()
try:
    import runtime_config
    runtime_config.load_into_env()
except Exception:
    pass
_log = logging.getLogger("datasvc")
_SYNC_STOP_EVENT = threading.Event()


@asynccontextmanager
async def _lifespan(_app: FastAPI):
    _startup_sync_semantic()
    _start_periodic_sync_thread()
    try:
        yield
    finally:
        _SYNC_STOP_EVENT.set()
        db_pool.close_all_pools()


app = FastAPI(title="Data Query Service", lifespan=_lifespan)
_SYNC_LOCK = threading.Lock()


@app.middleware("http")
async def _request_id_middleware(request: Request, call_next):
    from fastapi.responses import JSONResponse
    rid = (request.headers.get("X-Request-ID") or "").strip() or uuid.uuid4().hex[:12]
    request.state.request_id = rid
    expected_tok = os.environ.get("INTERNAL_API_TOKEN", "").strip()
    if expected_tok and request.url.path != "/healthz":
        got = (request.headers.get("X-Internal-Token") or "").strip()
        if not hmac.compare_digest(got, expected_tok):
            return JSONResponse({"ok": False, "error": "forbidden: invalid internal token"}, status_code=403, headers={"X-Request-ID": rid})
    response = await call_next(request)
    response.headers["X-Request-ID"] = rid
    return response


class PlanReq(BaseModel):
    plan_json: str
    draw: bool = True
    chart_type: str = "auto"
    sid: str = ""
    user_regions: list[str] | None = None  # 区域权限（服务端注入，None 不受限）


class SqlReq(BaseModel):
    sql: str
    params_json: str = "[]"
    draw: bool = True
    chart_type: str = "auto"
    sid: str = ""
    user_regions: list[str] | None = None  # 区域权限（服务端注入，None 不受限）


class StatsReq(BaseModel):
    database: str
    table: str


@app.post("/q/plan")
def q_plan(req: PlanReq) -> dict:
    """语义层查询：Plan JSON -> 校验 -> SQL 编译（区域权限下推 WHERE）-> 只读执行。"""
    result = nlsql.run_plan(req.plan_json, allowed_regions=req.user_regions, sid=req.sid)
    if isinstance(result, dict):
        result["draw"] = req.draw
        result["chart_type"] = req.chart_type if req.chart_type in ("bar", "barh", "pie", "line", "dual", "scatter", "stacked") else "auto"
        # 时间维度强制折线图：趋势类查询（order_date/order_month）无论 LLM 传何图型一律 line；
        # 豁免：dual（双轴）与多子图场景由 chart 技能轻量 spec 决定，不强制覆盖
        try:
            _pj = json.loads(req.plan_json) if isinstance(req.plan_json, str) else req.plan_json
            if (isinstance(_pj, dict)
                    and any(d in (_pj.get("dimensions") or []) for d in ("order_date", "order_week", "order_month"))
                    and result.get("chart_type") == "auto"):
                result["chart_type"] = "line"
        except Exception:  # noqa: BLE001
            pass
        # artifact_ref：查询结果引用，供 chart 技能取数（轻量 spec 的输入）
        result.setdefault("artifact_ref", f"plan:{req.sid}:{int(time.time() * 1000) % 100000}")
    return result


@app.post("/q/sql")
def q_sql(req: SqlReq) -> dict:
    """受控自由查询：SELECT SQL 经五重守门后执行。受限用户（user_regions 非空）直接禁用。"""
    import json as _json
    try:
        params = _json.loads(req.params_json) if req.params_json else []
    except _json.JSONDecodeError:
        params = []
    result = nlsql.free_query(req.sql, params, allowed_regions=req.user_regions, sid=req.sid)
    if isinstance(result, dict):
        result["draw"] = req.draw
        result["chart_type"] = req.chart_type if req.chart_type in ("bar", "barh", "pie", "line", "dual", "scatter", "stacked") else "auto"
        # artifact_ref：查询结果引用，供 chart 技能取数
        result.setdefault("artifact_ref", f"sql:{req.sid}:{int(time.time() * 1000) % 100000}")
    return result


@app.get("/q/schema")
def q_schema(database: str = "", table: str = "") -> dict:
    """结构探索：三库表清单/列定义。"""
    return nlsql.explore_schema(database, table)


@app.post("/q/stats")
def q_stats(req: StatsReq) -> dict:
    """表统计速查：行数/时间范围/维度基数。"""
    return nlsql.table_stats(req.database, req.table)


@app.get("/q/artifact/{ref}")
def q_artifact(ref: str) -> dict:
    """按 artifact_ref 读取已保存的完整查询结果（追问/导出复用，不重查业务库）。"""
    return nlsql.load_result(ref)


@app.get("/q/semantic/labels")
def q_semantic_labels() -> dict:
    """返回语义层版本、展示标签与动态推荐问法（供网关、Agent、图表技能按 API 读取，彻底解耦本地文件）。"""
    return {
        "version": nlsql.semantic_version(),
        "labels": nlsql.semantic_labels(),
        "starters": nlsql.semantic_starters(),
    }


@app.get("/q/semantic/plan-schema")
def q_semantic_plan_schema() -> dict:
    """实时返回最新的 plan_schema.md 内容与语义层版本（供双机部署下的 Agent 通过 API 热拉取）。"""
    import sync_semantic
    sem = nlsql.load_semantic()
    return {
        "version": str(sem.get("version") or nlsql.semantic_version()),
        "content": sync_semantic.generate_plan_schema(sem),
    }


@app.get("/q/semantic/status")
def q_semantic_status() -> dict:
    """返回语义层版本、同步模式（db/api）、待审提案与审计记录。"""
    import sync_semantic
    return sync_semantic.get_semantic_status()


@app.post("/q/runtime-config")
def q_runtime_config(patch: dict) -> dict:
    """接收网关同步的运行时配置（如 SCHEMA_SYNC_MODE / METADATA_API_URL / DATA_ANCHOR_DATE）。"""
    import runtime_config
    filtered = {k: v for k, v in (patch or {}).items() if k in runtime_config.DATASVC_SYNC_KEYS}
    res = runtime_config.validate_and_apply(filtered, persist=False)
    nlsql._ANCHOR_CACHE = None
    return {"ok": True, "updated": res["updated"]}


@app.post("/q/semantic/sync")
def q_semantic_sync(use_llm: bool = False) -> dict:
    """触发一次只读库表结构检测（单飞锁防并发冲突，按 SCHEMA_SYNC_MODE 走 DB 或元数据 API）。"""
    if not _SYNC_LOCK.acquire(blocking=False):
        return {"ok": False, "busy": True, "error": "库表变更检测正在进行中，请稍后再试"}
    try:
        import sync_semantic
        return sync_semantic.run_sync_check(use_llm=use_llm)
    finally:
        _SYNC_LOCK.release()


@app.get("/healthz")
def healthz() -> dict:
    """健康检查：验证数据库连通。"""
    try:
        with nlsql._db("information_schema") as c, c.cursor() as cur:
            cur.execute("SELECT 1")
        return {"ok": True, "service": "datasvc"}
    except Exception as e:  # noqa: BLE001
        return {"ok": False, "error": str(e)}


def _startup_sync_semantic() -> None:
    """启动时自动根据 semantic_v1.yaml 刷新 plan_schema.md，并运行 sync_semantic --no-llm 感知库结构变更。"""
    try:
        import sync_semantic
        sync_semantic._regen_plan_schema(nlsql.load_semantic())
        _log.info("plan_schema.md synced from semantic_v1.yaml")
    except Exception as e:  # noqa: BLE001
        _log.warning("plan_schema sync skipped: %s", e)
    import subprocess
    import sys
    here = os.path.dirname(os.path.abspath(__file__))
    try:
        r = subprocess.run(
            [sys.executable, os.path.join(here, "sync_semantic.py"), "--no-llm"],
            cwd=here, capture_output=True, text=True, timeout=120,
        )
        out = (r.stdout or "").strip()
        err = (r.stderr or "").strip()
        _log.info("sync_semantic rc=%s %s", r.returncode, out)
        if err:
            _log.warning("sync_semantic stderr: %s", err[:500])
    except Exception as e:  # noqa: BLE001
        _log.warning("sync_semantic skipped: %s", e)


def _start_periodic_sync_thread() -> None:
    """按 SCHEMA_SYNC_INTERVAL_HOURS 启动后台定时只读扫库（默认 0 关闭；生产可设如 6 小时自动感知 SAP/BOM 变更）。"""
    try:
        hours = float(os.environ.get("SCHEMA_SYNC_INTERVAL_HOURS", "0") or "0")
    except ValueError:
        hours = 0.0
    if hours <= 0:
        return
    interval_s = max(60.0, hours * 3600.0)
    _SYNC_STOP_EVENT.clear()

    def _loop() -> None:
        _log.info("periodic schema sync enabled: every %.2f hours", hours)
        while not _SYNC_STOP_EVENT.wait(interval_s):
            try:
                import sync_semantic
                res = sync_semantic.run_sync_check(use_llm=False)
                _log.info("periodic sync_semantic result: ok=%s status=%s msg=%s",
                          res.get("ok"), res.get("status"), res.get("message") or res.get("error"))
            except Exception as e:  # noqa: BLE001
                _log.warning("periodic sync_semantic error: %s", e)

    t = threading.Thread(target=_loop, name="datasvc-schema-sync", daemon=True)
    t.start()


if __name__ == "__main__":
    import logging_setup
    import uvicorn
    logging_setup.setup_logging("datasvc")
    uvicorn.run(app, host="127.0.0.1", port=int(os.environ.get("DATASVC_PORT", "8005")))
