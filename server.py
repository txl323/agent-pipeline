"""Web 服务层：多轮对话 + 真流式 SSE + MySQL 会话持久化。

- 会话存储：MySQL agent_pipeline 库（sessions + messages 两表）
- 接口与 JSON 文件版完全一致，前端零改动
- 连接管理：每请求短连接（pymysql），失败自动重连一次
"""

from __future__ import annotations

import asyncio
from contextlib import asynccontextmanager
import hashlib
import hmac
import logging
import json
import os
import secrets
import time
import uuid

import pymysql
from dotenv import load_dotenv
from fastapi import Depends, FastAPI, File, Header, HTTPException, Request, UploadFile
from fastapi.responses import FileResponse, StreamingResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel, Field

from agent_lg import SYSTEM_PROMPT, run_agent_stream, list_state_history

load_dotenv()

_log = logging.getLogger("server")


@asynccontextmanager
async def _lifespan(_app: FastAPI):
    init_tables()
    yield


app = FastAPI(title="Agent Pipeline", lifespan=_lifespan)

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
app.mount("/vendor", StaticFiles(directory=os.path.join(BASE_DIR, "web", "vendor")), name="vendor")
MAX_SESSIONS = 50


# ---------------- 简单登录系统 ----------------
# 账号从环境变量读取（.env）：AUTH_USER + AUTH_PASS_HASH（agent-lg:密码 的 SHA256，不存明文）
_AUTH_USER = os.environ.get("AUTH_USER", "")
_AUTH_PASS_HASH = os.environ.get("AUTH_PASS_HASH", "")
_AUTH_USER_REGIONS_RAW = os.environ.get("AUTH_USER_REGIONS", "").strip()
_SERVER_DEFAULT_REGIONS: list[str] | None = (
    [r.strip() for r in _AUTH_USER_REGIONS_RAW.split(",") if r.strip()]
    if _AUTH_USER_REGIONS_RAW else None
)
_TOKENS: dict[str, dict] = {}
_TOKEN_TTL = 24 * 3600


def _require_auth(authorization: str = Header(default="")) -> dict:
    """校验 Bearer token 并返回服务端身份上下文（含绑定区域权限）。"""
    if not (_AUTH_USER and _AUTH_PASS_HASH):
        return {"token": "", "user": "dev", "auth_enabled": False, "regions": _SERVER_DEFAULT_REGIONS}
    if not authorization.startswith("Bearer "):
        raise HTTPException(401, "未登录或登录已过期")
    token = authorization[7:]
    entry = _TOKENS.get(token)
    if entry is None or entry.get("expire", 0) < time.time():
        _TOKENS.pop(token, None)
        raise HTTPException(401, "未登录或登录已过期")
    return {"token": token, "user": entry.get("user", ""), "auth_enabled": True, "regions": entry.get("regions")}


def _resolve_regions(auth_ctx: dict, req_regions: list[str] | None) -> list[str] | None:
    """开启鉴权时强制使用服务端绑定区域权限（绝不信任前端传入）；开发模式允许按需模拟。"""
    if auth_ctx.get("auth_enabled"):
        return auth_ctx.get("regions")
    return req_regions if req_regions is not None else auth_ctx.get("regions")


class LoginRequest(BaseModel):
    username: str = ""
    password: str = ""


_LOGIN_FAILS: dict[str, list[float]] = {}
_LOGIN_WINDOW_S = 300
_LOGIN_MAX_FAILS = 10


def _check_login_rate(client_ip: str) -> None:
    now = time.time()
    recent = [t for t in _LOGIN_FAILS.get(client_ip, []) if now - t < _LOGIN_WINDOW_S]
    _LOGIN_FAILS[client_ip] = recent
    if len(recent) >= _LOGIN_MAX_FAILS:
        raise HTTPException(429, "登录尝试过于频繁，请 5 分钟后再试")


@app.post("/api/login")
def login(req: LoginRequest, request: Request) -> dict:
    if not (_AUTH_USER and _AUTH_PASS_HASH):
        return {"ok": True, "token": "", "expires_in": 0}
    client_ip = (request.client.host if request.client else "unknown")
    _check_login_rate(client_ip)
    pass_hash = hashlib.sha256(("agent-lg:" + req.password).encode()).hexdigest()
    ok_user = hmac.compare_digest(req.username, _AUTH_USER)
    ok_pass = hmac.compare_digest(pass_hash, _AUTH_PASS_HASH)
    if not (ok_user and ok_pass):
        _LOGIN_FAILS.setdefault(client_ip, []).append(time.time())
        raise HTTPException(401, "用户名或密码错误")
    _LOGIN_FAILS.pop(client_ip, None)
    token = secrets.token_hex(16)
    _TOKENS[token] = {
        "expire": time.time() + _TOKEN_TTL,
        "user": req.username,
        "regions": _SERVER_DEFAULT_REGIONS,
    }
    return {"ok": True, "token": token, "expires_in": _TOKEN_TTL}


class ChatRequest(BaseModel):
    session_id: str = ""
    message: str = Field(..., min_length=1)
    mode: str = "standard"  # off / standard / deep
    user_regions: list[str] | None = None  # 区域权限（服务端注入，None 不受限）
    auto_approve_readonly: bool = False  # 只读免确认开关（前端切换，开启时确认门直接放行）
    attachments: list[dict] = Field(default_factory=list)  # 已上传附件列表


class ConfirmRequest(BaseModel):
    confirm_id: str
    approved: bool


# ---------------- MySQL 访问层 ----------------

def _db() -> pymysql.connections.Connection:
    return pymysql.connect(
        host=os.environ["DB_HOST"],
        port=int(os.environ["DB_PORT"]),
        user=os.environ["DB_USER"],
        password=os.environ["DB_PASSWORD"],
        database=os.environ["DB_NAME"],
        charset="utf8mb4",
        autocommit=True,
    )


def db_execute(fn):
    """执行数据库操作，断线自动重试一次。"""
    last_err = None
    for _ in range(2):
        conn = None
        try:
            conn = _db()
            return fn(conn)
        except pymysql.err.OperationalError as e:
            last_err = e
            continue
        finally:
            if conn:
                conn.close()
    raise last_err  # type: ignore[misc]


def create_session() -> str:
    sid = uuid.uuid4().hex[:12]
    now = time.time()
    def op(conn):
        with conn.cursor() as cur:
            cur.execute(
                "INSERT INTO sessions (sid, title, created_at, updated_at) VALUES (%s, %s, %s, %s)",
                (sid, "", now, now),
            )
    db_execute(op)
    return sid


def load_session(sid: str) -> dict | None:
    def op(conn):
        with conn.cursor(pymysql.cursors.DictCursor) as cur:
            cur.execute("SELECT sid, title, created_at, updated_at FROM sessions WHERE sid=%s", (sid,))
            row = cur.fetchone()
            if not row:
                return None
            cur.execute(
                "SELECT role, content FROM messages WHERE sid=%s ORDER BY id ASC", (sid,))
            # 只保留有内容的 user/assistant 消息：
            # tool 消息与空 assistant（tool_calls 中间态）缺少 tool_call_id，
            # 回传 API 会 422，且对后续对话无上下文价值
            row["messages"] = [
                {"role": m["role"], "content": m["content"] or ""}
                for m in cur.fetchall()
                if m["role"] in ("user", "assistant") and (m["content"] or "").strip()
            ]
            return row
    return db_execute(op)


def init_tables() -> None:
    """自动初始化服务端核心表（新环境免手工建表）。"""
    def op(conn):
        with conn.cursor() as cur:
            cur.execute(
                "CREATE TABLE IF NOT EXISTS sessions ("
                "sid VARCHAR(64) PRIMARY KEY, title VARCHAR(128) DEFAULT '', "
                "created_at DOUBLE, updated_at DOUBLE, INDEX idx_updated (updated_at))"
            )
            cur.execute(
                "CREATE TABLE IF NOT EXISTS messages ("
                "id INT AUTO_INCREMENT PRIMARY KEY, sid VARCHAR(64) NOT NULL, "
                "role VARCHAR(32) NOT NULL, content MEDIUMTEXT, created_at DOUBLE, "
                "INDEX idx_sid (sid))"
            )
            cur.execute(
                "CREATE TABLE IF NOT EXISTS evidence ("
                "id INT AUTO_INCREMENT PRIMARY KEY, sid VARCHAR(64) NOT NULL, "
                "url VARCHAR(768), title VARCHAR(256), excerpt TEXT, created_at DOUBLE, "
                "INDEX idx_sid (sid))"
            )
            cur.execute(
                "CREATE TABLE IF NOT EXISTS plans ("
                "id INT AUTO_INCREMENT PRIMARY KEY, sid VARCHAR(64) NOT NULL, "
                "plan_json MEDIUMTEXT, status VARCHAR(32) DEFAULT 'running', "
                "progress INT DEFAULT 0, created_at DOUBLE, updated_at DOUBLE, "
                "INDEX idx_sid_status (sid, status))"
            )
    try:
        db_execute(op)
    except Exception as e:  # noqa: BLE001
        _log.warning('server ignored error: %s', e)


def append_messages(sid: str, messages: list[dict]) -> None:
    """增量追加会话消息（不删除已有历史）。"""
    if not messages:
        return
    def op(conn):
        with conn.cursor() as cur:
            now = time.time()
            for m in messages:
                cur.execute(
                    "INSERT INTO messages (sid, role, content, created_at) VALUES (%s, %s, %s, %s)",
                    (sid, m["role"], m.get("content") or "", now),
                )
            cur.execute("UPDATE sessions SET updated_at=%s WHERE sid=%s", (now, sid))
    db_execute(op)


def save_messages(sid: str, messages: list[dict]) -> None:
    """事务化全量重写会话消息（用于压缩后同步，异常自动回滚防止丢历史）。"""
    def op(conn):
        conn.autocommit(False)
        try:
            with conn.cursor() as cur:
                cur.execute("DELETE FROM messages WHERE sid=%s", (sid,))
                now = time.time()
                for m in messages:
                    cur.execute(
                        "INSERT INTO messages (sid, role, content, created_at) VALUES (%s, %s, %s, %s)",
                        (sid, m["role"], m.get("content") or "", now),
                    )
                cur.execute("UPDATE sessions SET updated_at=%s WHERE sid=%s", (now, sid))
            conn.commit()
        except Exception:
            conn.rollback()
            raise
        finally:
            conn.autocommit(True)
    db_execute(op)


def set_title(sid: str, title: str) -> None:
    def op(conn):
        with conn.cursor() as cur:
            cur.execute("UPDATE sessions SET title=%s WHERE sid=%s", (title[:128], sid))
    db_execute(op)


def save_evidences(sid: str, evidences: list[dict]) -> None:
    """工具证据入库（去重：同会话同 URL 不重复插入）。"""
    if not evidences:
        return
    def op(conn):
        with conn.cursor() as cur:
            cur.execute("SELECT url FROM evidence WHERE sid=%s", (sid,))
            existing = {row[0] for row in cur.fetchall()}
            now = time.time()
            for ev in evidences:
                url = ev.get("url", "")
                if not url or url in existing:
                    continue
                cur.execute(
                    "INSERT INTO evidence (sid, url, title, excerpt, created_at) VALUES (%s,%s,%s,%s,%s)",
                    (sid, url, ev.get("title", ""), ev.get("excerpt", ""), now),
                )
                existing.add(url)
    db_execute(op)


def verify_reply_sources(sid: str, reply: str) -> list[dict]:
    """提取回复中的 URL，与会话证据库比对，返回来源列表（含验证状态）。"""
    import re
    urls = list(dict.fromkeys(re.findall(r"https?://[^\s)\]<>\"']+", reply)))
    if not urls:
        return []
    def op(conn):
        with conn.cursor(pymysql.cursors.DictCursor) as cur:
            cur.execute("SELECT url, title FROM evidence WHERE sid=%s", (sid,))
            return {row["url"]: row["title"] for row in cur.fetchall()}
    known = db_execute(op)
    result = []
    for url in urls[:10]:
        url_clean = url.rstrip(".,;、。")
        verified = url_clean in known or any(url_clean.startswith(k) for k in known)
        title = known.get(url_clean, "")
        if not title:
            for k, v in known.items():
                if url_clean.startswith(k):
                    title = v
                    break
        result.append({"url": url_clean, "title": title, "verified": verified})
    return result


def load_running_plan(sid: str) -> tuple[int | None, dict | None]:
    """跨轮延续：取会话中 running 状态的最新计划（id, plan）。"""
    def op(conn):
        with conn.cursor(pymysql.cursors.DictCursor) as cur:
            cur.execute(
                "SELECT id, plan_json FROM plans WHERE sid=%s AND status='running' ORDER BY id DESC LIMIT 1",
                (sid,),
            )
            row = cur.fetchone()
            if not row:
                return None, None
            try:
                return row["id"], json.loads(row["plan_json"])
            except Exception:  # noqa: BLE001
                return None, None
    return db_execute(op)


def save_plan(sid: str, plan: dict) -> int:
    """计划落库，返回计划 ID。"""
    now = time.time()
    def op(conn):
        with conn.cursor() as cur:
            cur.execute(
                "INSERT INTO plans (sid, plan_json, status, progress, created_at, updated_at) "
                "VALUES (%s,%s,'running',0,%s,%s)",
                (sid, json.dumps(plan, ensure_ascii=False), now, now),
            )
            return cur.lastrowid
    return db_execute(op)


def update_plan_progress(plan_id: int, progress: int, status: str = "running") -> None:
    def op(conn):
        with conn.cursor() as cur:
            cur.execute(
                "UPDATE plans SET progress=%s, status=%s, updated_at=%s WHERE id=%s",
                (progress, status, time.time(), plan_id),
            )
    db_execute(op)


def list_sessions() -> list[dict]:
    def op(conn):
        with conn.cursor(pymysql.cursors.DictCursor) as cur:
            cur.execute(
                "SELECT s.sid, s.title, s.created_at, s.updated_at,"
                " (SELECT COUNT(*) FROM messages m WHERE m.sid=s.sid AND m.role='user') AS turns "
                "FROM sessions s ORDER BY s.updated_at DESC LIMIT %s", (MAX_SESSIONS,))
            return cur.fetchall()
    return db_execute(op)


# ---------------- 上下文压缩 ----------------

# 触发阈值：约 48K 字符（≈16K token，为 32K 上限留余量）
COMPRESS_THRESHOLD_CHARS = 48000
# 压缩后保留的近期消息字符预算
KEEP_RECENT_CHARS = 16000

_COMPRESS_SYSTEM = """你是对话压缩器。把给定的多轮对话压缩为一段简洁摘要，要求：
1. 保留所有关键事实：用户提到的偏好、数字、名称、决定、结论（如幸运数字、项目名、日期）；
2. 保留已完成的任务及其结论、引用过的重要来源 URL；
3. 丢弃寒暄、重复、工具调用的中间过程细节；
4. 输出不超过 500 字，直接输出摘要正文。"""


def _messages_chars(messages: list[dict]) -> int:
    return sum(len(m.get("content") or "") for m in messages)


def _maybe_compress(messages: list[dict]) -> list[dict]:
    """超过阈值时：旧消息 LLM 压缩为摘要注入 system，近期消息保留。"""
    if _messages_chars(messages) <= COMPRESS_THRESHOLD_CHARS:
        return messages

    has_sys = bool(messages and messages[0].get("role") == "system")
    system = messages[0] if has_sys else None
    rest = messages[1:] if has_sys else list(messages)

    # 从尾部往前收集近期消息，不超过字符预算
    recent: list[dict] = []
    used = 0
    cut = len(rest)
    for i in range(len(rest) - 1, -1, -1):
        size = len(rest[i].get("content") or "")
        if used + size > KEEP_RECENT_CHARS and recent:
            cut = i + 1
            break
        recent.insert(0, rest[i])
        used += size
    else:
        cut = 0

    old = rest[:cut]
    if not old:
        return messages

    # 旧消息转文本供 LLM 压缩
    lines = []
    for m in old:
        role = "用户" if m.get("role") == "user" else ("助手" if m.get("role") == "assistant" else m.get("role", ""))
        content = (m.get("content") or "")[:600]
        if content:
            lines.append(f"{role}: {content}")
    old_text = "\n".join(lines)[:24000]

    summary = None
    try:
        from agent_lg import _client
        client = _client()
        resp = client.chat.completions.create(
            model="deepseek-chat",
            messages=[{"role": "system", "content": _COMPRESS_SYSTEM},
                      {"role": "user", "content": old_text}],
            temperature=0.1, max_tokens=800,
        )
        summary = (resp.choices[0].message.content or "").strip()
    except Exception:  # noqa: BLE001
        summary = None

    if summary:
        if system is not None:
            new_system = {
                "role": "system",
                "content": (system.get("content") or "") + "\n\n【此前对话摘要】\n" + summary,
            }
            return [new_system] + recent
        return [{"role": "assistant", "content": "【此前对话摘要】\n" + summary}] + recent

    # LLM 失败降级：简单截断（保留近期，不篡改首条用户消息）
    return ([system] + recent) if system is not None else recent


# ---------------- 接口 ----------------

@app.post("/api/upload", dependencies=[Depends(_require_auth)])
async def upload_file(file: UploadFile = File(...), sid: str = "") -> dict:
    """上传分析文件（CSV/XLSX/PDF/DOCX/TXT/MD/JSON），表格生成 artifact_ref，文档切分 chunks。"""
    import importlib.util
    fa_path = os.path.join(BASE_DIR, "skills", "file-analysis", "scripts", "file_analysis.py")
    spec = importlib.util.spec_from_file_location("file_analysis_mod", fa_path)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    raw = await file.read()
    res = await asyncio.to_thread(mod.process_upload, file.filename or "", raw, sid)
    if not res.get("ok"):
        raise HTTPException(400, res.get("error", "文件解析失败"))
    return res


@app.get("/api/exports/{filename}", dependencies=[Depends(_require_auth)])
def download_export(filename: str) -> FileResponse:
    """下载 exports/ 目录下的导出文件（防目录穿越 + 需鉴权）。"""
    safe_name = os.path.basename(filename)
    if not safe_name or safe_name != filename or ".." in filename:
        raise HTTPException(400, "非法文件名")
    path = os.path.join(BASE_DIR, "exports", safe_name)
    if not os.path.isfile(path):
        raise HTTPException(404, "导出文件不存在")
    return FileResponse(path, filename=safe_name, media_type="text/csv; charset=utf-8")


@app.get("/healthz")
def healthz() -> dict:
    """服务健康检查：联动检测 MySQL 与 datasvc 连通性。"""
    db_ok = False
    try:
        def _ping(conn):
            with conn.cursor() as cur:
                cur.execute("SELECT 1")
        db_execute(_ping)
        db_ok = True
    except Exception as e:  # noqa: BLE001
        _log.warning("healthz db check failed: %s", e)

    datasvc_ok = False
    try:
        import httpx
        durl = os.environ.get("DATASVC_URL", "http://127.0.0.1:8005")
        r = httpx.get(f"{durl}/healthz", timeout=3.0)
        datasvc_ok = r.status_code == 200 and bool(r.json().get("ok"))
    except Exception as e:  # noqa: BLE001
        _log.warning("healthz datasvc check failed: %s", e)

    return {"ok": db_ok and datasvc_ok, "service": "server", "db": db_ok, "datasvc": datasvc_ok}


@app.get("/")
def index() -> FileResponse:
    path = os.path.join(BASE_DIR, "web", "index.html")
    if not os.path.exists(path):
        raise HTTPException(404, "index.html missing")
    return FileResponse(path, headers={"Cache-Control": "no-cache, no-store, must-revalidate"})


@app.get("/agent-pipeline-learn.html")
def learn_doc() -> FileResponse:
    path = os.path.join(BASE_DIR, "web", "agent-pipeline-learn.html")
    if not os.path.exists(path):
        raise HTTPException(404, "学习文档不存在")
    return FileResponse(path, media_type="text/html; charset=utf-8", headers={"Cache-Control": "no-cache, no-store, must-revalidate"})


@app.get("/api/semantic/labels", dependencies=[Depends(_require_auth)])
def get_semantic_labels() -> dict:
    """返回语义层字段中文名映射（仅含展示标签，绝不暴露任何物理库表与 SQL）。"""
    import nlsql
    return {"version": nlsql.semantic_version(), "labels": nlsql.semantic_labels(), "starters": nlsql.semantic_starters()}


@app.get("/api/semantic/status", dependencies=[Depends(_require_auth)])
def get_semantic_status() -> dict:
    """代理调用 datasvc 获取语义层版本、同步模式、待审提案与审计记录（绝不直连业务库）。"""
    import httpx
    durl = os.environ.get("DATASVC_URL", "http://127.0.0.1:8005")
    try:
        r = httpx.get(f"{durl}/q/semantic/status", timeout=8.0)
        r.raise_for_status()
        return r.json()
    except Exception as e:  # noqa: BLE001
        raise HTTPException(502, f"获取语义层状态失败: {e}")


@app.post("/api/semantic/sync", dependencies=[Depends(_require_auth)])
def trigger_semantic_sync() -> dict:
    """代理调用 datasvc 触发一次只读库表变更检测（绝不直连业务库）。"""
    import httpx
    durl = os.environ.get("DATASVC_URL", "http://127.0.0.1:8005")
    try:
        r = httpx.post(f"{durl}/q/semantic/sync", timeout=30.0)
        r.raise_for_status()
        return r.json()
    except Exception as e:  # noqa: BLE001
        raise HTTPException(502, f"触发库表检测失败: {e}")


@app.get("/api/conversations", dependencies=[Depends(_require_auth)])
def list_conversations() -> dict:
    items = []
    for row in list_sessions():
        title = row["title"]
        if not title:
            title = "新对话"
        items.append({
            "session_id": row["sid"],
            "title": title,
            "created_at": row["created_at"],
            "updated_at": row["updated_at"],
            "turns": row["turns"],
        })
    return {"conversations": items}


@app.delete("/api/conversations/{sid}", dependencies=[Depends(_require_auth)])
def delete_conversation(sid: str) -> dict:
    """删除会话：清理 sessions/messages/evidence/plans 全部记录。"""
    def op(conn):
        with conn.cursor() as cur:
            cur.execute("SELECT sid FROM sessions WHERE sid=%s", (sid,))
            if not cur.fetchone():
                raise HTTPException(404, "session not found")
            cur.execute("DELETE FROM messages WHERE sid=%s", (sid,))
            cur.execute("DELETE FROM evidence WHERE sid=%s", (sid,))
            cur.execute("DELETE FROM plans WHERE sid=%s", (sid,))
            cur.execute("DELETE FROM sessions WHERE sid=%s", (sid,))
    db_execute(op)
    return {"ok": True, "deleted": sid}


@app.get("/api/conversations/{sid}/messages", dependencies=[Depends(_require_auth)])
def get_messages(sid: str) -> dict:
    data = load_session(sid)
    if not data:
        raise HTTPException(404, "session not found")
    visible = [
        {"role": m["role"], "content": m["content"]}
        for m in data["messages"]
        if m["role"] in ("user", "assistant") and m["content"]
    ]
    return {"session_id": sid, "messages": visible}


_DATA_QUERY_SCRIPT = os.path.join(
    os.path.dirname(os.path.abspath(__file__)), "skills", "data-query", "scripts", "data_query.py")
_free_query_fn = None


def _load_free_query():
    """从 skills/data-query 脚本加载 free_query（目录名带连字符，非合法包名，须按文件路径加载）。"""
    global _free_query_fn
    if _free_query_fn is None:
        import importlib.util
        spec = importlib.util.spec_from_file_location("data_query_script", _DATA_QUERY_SCRIPT)
        mod = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(mod)
        _free_query_fn = mod.free_query
    return _free_query_fn


@app.post("/api/sql")
async def run_sql(req: ChatRequest, auth_ctx: dict = Depends(_require_auth)) -> dict:
    """SQL 直执行：跳过 NL 解析，直接执行 SELECT（复用 free_query 五重守门）。

    message 字段传 SQL 语句；session_id 可选（用于增量落库留痕，不覆盖已有历史）。
    """
    free_query = _load_free_query()
    sql = (req.message or "").strip()
    if not sql:
        raise HTTPException(400, "SQL 为空")
    eff_regions = _resolve_regions(auth_ctx, req.user_regions)
    if eff_regions:
        raise HTTPException(403, "权限不足：当前用户受区域权限限制，SQL 直执行已禁用")
    result = free_query(sql, "[]")
    if req.session_id:
        try:
            append_messages(req.session_id, [
                {"role": "user", "content": "[SQL] " + sql},
                {"role": "assistant", "content": json.dumps(
                    {k: result.get(k) for k in ("ok", "error", "sql", "row_count", "elapsed_ms")},
                    ensure_ascii=False)},
            ])
        except Exception as e:  # noqa: BLE001
            _log.warning('server ignored error: %s', e)
    return result


# ---------------- 确认门（阶段③）：待确认请求注册表 ----------------
_PENDING_CONFIRMS: dict[str, dict] = {}
_CONFIRM_TIMEOUT = 180  # 秒：用户最长应答时间，超时视为拒绝


@app.post("/api/confirm", dependencies=[Depends(_require_auth)])
async def confirm(req: ConfirmRequest) -> dict:
    entry = _PENDING_CONFIRMS.get(req.confirm_id)
    if entry is None:
        raise HTTPException(404, "确认请求不存在或已过期")
    entry["approved"] = bool(req.approved)
    entry["event"].set()
    return {"ok": True}


@app.get("/api/history/{sid}", dependencies=[Depends(_require_auth)])
async def history(sid: str) -> dict:
    """状态回放：列出会话线程的 LangGraph 检查点历史。"""
    return {"thread_id": sid, "history": await list_state_history(sid)}


@app.post("/api/chat")
async def chat(req: ChatRequest, request: Request, auth_ctx: dict = Depends(_require_auth)) -> StreamingResponse:
    sid = req.session_id
    data = load_session(sid) if sid else None
    if data is None:
        sid = create_session()
        data = load_session(sid)

    mode = req.mode if req.mode in ("off", "standard", "deep") else "standard"
    user_regions = _resolve_regions(auth_ctx, req.user_regions)  # 鉴权开启时强制由服务端注入
    # 预处理已上传附件：注入元信息并预加载表格 artifact_ref 供直接计算/出图
    initial_artifacts: dict[str, dict] = {}
    attach_notes: list[str] = []
    if req.attachments:
        import importlib.util
        fa_path = os.path.join(BASE_DIR, "skills", "file-analysis", "scripts", "file_analysis.py")
        spec = importlib.util.spec_from_file_location("file_analysis_mod", fa_path)
        fa_mod = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(fa_mod)
        for att in req.attachments[:5]:
            fid = str(att.get("file_id") or "").strip()
            loaded = fa_mod.load_uploaded_artifact(fid) if fid else None
            if not loaded:
                continue
            if loaded.get("kind") == "table" and loaded.get("artifact_ref"):
                aref = str(loaded["artifact_ref"])
                initial_artifacts[aref] = {
                    "ok": True,
                    "columns": loaded.get("columns", []),
                    "rows": loaded.get("rows", []),
                    "row_count": loaded.get("row_count", 0),
                }
                attach_notes.append(
                    f"[已上传表格] {loaded.get('filename')} (artifact_ref={aref}, 共 {loaded.get('row_count')} 行, 列={loaded.get('columns')})"
                )
            elif loaded.get("kind") == "document":
                attach_notes.append(
                    f"[已上传文档] {loaded.get('filename')} (file_id={fid}, 共 {loaded.get('chunk_count')} 段/{loaded.get('total_chars')} 字)"
                )

    user_msg_stored = req.message
    if attach_notes:
        user_msg_stored = req.message + "\n\n" + "\n".join(attach_notes)
    data["messages"].append({"role": "user", "content": user_msg_stored})
    # 送入模型的消息剥离图表/报告标记，避免污染上下文
    messages = [
        {"role": m["role"], "content": (m["content"] or "").split("<!--THINK:")[0].split("<!--CHART:")[0].split("<!--KPI:")[0].split("<!--REPORT:")[0].rstrip()}
        for m in data["messages"]
    ]

    # 任务规划：复杂任务先生成计划（简单任务 plan 为 None）
    # 跨轮延续：会话存在 running 状态的计划时复用，不重新生成
    plan = None
    plan_id = None
    if mode != "off":
        plan_id, plan = load_running_plan(sid)
    if plan is None:
        try:
            from agent_lg import generate_plan_async
            plan = await generate_plan_async(req.message)
        except Exception:  # noqa: BLE001
            plan = None
    # 新计划落库（复用的计划不重复落库）
    plan_reused = plan_id is not None  # 跨轮复用标记：前端据此复用卡片而非新建
    if plan and plan_id is None:
        plan_id = save_plan(sid, plan)

    # 标题：首条用户消息
    if not data.get("title"):
        set_title(sid, req.message[:18])

    async def event_stream():
        def emit(event: str, payload: dict) -> bytes:
            return f"event: {event}\ndata: {json.dumps(payload, ensure_ascii=False)}\n\n".encode()

        yield emit("session", {"session_id": sid, "mode": mode})

        # 计划推送（落库已在生成/复用时完成；reused 标记跨轮复用，前端复用卡片）
        if plan:
            yield emit("plan", {"plan": plan, "plan_id": plan_id, "reused": plan_reused})

        queue: asyncio.Queue = asyncio.Queue()
        # 图表与 KPI 持久化：捕获 chart/kpi 事件，随回复一起落库
        charts: list[dict] = []
        kpis: list[dict] = []
        think_log: list[dict] = []
        # 报告持久化：捕获 report 事件，随回复一起落库
        report: dict | None = None

        # 计划进度跟踪：按工具调用轮次估算进度
        plan_step = 0
        plan_total = len(plan["steps"]) if plan else 0

        final_result: dict = {}

        async def confirm_handler(payload: dict) -> bool:
            """确认门回调：推 confirm_request 事件，等 /api/confirm 应答。
            只读免确认开关开启时直接放行（守门不变，仅跳过重复确认）。"""
            if req.auto_approve_readonly:
                return True
            cid = uuid.uuid4().hex[:12]
            ev = asyncio.Event()
            _PENDING_CONFIRMS[cid] = {"event": ev, "approved": False}
            queue.put_nowait(("confirm_request", {"confirm_id": cid, **payload}))
            try:
                await asyncio.wait_for(ev.wait(), timeout=_CONFIRM_TIMEOUT)
            except asyncio.TimeoutError:
                pass
            approved = bool(_PENDING_CONFIRMS.pop(cid, {}).get("approved"))
            return approved

        async def _producer():
            nonlocal plan_step, report, final_result
            async for ev, data in run_agent_stream(messages, mode=mode, plan=plan,
                                                    sid=sid, user_regions=user_regions,
                                                    thread_id=sid, confirm_handler=confirm_handler,
                                                    initial_artifacts=initial_artifacts):
                if ev == "chart":
                    charts.append(data)
                elif ev == "kpi":
                    kpis.append(data)
                elif ev == "thinking":
                    txt = str(data.get("text") or "")
                    if txt:
                        if think_log and think_log[-1].get("type") == "thought":
                            if len(think_log[-1]["text"]) < 2000:
                                think_log[-1]["text"] += txt
                        else:
                            think_log.append({"type": "thought", "text": txt[:2000]})
                elif ev in ("tool_start", "verify_start"):
                    think_log.append({
                        "type": "step",
                        "label": data.get("label") or data.get("tool") or "执行步骤",
                        "ok": True,
                        "summary": "",
                        "elapsed_ms": None,
                    })
                elif ev in ("tool_end", "verify_end"):
                    for item in reversed(think_log):
                        if item.get("type") == "step" and not item.get("done"):
                            item["ok"] = data.get("ok") is not False
                            item["summary"] = str(data.get("summary") or "")[:140]
                            item["elapsed_ms"] = data.get("elapsed_ms")
                            item["done"] = True
                            break
                elif ev == "report":
                    report = data
                if plan_id and ev == "tool_start":
                    plan_step += 1
                    progress = min(100, int(plan_step / max(plan_total, 1) * 100))
                    try:
                        update_plan_progress(plan_id, progress)
                    except Exception:  # noqa: BLE001
                        pass
                    queue.put_nowait(("plan_progress", {"step": min(plan_step, plan_total),
                                                       "total": plan_total, "progress": progress}))
                if ev == "final":
                    final_result = data
                else:
                    queue.put_nowait((ev, data))

        producer_task = asyncio.create_task(_producer())
        disconnected = False
        try:
            while True:
                if await request.is_disconnected():
                    disconnected = True
                    producer_task.cancel()
                    _log.info("SSE client disconnected, cancelled producer_task (sid=%s)", sid)
                    break
                try:
                    ev, payload = await asyncio.wait_for(queue.get(), timeout=0.15)
                except asyncio.TimeoutError:
                    if producer_task.done():
                        break
                    continue
                yield emit(ev, payload)

            if not disconnected:
                await producer_task
        except asyncio.CancelledError:
            disconnected = True
            producer_task.cancel()
            raise
        finally:
            if not producer_task.done():
                producer_task.cancel()
                try:
                    await producer_task
                except (asyncio.CancelledError, Exception):
                    pass
        if disconnected or not final_result:
            return
        # 计划收尾：工具调用轮次未必覆盖全部步骤，回复完成即计划完成，补发 100% 进度
        if plan_id:
            yield emit("plan_progress", {"step": plan_total, "total": plan_total, "progress": 100})

        # 证据入库 + 回复来源校验
        save_evidences(sid, final_result.get("evidences", []))
        sources = verify_reply_sources(sid, final_result["reply"])

        reply_content = final_result["reply"]
        # 思考时间线、多图与 KPI 落库
        if think_log:
            reply_content += "\n<!--THINK:" + json.dumps(think_log[:20], ensure_ascii=False) + "-->"
        for kp in kpis[-4:]:
            reply_content += "\n<!--KPI:" + json.dumps(kp, ensure_ascii=False) + "-->"
        for cp in charts[-4:]:
            reply_content += "\n<!--CHART:" + json.dumps(cp, ensure_ascii=False) + "-->"
        if report:
            reply_content += "\n<!--REPORT:" + json.dumps(report, ensure_ascii=False) + "-->"
        data["messages"].append({"role": "assistant", "content": reply_content})
        # 上下文压缩：按字符量触发，LLM 摘要保留关键事实
        data["messages"] = await asyncio.to_thread(_maybe_compress, data["messages"])
        save_messages(sid, data["messages"])

        if sources:
            yield emit("sources", {"sources": sources})
        # 执行轨迹：按轮次列出调用的工具与查阅的网页
        trace = final_result.get("trace") or []
        if trace:
            yield emit("trace", {"trace": trace})
        if plan_id:
            try:
                # 真实状态：本轮实际执行了工具，且回复末尾无【待确认】标记，
                # 才标记完成；澄清/确认轮（模型显式标记）保持 running，供下一轮延续
                reply_text = (final_result["reply"] or "").rstrip()
                awaiting = "【待确认】" in reply_text[-30:]
                if final_result["steps"] > 1 and not awaiting:
                    update_plan_progress(plan_id, 100, "done")
            except Exception as e:  # noqa: BLE001
                _log.warning('server ignored error: %s', e)
        yield emit("end", {"steps": final_result["steps"]})

    return StreamingResponse(event_stream(), media_type="text/event-stream")


if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=8006)
