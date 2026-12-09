"""飞书机器人接入模块：WebSocket 长连接模式。

- 通过 lark-oapi SDK 建立与飞书服务器的长连接，接收 im.message.receive_v1 事件
- 收到用户消息后调用 agent_lg.run_agent_stream 执行推理
- 先回复占位消息，随推理推进流式更新，最终替换为完整回答
- 凭证从 .env 读取：FEISHU_APP_ID / FEISHU_APP_SECRET
"""
from __future__ import annotations

import asyncio
import json
import logging
import os
import re
import threading
import time

import requests
import lark_oapi as lark
from lark_oapi.api.im.v1 import P2ImMessageReceiveV1

import agent_lg
import server as web_server  # 复用 MySQL 会话表（sessions/messages）

_log = logging.getLogger("feishu_ws")

APP_ID = os.environ.get("FEISHU_APP_ID", "")
APP_SECRET = os.environ.get("FEISHU_APP_SECRET", "")

# 飞书 chat_id -> agent 会话 sid 映射（进程内保持）
_CHAT_SID: dict[str, str] = {}

# 消息幂等去重（防止飞书事件重推导致重复回答/画图/扣费）
_SEEN_MSG_LOCK = threading.Lock()
_SEEN_MSG_IDS: dict[str, float] = {}
_SEEN_MSG_TTL_S = 600.0
_SEEN_MSG_MAX = 1000

# 限制 Node(ECharts SSR) 并发渲染子进程数，防止 4C4G 内存打满 OOM
_CHART_RENDER_SEM = threading.Semaphore(max(1, int(os.environ.get("MAX_CHART_RENDERS", "2"))))

# 同群/同会话串行锁，防止并发 @ 踩踏会话历史
_CHAT_LOCKS: dict[str, asyncio.Lock] = {}


def _is_duplicate_message(message_id: str) -> bool:
    """检测飞书 message_id 是否在近 10 分钟内已处理过。"""
    if not message_id:
        return False
    now = time.time()
    with _SEEN_MSG_LOCK:
        if len(_SEEN_MSG_IDS) > _SEEN_MSG_MAX:
            expired = [k for k, ts in _SEEN_MSG_IDS.items() if now - ts > _SEEN_MSG_TTL_S]
            for k in expired:
                _SEEN_MSG_IDS.pop(k, None)
            if len(_SEEN_MSG_IDS) > _SEEN_MSG_MAX:
                for k in sorted(_SEEN_MSG_IDS, key=_SEEN_MSG_IDS.get)[:200]:
                    _SEEN_MSG_IDS.pop(k, None)
        ts = _SEEN_MSG_IDS.get(message_id)
        if ts is not None and now - ts <= _SEEN_MSG_TTL_S:
            return True
        _SEEN_MSG_IDS[message_id] = now
        return False


def _get_chat_lock(chat_id: str) -> asyncio.Lock:
    if len(_CHAT_LOCKS) > 512:
        for k in [k for k, lk in _CHAT_LOCKS.items() if not lk.locked()][:256]:
            _CHAT_LOCKS.pop(k, None)
    lk = _CHAT_LOCKS.get(chat_id)
    if lk is None:
        lk = asyncio.Lock()
        _CHAT_LOCKS[chat_id] = lk
    return lk

# 飞书消息卡片模板：占位 + 最终回复
_CARD_TEMPLATE = {
    "config": {"wide_screen_mode": True},
    "elements": [
        {"tag": "markdown", "content": "**思考中...**"}
    ],
}


def _md_escape(text: str) -> str:
    """转义 markdown 特殊字符，避免破坏卡片结构。"""
    return text.replace("\\", "\\\\")


PUBLIC_BASE = os.environ.get("PUBLIC_BASE_URL", "http://139.199.90.54:8007")


def _absolutize_links(text: str) -> str:
    """把回复中的相对链接改写为完整公网 URL，飞书内可直接打开。"""
    if not text:
        return text
    # markdown 链接 ](/path) 与裸 href="/path"
    text = re.sub(r'\]\((/[^)\s]*)\)', f']({PUBLIC_BASE}' + r'\1)', text)
    text = re.sub(r'href="(/[^"\s]*)"', f'href="{PUBLIC_BASE}' + r'\1"', text)
    return text


def _build_card(content: str) -> dict:
    return {
        "config": {"wide_screen_mode": True},
        "elements": [
            {"tag": "markdown", "content": content or "（无回复）"}
        ],
    }


def _render_chart_png(payload: dict) -> bytes | None:
    """用 chart_render.js（ECharts SSR，与前端画布渲染一致）渲染 chart 数据为 PNG。"""
    import subprocess
    import tempfile
    try:
        import cairosvg
    except ImportError:
        _log.error("cairosvg not installed")
        return None
    try:
        base = os.path.dirname(os.path.abspath(__file__))
        js = os.path.join(base, "chart_render.js")
        payload_json = json.dumps(payload, ensure_ascii=False)
        # 1) ECharts SSR 渲染 SVG（受并发信号量保护，避免多 Node 进程同时吃光 4C4G 内存）
        with _CHART_RENDER_SEM:
            proc = subprocess.run(
                ["node", js], input=payload_json.encode("utf-8"),
                capture_output=True, timeout=30)
        if proc.returncode != 0 or not proc.stdout.strip().startswith(b"<svg"):
            _log.error("chart_render.js failed: rc=%s stderr=%s",
                       proc.returncode, proc.stderr.decode("utf-8", "ignore")[:200])
            return None
        # 2) SVG → PNG
        with tempfile.NamedTemporaryFile(suffix=".svg", delete=False) as f:
            f.write(proc.stdout)
            svg_path = f.name
        try:
            return cairosvg.svg2png(url=svg_path, output_width=860, output_height=480)
        finally:
            os.unlink(svg_path)
    except Exception:
        _log.exception("render chart png failed")
        return None


class FeishuAgent:
    """封装飞书 REST API（requests 直连）与消息处理逻辑。"""

    BASE = "https://open.feishu.cn/open-apis"

    def __init__(self):
        self._token = ""
        self._token_expire = 0.0

    def _tenant_token(self) -> str:
        """获取并缓存 tenant_access_token。"""
        if self._token and time.time() < self._token_expire - 60:
            return self._token
        r = requests.post(
            f"{self.BASE}/auth/v3/tenant_access_token/internal",
            json={"app_id": APP_ID, "app_secret": APP_SECRET}, timeout=10)
        d = r.json()
        if d.get("code") != 0:
            raise RuntimeError(f"get token failed: {d.get('code')} {d.get('msg')}")
        self._token = d["tenant_access_token"]
        self._token_expire = time.time() + d.get("expire", 7200)
        return self._token

    def _headers(self) -> dict:
        return {
            "Authorization": "Bearer " + self._tenant_token(),
            "Content-Type": "application/json; charset=utf-8",
        }

    def reply_card(self, message_id: str, card: dict) -> str | None:
        """回复卡片消息，返回新消息的 message_id。"""
        r = requests.post(
            f"{self.BASE}/im/v1/messages/{message_id}/reply",
            headers=self._headers(),
            json={"content": json.dumps(card, ensure_ascii=False), "msg_type": "interactive"},
            timeout=15)
        d = r.json()
        if d.get("code") != 0:
            _log.error("reply failed: %s %s", d.get("code"), d.get("msg"))
            return None
        return d["data"]["message_id"]

    def update_card(self, message_id: str, card: dict) -> bool:
        """更新已发送卡片的内容（流式刷新）。"""
        r = requests.patch(
            f"{self.BASE}/im/v1/messages/{message_id}",
            headers=self._headers(),
            json={"content": json.dumps(card, ensure_ascii=False)},
            timeout=15)
        d = r.json()
        if d.get("code") != 0:
            _log.warning("patch failed: %s %s", d.get("code"), d.get("msg"))
            return False
        return True

    def upload_image(self, png: bytes) -> str | None:
        """上传图片到飞书，返回 image_key。"""
        r = requests.post(
            f"{self.BASE}/im/v1/images",
            headers={"Authorization": "Bearer " + self._tenant_token()},
            data={"image_type": "message"},
            files={"image": ("chart.png", png, "image/png")},
            timeout=30)
        d = r.json()
        if d.get("code") != 0:
            _log.error("upload image failed: %s %s", d.get("code"), d.get("msg"))
            return None
        return d["data"]["image_key"]

    def reply_image(self, message_id: str, image_key: str) -> bool:
        """以图片消息回复。"""
        r = requests.post(
            f"{self.BASE}/im/v1/messages/{message_id}/reply",
            headers=self._headers(),
            json={"content": json.dumps({"image_key": image_key}), "msg_type": "image"},
            timeout=15)
        d = r.json()
        if d.get("code") != 0:
            _log.error("reply image failed: %s %s", d.get("code"), d.get("msg"))
            return False
        return True

    def upload_file(self, file_path: str) -> str | None:
        """上传导出文件（.xlsx / .csv）到飞书，返回 file_key。"""
        fname = os.path.basename(file_path)
        ext = os.path.splitext(fname)[1].lower()
        ftype = "xls" if ext in (".xlsx", ".xls") else "stream"
        with open(file_path, "rb") as f:
            r = requests.post(
                f"{self.BASE}/im/v1/files",
                headers={"Authorization": "Bearer " + self._tenant_token()},
                data={"file_type": ftype, "file_name": fname},
                files={"file": (fname, f, "application/octet-stream")},
                timeout=30,
            )
        d = r.json()
        if d.get("code") != 0:
            _log.error("upload file failed: %s %s", d.get("code"), d.get("msg"))
            return None
        return (d.get("data") or {}).get("file_key")

    def reply_file(self, message_id: str, file_key: str) -> bool:
        """以文件附件消息回复（飞书内直接打开/下载 Excel/CSV）。"""
        r = requests.post(
            f"{self.BASE}/im/v1/messages/{message_id}/reply",
            headers=self._headers(),
            json={"content": json.dumps({"file_key": file_key}), "msg_type": "file"},
            timeout=15,
        )
        d = r.json()
        if d.get("code") != 0:
            _log.error("reply file failed: %s %s", d.get("code"), d.get("msg"))
            return False
        return True

    async def handle_message(self, data: P2ImMessageReceiveV1) -> None:
        """处理一条用户消息：占位回复 → 流式推理 → 更新最终回答。"""
        _log.info("handle_message entered")
        msg = data.event.message
        chat_id = msg.chat_id
        message_id = msg.message_id

        # 幂等去重：忽略飞书重试投递的重复 message_id
        if _is_duplicate_message(message_id):
            _log.info("duplicate feishu message ignored: %s", message_id)
            return

        # 仅处理文本消息
        if msg.message_type != "text":
            await asyncio.to_thread(self.reply_card, message_id, _build_card("暂仅支持文本消息哦～"))
            return

        try:
            user_text = json.loads(msg.content).get("text", "").strip()
        except (json.JSONDecodeError, AttributeError):
            user_text = ""
        if not user_text:
            return

        async with _get_chat_lock(chat_id):
            # 会话映射：同一 chat 复用同一 MySQL 会话（浏览器界面可见）
            sid = _CHAT_SID.get(chat_id)
            session_data = await asyncio.to_thread(web_server.load_session, sid) if sid else None
            if session_data is None:
                sid = await asyncio.to_thread(web_server.create_session)
                _CHAT_SID[chat_id] = sid
                session_data = {"messages": [], "title": ""}
            hist = [m for m in session_data.get("messages", [])
                    if m.get("role") in ("user", "assistant") and (m.get("content") or "").strip()]
            # 首条消息自动设标题
            if not session_data.get("title"):
                await asyncio.to_thread(web_server.set_title, sid, user_text[:40])

            # 占位卡片
            _log.info("sending placeholder card, user_text=%s", user_text[:50])
            reply_mid = await asyncio.to_thread(self.reply_card, message_id, _CARD_TEMPLATE)
            _log.info("placeholder card reply_mid=%s", reply_mid)
            if not reply_mid:
                return

            # 流式推理并节流更新卡片
            reply_text = ""
            last_update = 0.0
            chart_payloads: list[dict] = []
            all_messages = hist + [{"role": "user", "content": user_text}]
            try:
                async for ev, payload in agent_lg.run_agent_stream(
                    messages=all_messages,
                    mode="standard",
                    sid=sid,
                    thread_id=sid,
                ):
                    if ev == "reply" and isinstance(payload, dict):
                        reply_text += payload.get("text", "")
                        now = asyncio.get_event_loop().time()
                        if now - last_update > 1.5:  # 节流：1.5 秒更新一次
                            await asyncio.to_thread(self.update_card, reply_mid, _build_card(reply_text + " ▌"))
                            last_update = now
                    elif ev == "chart" and isinstance(payload, dict):
                        _log.info("chart event received: cols=%s rows=%s type=%s",
                                  payload.get("columns"), len(payload.get("rows") or []), payload.get("chart_type"))
                        chart_payloads.append(payload)
                    elif ev == "final":
                        reply_text = (payload or {}).get("reply") or reply_text
            except Exception:
                _log.exception("feishu agent stream error")
                reply_text = reply_text or "抱歉，处理时出错了，请稍后重试。"

            await asyncio.to_thread(self.update_card, reply_mid, _build_card(_absolutize_links(reply_text)))

            # 增量持久化到 MySQL 会话表（浏览器界面刷新可见）
            if reply_text:
                try:
                    await asyncio.to_thread(web_server.append_messages, sid, [
                        {"role": "user", "content": user_text},
                        {"role": "assistant", "content": reply_text},
                    ])
                except Exception:
                    _log.exception("append_messages to MySQL failed")

        # 图表渲染为 PNG 并以图片消息发送
        _log.info("chart sending phase: %d chart payloads", len(chart_payloads))
        for cp in chart_payloads[:2]:
            png = await asyncio.to_thread(_render_chart_png, cp)
            _log.info("chart png rendered: %s", f"{len(png)} bytes" if png else "None")
            if not png:
                continue
            image_key = await asyncio.to_thread(self.upload_image, png)
            _log.info("image uploaded: %s", image_key)
            if image_key:
                ok = await asyncio.to_thread(self.reply_image, message_id, image_key)
                _log.info("image reply sent: %s", ok)

        # 导出文件（.xlsx/.csv）直接作为飞书附件回传，无需跳转内网链接
        for fpath in extract_export_files(reply_text):
            try:
                fkey = await asyncio.to_thread(self.upload_file, fpath)
                if fkey:
                    ok_f = await asyncio.to_thread(self.reply_file, message_id, fkey)
                    _log.info("file reply sent (%s): %s", os.path.basename(fpath), ok_f)
            except Exception:
                _log.exception("feishu file attachment failed: %s", fpath)



def extract_export_files(reply_text: str, export_dir: str | None = None) -> list[str]:
    """从回复文本提取本轮导出的安全本地文件路径（防目录穿越，最多 3 个）。"""
    if not reply_text:
        return []
    base_dir = export_dir or os.path.join(os.path.dirname(os.path.abspath(__file__)), "exports")
    found: list[str] = []
    seen: set[str] = set()
    for m in re.finditer(r"/api/exports/([A-Za-z0-9._-]+\.(?:xlsx|csv))", reply_text, re.I):
        safe = os.path.basename(m.group(1))
        if not safe or safe in seen or ".." in safe:
            continue
        full = os.path.join(base_dir, safe)
        if os.path.isfile(full):
            seen.add(safe)
            found.append(full)
            if len(found) >= 3:
                break
    return found


_agent = FeishuAgent()


def _on_message(data: P2ImMessageReceiveV1) -> None:
    """SDK 事件回调（同步线程），转异步执行。"""
    _log.info("_on_message callback fired")
    try:
        loop = asyncio.get_event_loop()
        if loop.is_running():
            asyncio.run_coroutine_threadsafe(_agent.handle_message(data), loop)
        else:
            loop.run_until_complete(_agent.handle_message(data))
    except RuntimeError:
        _log.info("no running loop, using asyncio.run")
        asyncio.run(_agent.handle_message(data))
    except Exception:
        _log.exception("_on_message dispatch error")


def start_feishu_ws() -> None:
    """启动飞书 WebSocket 长连接（阻塞运行，供独立进程调用）。"""
    if not (APP_ID and APP_SECRET):
        raise SystemExit("FEISHU_APP_ID / FEISHU_APP_SECRET 未配置")

    handler = lark.EventDispatcherHandler.builder("", "") \
        .register_p2_im_message_receive_v1(_on_message) \
        .build()

    lvl_name = os.environ.get("FEISHU_LOG_LEVEL", "INFO").strip().upper()
    lark_lvl = getattr(lark.LogLevel, lvl_name, lark.LogLevel.INFO)
    ws_client = lark.ws.Client(APP_ID, APP_SECRET, event_handler=handler, log_level=lark_lvl)
    _log.info("feishu ws client starting (log_level=%s)...", lvl_name)
    ws_client.start()


if __name__ == "__main__":
    import logging_setup
    logging_setup.setup_logging("feishu_ws")
    start_feishu_ws()
