# -*- coding: utf-8 -*-
"""运行时配置热管理（LLM / 数据服务 / 同步周期 / 搜索与追踪）。

- 持久化到项目根目录 runtime_config.json（已加入 .gitignore，权限 0600，绝不覆写 .env）。
- 所有密钥字段（API Key / Token）写入生效但绝不明文回传前端，仅返回脱敏掩码与 *_configured 标记。
- 受 ALLOW_UI_SETTINGS_EDIT=true|false 控制：生产环境设为 false 即锁定前端只读。
"""
from __future__ import annotations

import json
import os
from pathlib import Path

ROOT = Path(__file__).resolve().parent
CONFIG_FILE = ROOT / "runtime_config.json"

SECRET_KEYS = (
    "DEEPSEEK_API_KEY",
    "METADATA_API_TOKEN",
    "TAVILY_API_KEY",
    "SERPER_API_KEY",
    "LANGSMITH_API_KEY",
)

PUBLIC_KEYS = (
    "DEEPSEEK_BASE_URL",
    "LLM_MODEL",
    "LLM_TEMPERATURE",
    "MAX_STEPS",
    "DATASVC_URL",
    "SCHEMA_SYNC_MODE",
    "METADATA_API_URL",
    "SCHEMA_SYNC_INTERVAL_HOURS",
    "DATA_ANCHOR_DATE",
    "LANGSMITH_TRACING",
    "LANGSMITH_PROJECT",
)

DATASVC_SYNC_KEYS = (
    "SCHEMA_SYNC_MODE",
    "METADATA_API_URL",
    "METADATA_API_TOKEN",
    "SCHEMA_SYNC_INTERVAL_HOURS",
    "DATA_ANCHOR_DATE",
)

_DEFAULTS = {
    "DEEPSEEK_BASE_URL": "https://api.deepseek.com",
    "LLM_MODEL": "deepseek-chat",
    "LLM_TEMPERATURE": "0",
    "MAX_STEPS": "15",
    "DATASVC_URL": "http://127.0.0.1:8005",
    "SCHEMA_SYNC_MODE": "db",
    "METADATA_API_URL": "",
    "SCHEMA_SYNC_INTERVAL_HOURS": "0",
    "DATA_ANCHOR_DATE": "",
    "LANGSMITH_TRACING": "false",
    "LANGSMITH_PROJECT": "agent-pipeline",
}


def is_edit_allowed() -> bool:
    v = os.environ.get("ALLOW_UI_SETTINGS_EDIT", "true").strip().lower()
    return v not in ("0", "false", "no", "off")


def mask_secret(val: str) -> str:
    s = (val or "").strip()
    if not s:
        return ""
    if len(s) <= 8:
        return "****"
    return f"{s[:3]}****{s[-4:]}"


def _read_file() -> dict:
    if not CONFIG_FILE.exists():
        return {}
    try:
        data = json.loads(CONFIG_FILE.read_text(encoding="utf-8"))
        return data if isinstance(data, dict) else {}
    except Exception:  # noqa: BLE001
        return {}


def _write_file(data: dict) -> None:
    tmp = CONFIG_FILE.with_suffix(".json.tmp")
    tmp.write_text(json.dumps(data, ensure_ascii=False, indent=2), encoding="utf-8")
    try:
        os.chmod(tmp, 0o600)
    except OSError:
        pass
    tmp.replace(CONFIG_FILE)


def load_into_env() -> dict:
    """启动时将 runtime_config.json 中的配置加载到 os.environ。"""
    saved = _read_file()
    allowed = set(PUBLIC_KEYS) | set(SECRET_KEYS)
    for k, v in saved.items():
        if k in allowed and v is not None:
            os.environ[k] = str(v)
    return saved


def get_public_settings() -> dict:
    """返回可安全展示给前端的配置快照（所有密钥均脱敏，绝不明文输出）。"""
    out: dict = {"editable": is_edit_allowed()}
    for k in PUBLIC_KEYS:
        val = os.environ.get(k)
        out[k] = val if (val is not None and val != "") else _DEFAULTS.get(k, "")
    for sk in SECRET_KEYS:
        raw = os.environ.get(sk, "")
        out[f"{sk}_masked"] = mask_secret(raw)
        out[f"{sk}_configured"] = bool(raw.strip())
    return out


def validate_and_apply(patch: dict, persist: bool = True) -> dict:
    """校验并热更新配置；空字符串密钥表示保持原值不变。"""
    if not isinstance(patch, dict):
        raise ValueError("配置必须是 JSON 对象")
    saved = _read_file() if persist else {}
    updated_keys: list[str] = []

    for k, raw_v in patch.items():
        if k in SECRET_KEYS:
            val = str(raw_v or "").strip()
            if not val:
                continue  # 留空保持原密钥不变，不清空
            os.environ[k] = val
            if persist:
                saved[k] = val
            updated_keys.append(k)
        elif k in PUBLIC_KEYS:
            val = str(raw_v if raw_v is not None else "").strip()
            if k == "LLM_TEMPERATURE":
                f = float(val or "0")
                if not (0.0 <= f <= 2.0):
                    raise ValueError("LLM_TEMPERATURE 必须在 0 ~ 2 之间")
                val = str(f)
            elif k == "MAX_STEPS":
                n = int(val or "15")
                if not (3 <= n <= 30):
                    raise ValueError("MAX_STEPS 必须在 3 ~ 30 之间")
                val = str(n)
            elif k == "SCHEMA_SYNC_MODE":
                val = val.lower() or "db"
                if val not in ("db", "api"):
                    raise ValueError("SCHEMA_SYNC_MODE 仅支持 db 或 api")
            elif k == "SCHEMA_SYNC_INTERVAL_HOURS":
                h = float(val or "0")
                if h < 0 or h > 720:
                    raise ValueError("SCHEMA_SYNC_INTERVAL_HOURS 必须在 0 ~ 720 之间")
                val = str(h)
            elif k == "LANGSMITH_TRACING":
                val = "true" if val.lower() in ("1", "true", "yes", "on") else "false"
            os.environ[k] = val
            if persist:
                saved[k] = val
            updated_keys.append(k)

    if persist and updated_keys:
        _write_file(saved)
    return {"updated": updated_keys, "settings": get_public_settings()}
