# -*- coding: utf-8 -*-
"""部署前一键体检脚本（4C4G 生产环境上线自检）。

用法：
  python3 doctor.py            # 完整体检（含 .env、依赖、语义层、Skills、Harness 与 MySQL 连通）
  python3 doctor.py --offline  # 离线体检（跳过 MySQL 实连，适合 CI 或打包前校验）
"""
from __future__ import annotations

import argparse
import importlib.util
import os
import shutil
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))


def _check_python() -> tuple[str, str]:
    v = sys.version_info
    ok = (v.major, v.minor) >= (3, 10)
    return ("PASS" if ok else "FAIL", f"Python {v.major}.{v.minor}.{v.micro} (要求 >= 3.10)")


def _check_packages(offline: bool) -> tuple[str, str]:
    core = ["fastapi", "uvicorn", "pydantic", "pymysql", "yaml", "httpx", "openpyxl", "langgraph"]
    missing = []
    for pkg in core:
        if pkg in sys.modules:
            continue
        try:
            if importlib.util.find_spec(pkg) is None:
                missing.append(pkg)
        except ValueError:
            missing.append(pkg)
    if not missing:
        return "PASS", f"全部 {len(core)} 个核心 Python 依赖已就绪"
    status = "WARN" if offline else "FAIL"
    return status, f"缺少依赖: {', '.join(missing)}（执行 pip install -r requirements.txt）"


def _check_node() -> tuple[str, str]:
    node = shutil.which("node")
    if not node:
        return "WARN", "未检测到 node（Web 端不受影响，仅飞书 PNG 图表渲染需要 Node.js）"
    try:
        r = subprocess.run([node, "--version"], capture_output=True, text=True, timeout=5)
        return "PASS", f"Node.js {r.stdout.strip()}（支持飞书图表渲染与前端校验）"
    except Exception as e:  # noqa: BLE001
        return "WARN", f"node 检测异常: {e}"


def _check_env(offline: bool) -> tuple[str, str]:
    env_file = ROOT / ".env"
    if not env_file.is_file():
        return ("WARN" if offline else "FAIL"), "未找到 .env 文件（请复制 .env.example 为 .env 并填入配置）"
    # 轻量解析 .env（不依赖 python-dotenv）
    vals: dict[str, str] = {}
    for line in env_file.read_text(encoding="utf-8", errors="ignore").splitlines():
        s = line.strip()
        if not s or s.startswith("#") or "=" not in s:
            continue
        k, _, v = s.partition("=")
        vals[k.strip()] = v.strip().strip('"').strip("'")
    merged = {**vals, **os.environ}
    missing = [k for k in ("DB_HOST", "DB_USER") if not merged.get(k)]
    has_llm = bool(merged.get("DEEPSEEK_API_KEY") or merged.get("OPENAI_API_KEY") or merged.get("LLM_API_KEY"))
    notes = []
    if missing:
        notes.append(f"缺少 {', '.join(missing)}")
    if not has_llm:
        notes.append("未配置 LLM API Key（DEEPSEEK_API_KEY / OPENAI_API_KEY）")
    if not merged.get("AUTH_USER") and not merged.get("AUTH_USERS_JSON"):
        notes.append("未开启登录鉴权（生产建议配 AUTH_USERS_JSON + AUTH_TOKEN_SECRET）")
    if not notes:
        return "PASS", ".env 核心配置完整"
    sev = "WARN" if (offline or (not missing and has_llm)) else "FAIL"
    return sev, "；".join(notes)


def _check_semantic() -> tuple[str, str]:
    sem_path = ROOT / "semantic" / "semantic_v1.yaml"
    if not sem_path.is_file():
        return "FAIL", "缺少 semantic/semantic_v1.yaml"
    text = sem_path.read_text(encoding="utf-8")
    try:
        import yaml
        data = yaml.safe_load(text) or {}
        ds = len(data.get("datasources") or {})
        ms = len(data.get("metrics") or {})
        dims = len(data.get("dimensions") or {})
        return "PASS", f"semantic_v1.yaml 合法（{ds} 数据源 / {ms} 指标 / {dims} 维度）"
    except ModuleNotFoundError:
        return "PASS", f"semantic_v1.yaml 存在（{len(text)} 字节，未装 PyYAML 跳过语法解析）"
    except Exception as e:  # noqa: BLE001
        return "FAIL", f"semantic_v1.yaml 解析失败: {e}"


def _check_harness_and_skills() -> tuple[str, str]:
    import eval_harness
    rep = eval_harness.run_offline_replay()
    if rep["pass_rate"] == 100.0:
        return "PASS", f"离线 Harness 与 Skills 校验通过（{rep['passed']}/{rep['total']}）"
    return "FAIL", f"离线 Harness 校验未全过（{rep['passed']}/{rep['total']}）"


def _check_mysql(offline: bool) -> tuple[str, str]:
    if offline:
        return "PASS", "已跳过 MySQL 实连（--offline 模式）"
    host = os.environ.get("DB_HOST", "")
    if not host:
        return "WARN", "环境变量未加载 DB_HOST，跳过 MySQL 连通性测试"
    try:
        import pymysql
        conn = pymysql.connect(
            host=host,
            port=int(os.environ.get("DB_PORT", "3306")),
            user=os.environ.get("DB_USER", ""),
            password=os.environ.get("DB_PASSWORD", ""),
            connect_timeout=5,
        )
        with conn.cursor() as cur:
            cur.execute("SELECT 1")
        conn.close()
        return "PASS", f"MySQL ({host}) 连通正常"
    except Exception as e:  # noqa: BLE001
        return "FAIL", f"MySQL 连接失败: {e}"


def run_doctor(offline: bool = False) -> list[tuple[str, str, str]]:
    checks = [
        ("Python 版本", _check_python()),
        ("核心依赖", _check_packages(offline)),
        ("Node.js (飞书图表)", _check_node()),
        ("环境配置 (.env)", _check_env(offline)),
        ("语义层文件", _check_semantic()),
        ("Skills & Harness", _check_harness_and_skills()),
        ("MySQL 连通性", _check_mysql(offline)),
    ]
    return [(name, status, detail) for name, (status, detail) in checks]


def main() -> int:
    ap = argparse.ArgumentParser(description="Agent Pipeline 部署前一键体检")
    ap.add_argument("--offline", action="store_true", help="离线体检（跳过 MySQL 实连）")
    args = ap.parse_args()

    results = run_doctor(offline=args.offline)
    fails = 0
    warns = 0
    print("=== Agent Pipeline Doctor ===")
    for name, status, detail in results:
        if status == "FAIL":
            fails += 1
        elif status == "WARN":
            warns += 1
        print(f"[{status:4s}] {name}: {detail}")
    print(f"Summary: {len(results) - fails - warns} PASS, {warns} WARN, {fails} FAIL")
    return 1 if fails else 0


if __name__ == "__main__":
    raise SystemExit(main())
