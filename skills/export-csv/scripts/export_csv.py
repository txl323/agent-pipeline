"""export-csv 技能实现：查询结果导出为 CSV 文件（支持 artifact_ref 零重查复用与区域权限透传）。"""

from __future__ import annotations

import os
import re

_EXPORT_DIR = os.path.join(os.path.dirname(os.path.dirname(os.path.dirname(
    os.path.dirname(os.path.abspath(__file__))))), "exports")


def export_csv(sql: str = "", filename: str = "", plan_json: str = "",
               artifact_ref: str = "", _ctx: dict | None = None) -> dict:
    """导出查询结果为 CSV 文件：
    1. 优先支持 artifact_ref（直接复用刚查出的结果，零重查库）；
    2. 其次支持语义层 plan_json（自动下推区域权限）；
    3. 最后支持 SELECT SQL（受限用户禁用）。
    """
    import sys
    sys.path.insert(0, os.path.join(os.path.dirname(os.path.dirname(
        os.path.dirname(os.path.dirname(os.path.abspath(__file__))))), "skills", "data-query", "scripts"))
    from data_query import free_query, query_data, _get

    if artifact_ref:
        ref = artifact_ref.strip()
        cached = ((_ctx or {}).get("artifact_results") or {}).get(ref)
        if cached is not None:
            result = cached
        else:
            try:
                result = _get(f"/q/artifact/{ref}", {})
            except Exception as e:  # noqa: BLE001
                return {"ok": False, "error": f"读取 artifact 失败: {e}"}
    elif plan_json:
        result = query_data(plan_json, draw=False, _ctx=_ctx)
    elif sql:
        result = free_query(sql, "[]", draw=False, _ctx=_ctx)
    else:
        return {"ok": False, "error": "请提供 artifact_ref、plan_json 或 sql"}

    if not isinstance(result, dict) or result.get("ok") is False:
        return {"ok": False, "error": (result or {}).get("error", "查询失败")}
    columns = result.get("columns", [])
    rows = result.get("rows", [])
    if not columns:
        return {"ok": False, "error": "无可导出的列数据"}

    import secrets as _sec
    if not filename:
        m = re.search(r"from\s+([a-z_]+\.[a-z_0-9]+)", result.get("sql", "") or sql, re.I)
        base = m.group(1).replace(".", "_") if m else "export"
        import datetime as _dt
        filename = f"{base}_{_dt.datetime.now():%Y%m%d_%H%M%S}_{_sec.token_hex(3)}.csv"
    if not filename.endswith(".csv"):
        filename += ".csv"
    filename = os.path.basename(filename)
    os.makedirs(_EXPORT_DIR, exist_ok=True)
    path = os.path.join(_EXPORT_DIR, filename)
    if os.path.exists(path):
        stem, ext = os.path.splitext(filename)
        filename = f"{stem}_{_sec.token_hex(3)}{ext}"
        path = os.path.join(_EXPORT_DIR, filename)

    def _safe_csv_cell(val):
        """防 Excel CSV 公式注入：以 =/+/-/ @/Tab/CR 开头的字符串前缀单引号（纯数字保持原样）。"""
        if isinstance(val, str) and val and val[0] in ("=", "+", "-", "@", "\t", "\r"):
            return "'" + val
        return val

    import csv
    with open(path, "w", newline="", encoding="utf-8-sig") as f:
        w = csv.writer(f)
        w.writerow([_safe_csv_cell(c) for c in columns])
        w.writerows([[_safe_csv_cell(v) for v in r] for r in rows])
    return {"ok": True, "file": f"exports/{filename}",
            "download_url": f"/api/exports/{filename}",
            "row_count": len(rows), "columns": columns}
