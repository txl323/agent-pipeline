"""export-excel 技能实现：支持多 Sheet、自动样式、概览汇总页与公式注入防护的 .xlsx 导出。"""
from __future__ import annotations

import datetime as _dt
import os
import re
import secrets as _sec
import sys

_ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))))
_EXPORT_DIR = os.path.join(_ROOT, "exports")
_INVALID_SHEET_RE = re.compile(r"[:\\/?*\[\]]")


def _safe_excel_cell(val):
    """防 Excel 公式注入：以 =/+/-/@/Tab/CR 开头的字符串前缀单引号，纯数字保持原样。"""
    if isinstance(val, str) and val and val[0] in ("=", "+", "-", "@", "\t", "\r"):
        return "'" + val
    return val


def _clean_sheet_name(name: str, fallback: str, used: set[str]) -> str:
    s = _INVALID_SHEET_RE.sub("_", (name or "").strip())[:31] or fallback
    base = s[:28]
    cand = s
    idx = 2
    while cand in used:
        cand = f"{base}_{idx}"
        idx += 1
    used.add(cand)
    return cand


def _load_artifact(ref: str, ctx: dict | None) -> dict:
    ref = (ref or "").strip()
    if not ref:
        return {"ok": False, "error": "artifact_ref 不能为空"}
    cached = ((ctx or {}).get("artifact_results") or {}).get(ref)
    if cached is not None:
        return cached
    dq_dir = os.path.join(_ROOT, "skills", "data-query", "scripts")
    if dq_dir not in sys.path:
        sys.path.insert(0, dq_dir)
    from data_query import _get  # noqa: WPS433
    try:
        return _get(f"/q/artifact/{ref}", {})
    except Exception as e:  # noqa: BLE001
        return {"ok": False, "error": f"读取 artifact({ref}) 失败: {e}"}


def _parse_list_arg(val) -> list[str]:
    if isinstance(val, list):
        return [str(x).strip() for x in val if str(x).strip()]
    if isinstance(val, str):
        return [x.strip() for x in val.split(",") if x.strip()]
    return []


def export_excel(
    artifact_refs: str | list[str],
    sheet_names: str | list[str] = "",
    filename: str = "",
    title: str = "",
    include_summary: bool = True,
    _ctx: dict | None = None,
) -> dict:
    """将一份或多份查询结果导出为带样式的多 Sheet Excel (.xlsx) 文件。
    - artifact_refs: 单个 artifact_ref 或逗号分隔/列表形式的多个 artifact_ref
    - sheet_names: 可选，对应每个结果集的 Sheet 名（逗号分隔或列表）
    - filename: 可选，导出文件名（自动补 .xlsx 后缀）
    - title: 可选，写入概览页的报表标题
    - include_summary: 是否生成「概览」首表（默认 True）
    """
    from openpyxl import Workbook
    from openpyxl.styles import Alignment, Border, Font, PatternFill, Side
    from openpyxl.utils import get_column_letter

    refs = _parse_list_arg(artifact_refs)
    if not refs:
        return {"ok": False, "error": "请提供至少一个 artifact_ref"}
    names = _parse_list_arg(sheet_names)

    datasets: list[tuple[str, list[str], list[list]]] = []
    used_sheets: set[str] = set()
    if include_summary:
        used_sheets.add("概览")

    for i, ref in enumerate(refs):
        res = _load_artifact(ref, _ctx)
        if not isinstance(res, dict) or res.get("ok") is False:
            return {"ok": False, "error": (res or {}).get("error", f"读取 {ref} 失败")}
        cols = list(res.get("columns") or [])
        rows = list(res.get("rows") or [])
        if not cols:
            return {"ok": False, "error": f"结果集 {ref} 无可导出的列数据"}
        sname = _clean_sheet_name(names[i] if i < len(names) else f"数据表{i + 1}", f"数据表{i + 1}", used_sheets)
        datasets.append((sname, cols, rows))

    wb = Workbook()
    header_fill = PatternFill(start_color="1F4E78", end_color="1F4E78", fill_type="solid")
    header_font = Font(name="Calibri", size=11, bold=True, color="FFFFFF")
    zebra_fill = PatternFill(start_color="F7F9FC", end_color="F7F9FC", fill_type="solid")
    title_font = Font(name="Calibri", size=14, bold=True, color="1F4E78")
    body_font = Font(name="Calibri", size=10)
    thin_side = Side(style="thin", color="D9E1F2")
    cell_border = Border(left=thin_side, right=thin_side, top=thin_side, bottom=thin_side)

    summary_rows: list[list] = []
    first_sheet_used = False

    if include_summary:
        ws_sum = wb.active
        ws_sum.title = "概览"
        first_sheet_used = True
    else:
        ws_sum = None

    total_rows = 0
    for sname, cols, rows in datasets:
        ws = wb.active if not first_sheet_used else wb.create_sheet(title=sname)
        ws.title = sname
        first_sheet_used = True
        total_rows += len(rows)

        # 写表头
        ws.append([_safe_excel_cell(c) for c in cols])
        for ci in range(1, len(cols) + 1):
            cell = ws.cell(row=1, column=ci)
            cell.fill = header_fill
            cell.font = header_font
            cell.alignment = Alignment(horizontal="center", vertical="center")
            cell.border = cell_border
        ws.row_dimensions[1].height = 24

        # 写数据行 + 统计各数值列合计
        col_widths = [max(10, min(48, len(str(c)) * 2 + 4)) for c in cols]
        num_sums: dict[int, float] = {}
        num_counts: dict[int, int] = {}

        for r_idx, row in enumerate(rows, start=2):
            safe_row = []
            for ci in range(len(cols)):
                val = row[ci] if ci < len(row) else None
                safe_val = _safe_excel_cell(val)
                safe_row.append(safe_val)
                if isinstance(val, (int, float)) and not isinstance(val, bool):
                    num_sums[ci] = num_sums.get(ci, 0.0) + float(val)
                    num_counts[ci] = num_counts.get(ci, 0) + 1
                disp_len = len(str(safe_val)) if safe_val is not None else 0
                if disp_len + 4 > col_widths[ci]:
                    col_widths[ci] = min(48, disp_len + 4)
            ws.append(safe_row)
            is_zebra = (r_idx % 2 == 1)
            for ci in range(1, len(cols) + 1):
                cell = ws.cell(row=r_idx, column=ci)
                cell.font = body_font
                cell.border = cell_border
                if is_zebra:
                    cell.fill = zebra_fill
                v = cell.value
                if isinstance(v, float):
                    cell.number_format = "#,##0.00"
                    cell.alignment = Alignment(horizontal="right")
                elif isinstance(v, int) and not isinstance(v, bool):
                    cell.number_format = "#,##0"
                    cell.alignment = Alignment(horizontal="right")

        for ci, w in enumerate(col_widths, start=1):
            ws.column_dimensions[get_column_letter(ci)].width = w
        ws.freeze_panes = "A2"
        if rows:
            ws.auto_filter.ref = f"A1:{get_column_letter(len(cols))}{len(rows) + 1}"

        # 记录概览指标
        kpi_parts = []
        for ci, s_val in list(num_sums.items())[:3]:
            if num_counts.get(ci, 0) > 0:
                kpi_parts.append(f"{cols[ci]}合计: {s_val:,.2f}")
        summary_rows.append([sname, len(rows), len(cols), " | ".join(kpi_parts) or "-"])

    if ws_sum is not None:
        ws_sum["A1"] = _safe_excel_cell(title or "数据分析导出报表")
        ws_sum["A1"].font = title_font
        ws_sum["A2"] = f"导出时间：{_dt.datetime.now():%Y-%m-%d %H:%M:%S}"
        ws_sum["A2"].font = Font(name="Calibri", size=10, color="595959")
        headers = ["工作表名称", "数据行数", "列数", "关键数值列合计"]
        ws_sum.append([])
        ws_sum.append(headers)
        for ci in range(1, 5):
            c = ws_sum.cell(row=4, column=ci)
            c.fill = header_fill
            c.font = header_font
            c.border = cell_border
            c.alignment = Alignment(horizontal="center")
        for r_idx, srow in enumerate(summary_rows, start=5):
            ws_sum.append(srow)
            for ci in range(1, 5):
                c = ws_sum.cell(row=r_idx, column=ci)
                c.font = body_font
                c.border = cell_border
        for ci, w in enumerate([22, 12, 10, 48], start=1):
            ws_sum.column_dimensions[get_column_letter(ci)].width = w

    if not filename:
        filename = f"report_{_dt.datetime.now():%Y%m%d_%H%M%S}_{_sec.token_hex(3)}.xlsx"
    if not filename.lower().endswith(".xlsx"):
        filename += ".xlsx"
    filename = os.path.basename(filename)
    os.makedirs(_EXPORT_DIR, exist_ok=True)
    path = os.path.join(_EXPORT_DIR, filename)
    if os.path.exists(path):
        stem, ext = os.path.splitext(filename)
        filename = f"{stem}_{_sec.token_hex(3)}{ext}"
        path = os.path.join(_EXPORT_DIR, filename)

    wb.save(path)
    return {
        "ok": True,
        "file": f"exports/{filename}",
        "download_url": f"/api/exports/{filename}",
        "sheets": ([ws_sum.title] if ws_sum is not None else []) + [d[0] for d in datasets],
        "sheet_count": len(datasets) + (1 if ws_sum is not None else 0),
        "total_rows": total_rows,
    }
