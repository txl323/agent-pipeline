---
name: export-excel
version: 1.0.0
description: 将一份或多份查询结果（artifact_ref）导出为带样式的多 Sheet Excel（.xlsx）报表，自动含概览汇总页、表头配色、冻结首行、自动列宽与公式注入防护。
---

# Export-Excel 技能指南

当用户要求「导出 Excel」「做成表格发给我」「把多个维度结果合并到一个工作簿（多 Sheet）」时，使用本技能生成 `.xlsx` 文件并返回下载链接。

## 工具说明

- **`export_excel(artifact_refs, sheet_names="", filename="", title="", include_summary=True)`**
  - `artifact_refs`：单个 `artifact_ref` 字符串，或多个 `artifact_ref` 组成的列表 / 逗号分隔字符串（例如 `"ref_a,ref_b"`）。推荐直接复用本轮 `query_data`、`free_query` 或分析工具返回的 `artifact_ref`，零重查库。
  - `sheet_names`：可选，对应每个结果集的 Sheet 名称（列表或逗号分隔字符串，自动清洗 Excel 非法字符并截断至 31 字符）。
  - `filename`：可选，导出文件名（自动补 `.xlsx`，重名时自动加随机后缀防覆盖）。
  - `title`：可选，写入「概览」页的报表标题。
  - `include_summary`：是否自动在首个工作表生成「概览」汇总页（默认 `True`）。

## 安全与格式保障
- 内置防公式注入清洗（以 `=`, `+`, `-`, `@`, `\t`, `\r` 开头的字符串自动转义，纯数字保持原样）。
- 自动应用深蓝表头、斑马纹、数字千分位格式、首行冻结与自动筛选。
- 返回 `download_url`（如 `/api/exports/xxx.xlsx`），在回答中直接提供可点击的 Markdown 下载链接。
