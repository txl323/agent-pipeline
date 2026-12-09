---
name: data-quality
version: 1.0.0
description: 数据质量与口径体检：对任意查询结果或上传表格（artifact_ref）自动检测空值率、主键/整行重复、数值负数与 IQR 异常值、日期断层，并输出 0-100 质量评分与修复建议。
---

# Data-Quality 数据质量体检指南

当用户询问「这份数据干净吗」「有没有缺数、重复或异常值」「先帮我做个数据质量检查」时，先调用本技能对 `artifact_ref` 做确定性体检。

## 工具说明

- **`audit_data_quality(artifact_ref, key_cols="", date_col="", check_outliers=True)`**
  - `artifact_ref`：待体检的数据集引用（来自 `query_data`、`free_query` 或上传的 CSV/Excel 文件）。
  - `key_cols`：可选，业务主键列名（多列用英文逗号分隔，如 `"so_number"` 或 `"material_code,warehouse"`），用于检测主键重复。
  - `date_col`：可选，日期列名；留空时自动识别 `YYYY-MM-DD` 格式列并检查日期断层（缺失天数）。
  - `check_outliers`：是否执行 IQR 异常值检测（默认 `True`）。

## 返回结果解读
- `quality_score`（0–100）与 `grade`（A/B/C/D）：综合完整度、唯一性与异常率得出。
- `issues`：按 `severity`（`high` / `medium` / `low`）排序的问题清单，可直接作为业务排查与数据治理待办。
- `column_profile`：每列空值数、空值率、唯一值数、类型与数值范围概览。
