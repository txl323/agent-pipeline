---
name: export-csv
description: 数据导出技能。优先复用已有 artifact_ref 零重查导出 CSV（也支持 plan_json/SELECT），返回可下载链接。仅当用户明确要求导出/下载/保存文件时加载；仅查看数据或排名时禁止触发。
version: "1.0.0"
---
# 数据导出技能

## 适用场景
- 用户明确要求导出/下载/保存明细数据为文件时使用
- 不适用：普通数据查询（用 data-query 技能）、外部信息检索（用 web-search 技能）
- 注意：用户未明确要求导出时不要加载本技能

## 工作流程
1. **已有结果优先复用**：如果刚刚已经查出了目标数据，直接把该次查询返回的 `artifact_ref` 传给 `export_csv(artifact_ref=..., filename=...)`，无需重查数据库
2. **需要新查询时**：优先传语义层 `plan_json`（自动下推区域权限）；仅无权限限制且语义层无法表达时才传 `sql`
3. 回复中向用户提供下载链接（`download_url`）、导出行数与列名，不要暴露服务器绝对路径

## 参数契约
- **export_csv(artifact_ref, plan_json, sql, filename)**（前三者任选其一，按 `artifact_ref > plan_json > sql` 优先）：
  - `artifact_ref`：已有查询结果的引用 ID（推荐，零重查）
  - `plan_json`：语义层 Plan JSON（自动受区域权限保护）
  - `sql`：单条 SELECT 语句（带库名前缀，受限区域用户禁用）
  - `filename`：可选，不含路径（自动补 `.csv`）
  - 返回：`{ok, file, download_url, row_count, columns}`

## 决策规则
1. 【显式触发门槛】仅当用户明确提出导出/下载/保存 CSV 时才可调用
2. 导出意图模糊时，先反问确认是否需要 CSV 文件
3. 文件名尽量使用有业务含义的短名称（如 `华东各物料销售额.csv`）

## 输出约束
- 回复中必须给出 `download_url`（如 `/api/exports/xxx.csv`）、导出行数与列名，严禁暴露服务器本地绝对路径
