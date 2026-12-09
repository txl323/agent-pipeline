---
name: file-analysis
description: 上传文件与文档分析技能。解析用户上传的文档（PDF/Word .docx/TXT/MD/JSON）并提供分段阅读与轻量关键词检索；若用户上传的是 CSV/Excel 表格，则引导直接复用其 artifact_ref 进行查数、画图与归因分析。当消息中带有『已上传附件』或用户要求分析上传文件时使用。
version: "1.0.0"
---
# 上传文件与文档分析技能（SOP）

针对用户上传的本地文件提供零向量库、高精度的分析能力。

## 标准作业流程（SOP）
1. **区分文件类型**：
   - **表格类附件（`kind="table"`，如 CSV / Excel）**：系统上传时已自动解析并分配 `artifact_ref`。**不要用本技能读原文**，请直接：
     - 用 `data-query` 的 `inspect_result(artifact_ref=...)` 查看明细；
     - 用 `data-analysis` 的 `analyze_distribution` / `analyze_variance` 做集中度、异常值或与数据库查询结果的对比归因；
     - 如用户要看图，可在回复时基于业务分析结果调用 `chart` 技能出图。
   - **文档类附件（`kind="document"`，如 PDF / Word / TXT / MD）**：
     - 若总段数 `chunk_count <= 5`（中短文档）：直接调用 `read_document(file_id, start_chunk=0, limit=5)` 通读全文，避免漏掉上下文；
     - 若总段数 `chunk_count > 5`（长文档）：先用 `read_document(file_id, start_chunk=0, limit=2)` 看开头目录/摘要，再用 `search_document(file_id, query=..., top_k=4)` 检索关键段落，回答时标注 `[段落 #idx]` 出处。
2. **交叉分析**：若用户问“对照这份文档/表格和业务库数据对比看看”，先读文件结论，再调 `data-query` 查业务库同口径指标做横向对比。

## 参数契约
- `read_document(file_id, start_chunk=0, limit=5)`：顺序读取文档段落（返回 `{ok, filename, total_chunks, chunks: [{idx, text}]}`）。
- `search_document(file_id, query, top_k=4)`：按关键词与词频相关性检索文档段落（返回最相关的段落及得分）。

## 输出约束
- 所有引用自文档的数字、条款或结论必须真实存在，严禁凭猜测补全；长文档回答时尽量标注对应段落编号。
