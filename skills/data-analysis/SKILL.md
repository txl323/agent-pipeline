---
name: data-analysis
description: 深度数据分析与归因诊断技能。基于已有查询结果（artifact_ref）用代码确定性计算集中度/帕累托占比、异常值检测（IQR/Z-score）与双期涨跌贡献度拆解。当用户问『为什么涨/跌』『核心拉动因素』『是否存在异常/离群值』『头部集中度/二八分布』时使用；普通查数请用 data-query。
---
# 深度数据分析与归因诊断技能

对 `data-query` 已查出的结果（通过 `artifact_ref`）进行确定性 Python 统计分析，避免大模型心算出错。

## 适用场景
- **分布与异常诊断**：帕累托集中度（头部 Top N 占比）、均值/中位数/标准差、异常波动点检测
- **涨跌归因拆解**：对比两期数据（`current_ref` vs `previous_ref`），计算各维度（如物料/客户/区域）对整体增减量的贡献度，定位最大拉动项与最大拖累项
- **不适用**：原始数据查询（先用 `data-query` 获取 `artifact_ref`）

## 参数契约
- **analyze_distribution(artifact_ref, value_col="", dim_col="", top_n=5)**：
  - `artifact_ref`：已有查询结果引用 ID
  - `value_col` / `dim_col`：可选，留空自动识别首个数值列与维度列
  - 返回：`{ok, total, mean, median, std, pareto: {top3_pct, top5_pct, top20pct_share}, top_items, bottom_items, anomalies}`
- **analyze_variance(current_ref, previous_ref, dim_col="", value_col="", top_n=5)**：
  - `current_ref` / `previous_ref`：本期与对比期查询结果的 `artifact_ref`
  - 返回：`{ok, current_total, previous_total, total_delta, total_growth_pct, top_positive_drivers, top_negative_drags}`

## 输出约束
- 所有占比、均值、贡献度与异常点均以工具返回值为准，严禁自行估算
