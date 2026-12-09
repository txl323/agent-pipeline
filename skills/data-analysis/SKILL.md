---
name: data-analysis
description: 深度数据分析与归因诊断技能。基于已有查询结果（artifact_ref）用代码确定性计算集中度/帕累托占比、异常值检测（IQR/Z-score）与双期涨跌贡献度拆解。当用户问『为什么涨/跌』『核心拉动因素』『是否存在异常/离群值』『头部集中度/二八分布』时使用；普通查数请用 data-query。
version: "1.0.0"
---
# 深度数据分析与归因诊断技能（标准 SOP）

基于 `data-query` 已返回的 `artifact_ref`，通过确定性 Python 统计脚本完成集中度、异常值与双期贡献度拆解，彻底杜绝大模型心算偏差。

## 4 步标准归因 SOP（回答“为什么涨/跌”）
1. **先定性总量**：确认总体增减额与涨跌幅（可用 `query_data` 带 `compare` 或分别查两期）。
2. **拆解主维度**：用 `data-query` 按核心业务维度（通常先按 `customer_region` 或 `material`，必要时再按 `channel` / `customer`）分别查出**本期（`current_ref`）**与**对比期（`previous_ref`）**两份结果（中间查询设 `draw=false`，最终展示图设 `draw=true`）。
3. **代码归因与异常扫描**：
   - 调用 `analyze_variance(current_ref, previous_ref, dim_col=..., value_col=...)` 计算每个维度的 `delta`（绝对变化）与 `contribution_pct`（对总变化的贡献占比）；
   - 调用 `analyze_distribution(current_ref)` 扫描头部集中度与异常离群点。
4. **按影响排序输出**：先说总体变化，再列 **Top 2~3 最大正向拉动项**与 **Top 2~3 最大负向拖累项**，最后给出聚焦业务动作。

## 解读参考阈值（辅助判断，不编造）
- **集中度判断**：`top20pct_share >= 70%` 属于高度集中（典型二八效应，存在单点依赖风险）；`top3_pct >= 60%` 需提示头部依赖。
- **异常值判断**：`anomalies` 列表由 IQR（1.5 倍四分位距）与 `|z_score| >= 2.0` 共同检出，汇报时务必带上实际数值与方向（偏高/偏低）。
- **贡献度解读**：`contribution_pct` 可能大于 `100%` 或为负数（当正向拉动与负向拖累同时存在且相互抵消时），向用户解释时用“正向拉动 +X（对冲了负向拖累）”更易懂。

## 参数契约
- `analyze_distribution(artifact_ref, value_col="", dim_col="", top_n=5)`
- `analyze_variance(current_ref, previous_ref, dim_col="", value_col="", top_n=5)`

- `analyze_price_volume(current_amount, current_qty, previous_amount, previous_qty)`：量价双因素闭合拆解（区分“卖得更多”还是“卖得更贵”，输出量变影响、价变影响及各自贡献占比）；若需进一步定位原因，可在发现核心拖累区域后追加下钻该区域的物料/客户维度。
- `analyze_trend_correlation(artifact_ref, x_col="", y_col="", y2_col="", forecast_periods=3)`：时序线性回归斜率/R² 趋势外推预测，以及双指标 Pearson 相关系数分析
- `analyze_mix_shift(current_ref, previous_ref, dim_col="", value_col="")`：两期结构占比变动分析（百分点 `pp` 变动，定位份额扩张与萎缩项）
- `join_compare(actual_ref, target_ref, join_key="", actual_col="", target_col="")`：跨源联合对比（如业务库实际销售额/库存 × 上传 Excel 目标表/安全库存表），自动计算每项达成率（%）、差额与达标/落后清单
