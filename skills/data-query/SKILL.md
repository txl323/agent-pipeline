---
name: data-query
description: 业务数据查询技能。支持销售/采购/库存单指标与多指标同查、Top N 排序、同环比与自定义日期区间、按用户口径公式计算、库表结构探索及已有 artifact_ref 二次筛选复用。不用于公网检索或文件导出。
---
# 数据查询技能

通过数据查询服务（datasvc，HTTP API http://127.0.0.1:8005）访问业务库。SQL 编译与守门是服务内部实现细节，本技能只发 HTTP 请求。

## 适用场景
- 业务指标问题：销售额/订单数/销售数量/采购额/采购订单数/库存量（单值、分组、对比、趋势）
- 结构探索：『有什么数据/什么表/什么字段/数据范围多少条』
- 表统计速查：行数/时间范围/维度基数
- 不适用：业务库之外的外部信息（用 web-search 技能）、导出文件（用 export-csv 技能）

## 前置条件
- 数据查询服务 datasvc 已在 127.0.0.1:8005 运行（脚本内部处理，无需检查）
- 业务三库只读：bom_system / mdm_platform / sap_mock
- 数据时间范围 2026-10-24 ~ 2026-11-23

## 工作流程
1. 判断问题类型：结构类 → explore_schema/table_stats；指标类 → query_data（优先）或 free_query
2. 一次规划好需要的全部查询再执行，不要查一步看一步
3. 同一会话已查到的数据直接复用，严禁对同一数据反复查询
4. 优先用一次查询拿到全部所需数据（如带占比的分组查询），避免先查总量再逐个查明细

## 参数契约
完整契约（合法指标/维度/过滤字段/时间宏/物理列名映射）以 `references/plan_schema.md` 为唯一真相——由语义层 semantic_v1.yaml 自动生成（sync_semantic --apply/--rollback 会重生成），不要在本文件重复罗列字段。

- **query_data(plan_json, draw, chart_type)**：Plan JSON 语义层查询，口径有保障，优先使用
  - 支持单指标 `metric` 或同数据源多指标 `metrics: ["sales_amount", "sales_orders"]`
  - 支持 `order_by: {"field": ..., "direction": "asc"|"desc"}`、`limit: N`（Top N / 垫底排行）与 `date_range: ["YYYY-MM-DD", "YYYY-MM-DD"]`
  - metric / dimensions / filters / time_macro 的合法取值：一律以 plan_schema.md 为准（支持 order_date / order_week / order_month）
  - filters 形如 [{field, op, value}]，field 须在 plan_schema.md 过滤字段白名单内
  - draw：分布/趋势/占比/对比类多行数据 true；结构/单值/清单 false
  - chart_type：bar/pie/line/auto
- **free_query(sql)**：受控 SELECT，表必须带库名前缀（如 sap_mock.sap_sales_orders）。注意：material 是语义层合法维度，物理列名是 material_name
- **explore_schema(database, table)**：库表结构探索，database 限 bom_system/mdm_platform/sap_mock
- **table_stats(database, table)**：行数/时间范围（自动识别日期列）/低基数字段去重数

## 决策规则
1. 语义层能表达（指标+维度+过滤都在 plan_schema.md 内）→ query_data（口径有保障，优先）
2. 同环比问题（环比/同比/比上月/比去年/增长多少）：单次 query_data 即可——在 plan JSON 中加 "compare": "mom"（环比）或 "compare": "yoy"（同比），time_macro 任意填（服务端自动按口径覆盖）。结果里会带 compare 字段：periods（两期实际日期范围）+ 按维度对齐的 current/previous/growth_pct（增幅百分比由代码计算，不要自己心算）。口径为同期对齐：本月 1 日至今 vs 上月同天数（mom）或去年同月同天数（yoy），回复时须带上两期日期范围说明口径；growth_pct 为 null 表示上期无数据或为 0（如同比去年同期早于数据起点），不得编造
3. **已知 vs 未知指标边界**：语义层已定义的指标、以及用户已在问题中写明算法或本会话已确认口径的指标，**一律直接查数计算，不要反问**；**仅当**遇到语义层未定义且口径未知的指标时，才反问请用户描述怎么算（回复末尾加 `【待确认】`）。拿到用户算法后，同数据源直接转 `query_data` 的 `datasource` + `custom_metrics: [{"name": "...", "formula": "..."}]` 自动计算出数，跨事实表再走 `free_query` 或分步计算
4. 不确定数据结构 → 先 explore_schema 再回来查询
5. 用户问法有歧义（没说清指标/时间范围/对象）→ 先用选项式反问澄清，不要猜测

## 失败处理
- query_data 返回 ok=false：根据 error 提示修正后重试（换指标名/维度名/操作符大写）
- free_query 被守门拦截：按提示调整 SQL（加过滤条件/加 LIMIT/换白名单内的表）
- 工具失败时换写法再试，不要原样重试

## 输出约束
- 所有数字必须来自工具返回结果，严禁编造
- 查询结果已自动图表化展示给用户，回复默认只写 3-5 句关键结论与解读，不重复输出数据明细
- 对比类问题主动覆盖隐含关注点（谁最高谁最低/差距多大/是否异常）
- 结果只有一行时系统不生成图表，须向用户解释原因并建议可画图的替代问法
- 结果 ≤ 20 行时必须逐项列全每一条（名称+数值），禁止用『第五名』『其余』『另一个』等模糊指代代替未列出的项

## 资源引用
- `references/plan_schema.md`：合法指标/维度/过滤字段/时间宏/物理列名映射（参数契约唯一真相）
- 脚本：`scripts/data_query.py`（HTTP 客户端，调用 http://127.0.0.1:8005）
