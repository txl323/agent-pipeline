---
name: data-query
description: 业务数据查询技能。支持销售/采购/库存单指标与多指标同查、Top N 排序、同环比与自定义日期区间、按用户口径公式计算、库表结构探索及已有 artifact_ref 二次筛选复用。不用于公网检索或文件导出。
version: "1.0.0"
---
# 业务数据查询技能（SOP + Few-shot 范例）

通过数据查询服务（`datasvc`，HTTP API `http://127.0.0.1:8005`）访问只读业务库 `bom_system` / `mdm_platform` / `sap_mock`。SQL 编译、权限下推与 EXPLAIN 护栏均在服务端完成。

## 标准作业流程（SOP）
1. **识别意图**：
   - 问“有哪些表/字段/数据范围” → `explore_schema` / `table_stats`；
   - 问“已有结果里某一项是多少/看后 20 行” → `inspect_result(artifact_ref=...)`，**绝不重查数据库**；
   - 问预设业务指标（销售额/订单数/销量/采购额/采购单数/库存量）或用户已说明算法的指标 → **直接调用 `query_data`，不要反问**；
   - 仅当遇到语义层未定义且用户未说明算法的指标（如自定毛利率、复购率）时，才反问让用户描述怎么算（回复末尾加 `【待确认】`）。
2. **一次规划**：复合问题（如“对比各区域销售额，同时看按周趋势和 Top 5 物料”）应在同一轮规划好 2~3 次 `query_data` 并依次执行，系统支持一轮最多展示 **4 张不同维度的图表**。
3. **优先语义层，慎用 `free_query`**：
   - 同数据源单指标、多指标、Top N、自定义日期区间、同环比、用户确认后的公式（`custom_metrics`）全部走 `query_data`；
   - 仅跨多张事实表 JOIN 或查主数据明细时才使用 `free_query`（注意受限区域用户禁用 `free_query`）。

## 参数契约（详细字段以已内联的 `references/plan_schema.md` 为准）
- `query_data(plan_json, draw=true, chart_type="auto")`
- `inspect_result(artifact_ref, offset=0, limit=20, filter_col="", filter_val="")`
- `free_query(sql, params_json="[]", draw=true, chart_type="auto")`
- `explore_schema(database="", table="")` / `table_stats(database, table)`

## 高质量 Plan JSON 范例（Few-shot）

### 范例 1：多指标同查 + Top N 排序（“销售额最高的 5 个物料及其订单数”）
```json
{
  "metrics": ["sales_amount", "sales_orders"],
  "dimensions": ["material"],
  "order_by": {"field": "sales_amount", "direction": "desc"},
  "limit": 5,
  "time_macro": "all"
}
```

### 范例 2：垫底排行 + 任意自定义日期区间（`date_range` 支持任意合法 `YYYY-MM-DD` 起止日，不受预设时间宏限制）
```json
{
  "metric": "sales_qty",
  "dimensions": ["material"],
  "date_range": ["YYYY-MM-01", "YYYY-MM-15"],
  "order_by": {"field": "sales_qty", "direction": "asc"},
  "limit": 5
}
```

### 范例 3：同环比同期对齐（“各区域本月销售额环比”）
```json
{
  "metric": "sales_amount",
  "dimensions": ["customer_region"],
  "compare": "mom"
}
```
> 返回的 `compare` 字段包含两期对齐日期 `periods` 及代码算好的 `current` / `previous` / `growth_pct`，严禁自己心算；`growth_pct` 为 `null` 时如实说明上期无数据。

### 范例 4：任意双期对比（支持任意两个 `date_range` 或时间宏对比）
```json
{
  "metric": "sales_amount",
  "dimensions": ["channel"],
  "compare": {
    "current": ["YYYY-MM-01", "YYYY-MM-15"],
    "previous": ["YYYY-MM-16", "YYYY-MM-31"],
    "label": "11月上半月 vs 10月下半月"
  }
}
```

### 范例 5：用户确认口径后的动态计算公式（用户说“客单价按销售额除以订单数算”）
```json
{
  "datasource": "sales",
  "custom_metrics": [
    {"name": "avg_order_value", "formula": "ROUND(sales_amount / NULLIF(sales_orders, 0), 2)"}
  ],
  "dimensions": ["customer_region"],
  "order_by": {"field": "avg_order_value", "direction": "desc"}
}
```

### 范例 6：按周/按月趋势（`order_week` / `order_month`）
```json
{
  "metric": "sales_amount",
  "dimensions": ["order_week"],
  "time_macro": "all"
}
```

## 常见错误与修正对照（Anti-patterns）
| 错误现象 | 原因 | 正确修正 |
|---|---|---|
| `未知维度: material_name` | 混淆语义维度名与物理列名 | `query_data` 用 `material`；仅 `free_query` 写 SQL 时用 `so.material_name` |
| `多指标查询要求同一数据源` | 混查 `sales_amount` 与 `purchase_amount` | 拆成两次 `query_data` 分别查询 |
| `操作符不允许: like` | `op` 小写 | 过滤操作符必须大写（`=`, `IN`, `LIKE`） |
| 查出来 0 行 | 时间范围超出数据区间 | 先调用 `table_stats("sap_mock", "sap_sales_orders")` 确认真实日期边界再重查 |

## 输出约束
- 所有数值必须来自工具返回或统计摘要，严禁编造或外推未返回的行；
- 结果 ≤ 20 行时逐项列全，禁止用“第五名”“其余”等模糊指代；
- 画图规则：分布/趋势/对比多行数据 `draw=true`；单值/结构探索/中间步骤 `draw=false`（单行指标系统会自动展示 KPI 卡片）。
