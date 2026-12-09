---
name: supply-chain-bom
version: 1.0.0
description: 供应链 BOM 物料清单分析：支持多级 BOM 展开与含损耗用量核算、物料反查（Where-Used）影响范围评估，以及结合实时库存的齐套缺料与最大可生产套数测算。
---

# Supply-Chain BOM 技能指南

本技能直接对接业务库中的 `bom_system`（`bom_headers`、`bom_items`）、`sap_mock`（`sap_inventory`、`sap_sales_orders`）与 `mdm_platform`（`md_materials`），提供确定性的 BOM 多级递归展开、反查与缺料预警。

## 工具清单与调用时机

1. **`explode_bom(product_or_bom, build_qty=1.0, max_depth=5)`**
   - 适用场景：用户询问「某产品的 BOM 清单是什么」「生产 N 台需要多少原材料」「按损耗率展开用料」。
   - 参数说明：
     - `product_or_bom`：BOM 编码（如 `BOM-001`）、成品物料编码或成品名称关键字。
     - `build_qty`：计划生产数量（默认 1.0）。
     - `max_depth`：最大展开层级（默认 5，防循环依赖）。
   - 返回：展开后的平铺物料汇总（含净需求与含损耗毛需求）及树形层级结构。

2. **`where_used(material_code, max_depth=5)`**
   - 适用场景：用户询问「某原材料/子件用在了哪些成品中」「某料停产/涨价会影响哪些产品与订单」。
   - 参数说明：
     - `material_code`：原材料或半成品编码（也支持名称关键字模糊匹配）。
     - `max_depth`：向上反查最大层级（默认 5）。
   - 返回：受影响的直接/间接上级 BOM 与成品清单，以及近 30 天关联销售订单规模。

3. **`check_bom_shortage(product_or_bom, build_qty=100.0, warehouse="")`**
   - 适用场景：用户询问「现在库存够不够生产 N 套某产品」「缺哪些料」「最多能齐套生产多少套」。
   - 参数说明：
     - `product_or_bom`：BOM 编码、成品编码或名称关键字。
     - `build_qty`：计划生产套数（默认 100.0）。
     - `warehouse`：可选，限定特定仓库；留空则汇总全部仓库库存。
   - 返回：齐套状态、`max_buildable_qty`（瓶颈制约下的最大可生产套数）、缺料明细与瓶颈 Top 物料。

## 回答规范
- 明确说明是否已计入 BOM 损耗率（`scrap_rate`）。
- 缺料分析必须优先给出**最大可齐套生产套数**与前 3 个核心瓶颈物料，再列出完整缺料表。
- 若 BOM 存在循环引用（`cycle_detected: true`），须在风险提示中明确指出。
