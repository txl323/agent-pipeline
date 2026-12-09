---
name: chart
description: 高级定制图表技能（Vega-Lite）。仅在需要双轴图、热力图、箱线图、分面多图或用户明确要求定制图型/换图时加载；常规单指标柱/折/饼图由 query_data(draw=true) 自动渲染，无需加载本技能。
version: "1.0.0"
---
# 高级定制图表技能（Vega-Lite 生产模板库）

输入：已有查询结果（默认最近一次，或多图场景下显式指定 `artifact_ref`）+ 定制图表诉求。
输出：不含 `data` 字段的声明式 Vega-Lite JSON，由 `validate_inject(spec_json, artifact_ref="")` 校验列名并注入真实数据、自适应宽度与现代主题配色。

## 核心铁律
1. **严禁写 `data` 字段与任何业务数字**——数据全部由系统从 `artifact_ref` 自动注入；
2. **`encoding.field` 必须是结果集 `columns` 中真实存在的列名**（校验失败时请根据返回的 `columns` 列表立刻修正重试）；
3. **多图精准绑定**：若本轮执行了多次 `query_data`，调用 `validate_inject` 时务必传入对应查询的 `artifact_ref`，避免覆盖错图表；
4. **始终加 `tooltip`**，让鼠标悬停可精确读取维度名与千分位数值。

## 5 套开箱即用的生产模板

### 模板 1：排序水平柱状图（适合 Top N 排名、中文长名称不重叠）
```json
{
  "mark": {"type": "bar", "cornerRadiusEnd": 4},
  "encoding": {
    "y": {"field": "material", "type": "nominal", "sort": "-x", "title": "物料"},
    "x": {"field": "sales_amount", "type": "quantitative", "title": "销售额", "axis": {"format": ",.0f"}},
    "color": {"field": "sales_amount", "type": "quantitative", "legend": null, "scale": {"scheme": "blues"}},
    "tooltip": [
      {"field": "material", "type": "nominal", "title": "物料"},
      {"field": "sales_amount", "type": "quantitative", "title": "销售额", "format": ",.2f"}
    ]
  }
}
```

### 模板 2：带面积渐变的趋势折线图（适合按日/周/月走势）
```json
{
  "mark": {"type": "area", "line": {"color": "#4a6cf7", "strokeWidth": 2.5}, "point": true, "opacity": 0.18},
  "encoding": {
    "x": {"field": "order_month", "type": "ordinal", "title": "月份"},
    "y": {"field": "value", "type": "quantitative", "title": "销售额", "axis": {"format": ",.0f"}},
    "tooltip": [
      {"field": "order_month", "type": "ordinal", "title": "月份"},
      {"field": "value", "type": "quantitative", "title": "销售额", "format": ",.2f"}
    ]
  }
}
```

### 模板 3：双轴柱折组合图（量纲不同的双指标：销售额 + 订单数）
```json
{
  "layer": [
    {
      "mark": {"type": "bar", "opacity": 0.85, "cornerRadiusTopLeft": 4, "cornerRadiusTopRight": 4, "color": "#4a6cf7"},
      "encoding": {
        "x": {"field": "customer_region", "type": "nominal", "title": "区域"},
        "y": {"field": "sales_amount", "type": "quantitative", "title": "销售额", "axis": {"format": ",.0f"}},
        "tooltip": [
          {"field": "customer_region", "type": "nominal", "title": "区域"},
          {"field": "sales_amount", "type": "quantitative", "title": "销售额", "format": ",.2f"}
        ]
      }
    },
    {
      "mark": {"type": "line", "point": {"filled": true, "size": 65}, "color": "#f59e0b", "strokeWidth": 2.5},
      "encoding": {
        "x": {"field": "customer_region", "type": "nominal"},
        "y": {"field": "sales_orders", "type": "quantitative", "title": "订单数"},
        "tooltip": [
          {"field": "customer_region", "type": "nominal", "title": "区域"},
          {"field": "sales_orders", "type": "quantitative", "title": "订单数", "format": ",.0f"}
        ]
      }
    }
  ],
  "resolve": {"scale": {"y": "independent"}}
}
```

### 模板 4：二维热力矩阵图（区域 × 渠道 / 区域 × 物料）
```json
{
  "mark": "rect",
  "encoding": {
    "x": {"field": "channel", "type": "nominal", "title": "渠道"},
    "y": {"field": "customer_region", "type": "nominal", "title": "区域"},
    "color": {"field": "value", "type": "quantitative", "title": "销售额", "scale": {"scheme": "tealblues"}},
    "tooltip": [
      {"field": "customer_region", "type": "nominal", "title": "区域"},
      {"field": "channel", "type": "nominal", "title": "渠道"},
      {"field": "value", "type": "quantitative", "title": "销售额", "format": ",.2f"}
    ]
  }
}
```

### 模板 5：分面对比图（按区域拆分各物料表现）
```json
{
  "mark": {"type": "bar", "cornerRadiusEnd": 3},
  "encoding": {
    "y": {"field": "material", "type": "nominal", "sort": "-x", "title": null},
    "x": {"field": "value", "type": "quantitative", "title": "销售额"},
    "tooltip": [
      {"field": "customer_region", "type": "nominal"},
      {"field": "material", "type": "nominal"},
      {"field": "value", "type": "quantitative", "format": ",.2f"}
    ]
  },
  "facet": {"field": "customer_region", "type": "nominal", "columns": 2, "title": "分区域对比"}
}
```


### 模板 6：双指标相关性散点图（适合看销量与销售额、订单数与客单价相关性）
```json
{
  "mark": {"type": "point", "filled": true, "size": 90, "opacity": 0.8},
  "encoding": {
    "x": {"field": "sales_orders", "type": "quantitative", "title": "订单数"},
    "y": {"field": "sales_amount", "type": "quantitative", "title": "销售额"},
    "color": {"field": "customer_region", "type": "nominal"},
    "tooltip": [
      {"field": "customer_region", "type": "nominal"},
      {"field": "sales_orders", "type": "quantitative"},
      {"field": "sales_amount", "type": "quantitative"}
    ]
  }
}
```

### 模板 7：带均值参考线的达标对比图（柱状 + 平均线叠加）
```json
{
  "layer": [
    {
      "mark": {"type": "bar", "cornerRadiusTopLeft": 4, "cornerRadiusTopRight": 4, "color": "#4a6cf7"},
      "encoding": {
        "x": {"field": "customer_region", "type": "nominal", "sort": "-y"},
        "y": {"field": "value", "type": "quantitative"}
      }
    },
    {
      "mark": {"type": "rule", "color": "#ef4444", "strokeDash": [4, 4], "strokeWidth": 2},
      "encoding": {
        "y": {"aggregate": "mean", "field": "value", "type": "quantitative"}
      }
    }
  ]
}
```

## 常见报错自纠
- `field 不存在于结果列 [...]` → 直接对照返回里的 `columns` 字段替换（单指标查数时数值列名为 `value`，多指标时为指标英文名如 `sales_amount`）；
- `spec 不得包含 data 字段` → 删除整个 `"data"` 键后重试。
