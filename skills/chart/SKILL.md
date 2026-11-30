---
name: chart
description: 高级定制图表技能（Vega-Lite）。仅在需要双轴图、热力图、箱线图、分面多图或用户明确要求定制图型/换图时加载；常规单指标柱/折/饼图由 query_data(draw=true) 自动渲染，无需加载本技能。
---
# 图表生成技能（Vega-Lite）

输入：`artifact_ref`（查询结果引用）+ 自然语言图表诉求。
输出：Vega-Lite spec（JSON），**不含 data 字段、不含任何业务数据值**，由代码校验并注入数据后渲染。

## 核心原则
- **模型只出 Vega-Lite spec，绝不出 data 字段、绝不出业务数字**
- spec 的 encoding.field **必须是结果集里真实存在的列名**（由校验环节比对 result.columns，不存在则拒绝）
- 数据全部来自 result.rows，代码自动完成行转对象并注入 spec.data.values
- 新图型**直接按 Vega-Lite 语法写**，无需等待代码支持

## spec 结构要求
必须包含以下之一：
- `mark`：单图（如 bar/line/point/rect 等）
- `layer`：多图层叠加（如双轴图）
- `facet` / `concat`：分面/多图组合

**禁止包含 `data` 字段**——数据由代码注入。

## mark 常用值
| mark | 适用场景 |
|------|----------|
| `bar` | 分类对比 |
| `line` | 趋势/时序 |
| `point` | 散点/相关性 |
| `rect` | 热力图（配合 color encoding） |
| `boxplot` | 箱线图 |
| `area` | 面积图 |
| `arc` | 饼图/环图（配合 theta） |

## encoding 常用通道
- `x` / `y`：坐标轴，指定 field 和 type（quantitative/temporal/ordinal/nominal）
- `color`：颜色映射（分面/热力/分组）
- `size`：大小编码
- `theta`：饼图角度
- `tooltip`：悬停提示

## 双轴图（layer + resolve）
量纲不同的双指标（如销售额+数量）：
```json
{
  "layer": [
    {"mark": "bar", "encoding": {"x": {"field": "date", "type": "temporal"}, "y": {"field": "sales", "type": "quantitative"}}},
    {"mark": "line", "encoding": {"x": {"field": "date", "type": "temporal"}, "y": {"field": "qty", "type": "quantitative"}}}
  ],
  "resolve": {"scale": {"y": "independent"}}
}
```

## 分面图（facet）
按维度拆分成多个小图：
```json
{
  "mark": "bar",
  "encoding": {
    "x": {"field": "product", "type": "nominal"},
    "y": {"field": "sales", "type": "quantitative"}
  },
  "facet": {"field": "region", "type": "nominal", "columns": 2}
}
```

## 热力图（rect + color）
```json
{
  "mark": "rect",
  "encoding": {
    "x": {"field": "weekday", "type": "ordinal"},
    "y": {"field": "hour", "type": "ordinal"},
    "color": {"field": "value", "type": "quantitative"}
  }
}
```

## 约束
- field 必须来自结果集真实列名，不可编造
- 不写 data、不写业务数字（如具体的销售额值）
- 布局数字合法（如 width、height、maxbins）
- 非法 spec 会被校验拒绝，走兜底（原 renderChart 用 query_data 返回的 chart_type）
- 嵌套结构（layer/facet/concat）中的 encoding.field 会被递归收集校验
