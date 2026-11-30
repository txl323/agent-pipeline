# Agent Pipeline

基于 **FastAPI + LangGraph + DeepSeek + MySQL** 的企业级受控取数与数据分析智能体。

## 核心特性
- **受控取数与语义层（`nlsql.py` / `datasvc.py` / `semantic/semantic_v1.yaml`）**：Plan JSON 白名单编译、同数据源多指标同查、Top N 排序、任意日期区间与同环比、用户确认后的受控动态公式（`custom_metrics`）、`EXPLAIN` 扫描行数护栏、服务端区域权限下推、敏感列自动脱敏。
- **LangGraph 编排与并行技能运行时（`agent_lg.py` / `skill_runtime.py`）**：三层渐进式技能披露（6 大技能：`data-query` / `chart` / `data-analysis` / `report-summary` / `export-csv` / `web-search`）、全状态纳入 `AgentState`、`asyncio.gather` 并行工具执行、原生 LangSmith 追踪就绪。
- **左对话 + 右画布工作台（`web/index.html`）**：完全离线内网可用（零外网 CDN 依赖）、交错式思考与执行时间线（持久化不丢失）、实时右侧分栏画布（Vega-Lite 优先 + 自动降级 ECharts 双 Y 轴、可搜排序数据表、PNG/CSV 导出）、内嵌 KPI 卡片与可点击推荐追问。
- **交互式 CLI（`cli.py`）**：多轮 REPL、终端表格/KPI 美化、区域权限模拟、交互式 `[y/N]` 确认门与 LangGraph 检查点回放。

## 快速开始

```bash
# 1. 安装依赖
pip install -r requirements.txt

# 2. 复制并填写环境变量
cp .env.example .env

# 3. 运行零外部依赖离线单元测试
python3 tests/test_unit.py

# 4. 启动数据服务（8005）与 Web 服务（8006）
python3 datasvc.py
python3 server.py
```

浏览器访问 `http://127.0.0.1:8006`，健康检查接口为 `GET /healthz`。

## 命令行调试（CLI）

```bash
python3 cli.py                                  # 进入多轮 REPL
python3 cli.py "各区域销售额和订单数对比"         # 单轮执行
python3 cli.py --regions 华东 --mode deep        # 模拟区域权限 + 深度思考
python3 cli.py --sid <会话ID> --history          # 回放 LangGraph 检查点
```
