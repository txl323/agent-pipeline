# Agent Pipeline

基于 **FastAPI + LangGraph + DeepSeek/OpenAI + MySQL** 的企业级受控取数、供应链分析与 BI 智能体（针对 **4C4G / ~10 人团队** 生产环境优化）。

## 核心能力

- **受控语义层与安全取数（`nlsql.py` / `datasvc.py` / `semantic/semantic_v1.yaml`）**：Plan JSON 白名单编译、多指标同查、同环比、受控动态公式、EXPLAIN 扫描行数护栏、服务端区域权限下推、敏感列脱敏、MySQL 连接池（`db_pool.py`）与内部服务 `X-Internal-Token` 鉴权。
- **10 大渐进式 Skill 运行时（`skill_runtime.py` + `skills/`）**：
  - `data-query`：语义层查数、受控 SQL、库表探索与结果复用
  - `data-analysis`：分布异常诊断、双期归因、量价拆分、趋势预测、结构占比与跨源目标达成对比（`join_compare`）
  - `supply-chain-bom`：多级含损耗 BOM 展开、物料反查（Where-Used）及实时库存齐套缺料/最大可生产套数测算
  - `data-quality`：空值率、主键/整行重复、负数与 IQR 离群点、日期断层体检及 0–100 评分
  - `chart` / `report-summary`：Vega-Lite 定制图 + 右侧结构化经营分析报告画布
  - `export-csv` / `export-excel`：防公式注入 CSV 与多 Sheet 样式化 Excel（含「概览」页）
  - `file-analysis` / `web-search`：上传 CSV/XLSX/PDF/DOCX 检索分析与防 SSRF 重定向公网检索
  - 支持函数签名自动推导工具 Schema（`infer_tool_schema`）与按需动态工具绑定（`DYNAMIC_SKILL_BINDING=1`）。
- **Agent Harness 护栏与评测框架（`harness.py` / `eval_harness.py`）**：
  - 运行期护栏：重复调用与连续报错熔断（`LoopGuard`）、真实 Token 计量与单轮预算上限（`TokenTracker`）、零 Token 确定性硬校验（`DeterministicVerifier`）。
  - 评测与回放：`eval_harness.py` 支持零 API 费用离线回放（`--offline`）与端到端评分卡（`--live`）。
- **生产运维与多端协同**：
  - 多用户无状态 HMAC-SHA256 登录与会话隔离（`AUTH_USERS_JSON`）、接口限流、日志自动轮转（`logging_setup.py`）、SQLite Checkpointer WAL + 自动清理。
  - Web 工作台（`web/index.html` + `web/app.css`）：零构建内网直出、ECharts 点击下钻、👍/👎 反馈与负反馈一键导出评测集、管理后台 4C4G 实时水位/Token/Skill 统计看板。
  - 飞书长连接机器人（`feishu_ws.py`）：消息幂等去重、图表 PNG 渲染并发限流，以及导出 `.xlsx`/`.csv` 文件直发飞书附件。

## 快速开始

```bash
# 1. 安装依赖
pip install -r requirements.txt

# 2. 复制并填写环境变量
cp .env.example .env

# 3. 部署前一键体检 & 离线回归验证
python3 doctor.py --offline
python3 eval_harness.py --offline
python3 tests/test_unit.py
```

## 4C4G 生产部署（推荐单进程合并模式）

单进程模式将 `datasvc`（`/internal/datasvc`）与 `dbapi`（`/db`）进程内挂载进 `server.py:8006`，相比多进程拆分可节省约 250–400MB 常驻内存：

```bash
# 方式 A：单进程合并模式（4C4G 推荐）
EMBED_SERVICES=1 PORT=8006 python3 server.py

# 方式 B：独立多进程模式（默认兼容）
python3 datasvc.py    # 8005
python3 server.py     # 8006
python3 feishu_ws.py  # 可选：飞书机器人
```

`deploy/` 目录已提供 `nginx.conf.example`、`agent-single.service`（单进程）以及 `agent-server.service` / `agent-datasvc.service` / `agent-feishu.service` 模板。上线后可运行：

```bash
python3 doctor.py                                      # 全量在线体检（含 MySQL）
python3 eval_harness.py --live --output eval_report.json  # 生成在线端到端评测评分卡
```

## 命令行调试（CLI）

```bash
python3 cli.py                                  # 进入多轮 REPL
python3 cli.py "各区域销售额和订单数对比"         # 单轮执行
python3 cli.py --regions 华东 --mode deep        # 模拟区域权限 + 深度思考
python3 cli.py --sid <会话ID> --history          # 回放 LangGraph 检查点
```
