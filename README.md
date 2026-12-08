# BesaMasterV6 — 5G NR SRS 基带智能诊断 Agent (v6.1)

面向 5G NR L1 SRS 宽表（~4,000 列 TLV）与 L2 537 多源跨层分析的轻量化智能诊断工作台，采用 **DuckDB `:memory:` 临时安全视图 + Parquet + SQLite M:N 元数据 + LangGraph 三节点闭环 + ECharts 5 + FastAPI SPA** 架构。

## 核心能力

- **Layer 1 极速无损数据底座 (`src/srs_agent/data/`)**：
  - `quote=''` 零行号偏移 + 原位损坏断块 + 保守 `first_bad_idx - 1` 流控截断；
  - 首行 + 正文高字节联合 GBK/UTF-8 编码探测，单趟 Pass 1 扫空与数值类型推断；
  - 分小区实例 `(logicCellId, l2PhyCellInst)` 半周期迟滞 `radio_slot` 展开与 ETL 带护栏 `BRACKET_EQUAL` 预补齐；
  - 最大规格表头稀疏长数组裁剪（如 64T64R `isRsrp[0..63]`）与 `rxAntNum` 安全清洗；
  - 每次查询按需构建 `:memory:` DuckDB `TEMP VIEW`（`v_l1_srs_valid` / `v_l1_srs_raw` / `v_audit_rows` / `v_l2_537_valid` / `v_segment_window` `ASOF JOIN`），Windows 零文件锁。
- **Layer 2 六个最小正交原子工具 (`src/srs_agent/tools/`)**：
  - `inspect_schema` / `compute_stats`（7 显式 `op`）/ `analyze_series`（3 显式 `op`）/ `render_chart`（5 类 ECharts 5 `ChartSpec` + 离线 HTML）/ `drilldown_and_sql`（`SET enable_external_access = false;` 纵深只读沙箱）/ `search_knowledge`（`VERIFIED` 8× 提权 Hybrid RAG）。
- **Layer 3 & 4 编排闭环与工作台 (`src/srs_agent/agent/`, `src/srs_agent/app/`)**：
  - 正交四维十类意图矩阵与全套 8+1 声明式 Playbook；
  - 纯 Python 5 项 `Closure Gate`、`claimable_metrics` + `{{claim:id}}` 零误杀防幻觉核验、`mount_config_hash` HITL 漂移防护与序列化前结构化脱敏日志；
  - 配套 30 条 Golden Set 自动化评测套件（`evals/`）与 Code Agent 基带源码协同指南（`docs/04_CODE_AGENT_COLLAB_AND_CASE.md`）。

## 快速开始

```bash
# 1. 安装依赖（Python >= 3.11）
pip install -e ".[dev]"

# 2. 运行知识资产静态契约门禁与全量自动化测试（含两份真实 NR_SRS CSV 测试集）
srs-agent validate
pytest -v

# 3. 运行 30 条 Golden Set 自动化评测
PYTHONPATH=src python evals/run_eval.py

# 4. 极速入库与一键启动 Web 工作台
srs-agent ingest tests/fixtures/NR_SRS_05-26_17-22-05.csv --name "实测标准集"
srs-agent serve --port 8080
```
