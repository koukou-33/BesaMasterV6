# BesaMasterV6 — 5G NR SRS 基带智能诊断 Agent (v6.2)

面向 5G NR L1 SRS 宽表（~4,000 列 TLV）与 L2 537 调度跟踪多源跨层分析的智能诊断工作台，采用 **Parquet + DuckDB `:memory:` 安全视图 + 双 SQLite 隔离持久化 + 四层工作记忆与调查计划 + LangGraph 五节点有状态环图（Code-Agent Harness） + ECharts 5 / FastAPI 实时 SSE 工作台** 架构。

## 核心能力

- **Layer 1 极速无损数据与存储底座 (`src/srs_agent/data/`)**：
  - L1 SRS 宽表无损 ETL：`quote=''` 零行号偏移 + 原位损坏断块 + 保守 `first_bad_idx - 1` 流控截断、首行与正文高字节联合 GBK/UTF-8 编码探测、Pass 2A CSV 向量化导表与 6 窄列流控窗口加速；
  - 分小区实例 `(logicCellId, l2PhyCellInst)` 半周期迟滞 `radio_slot` 展开、带护栏 `BRACKET_EQUAL` 预补齐、最大规格稀疏长数组裁剪（如 64T64R `isRsrp[0..63]`）与 `rxAntNum` 安全清洗；
  - L2 537 零窗口单趟流式入库与目录级文件名前缀确定性分流（`NR_SRS*` → L1 SRS、`Dest_T537*` → L2 537）；
  - 每次查询按需构建 `:memory:` DuckDB `TEMP VIEW`（`v_l1_srs_valid` / `v_l1_srs_raw` / `v_audit_rows` / `v_l2_537_valid` / `v_segment_window` `ASOF JOIN`），Windows 零文件锁；全链路 `CancellationToken` + DuckDB 原生 `con.interrupt()` 强中断；
  - 业务真值库 `srs_agent.sqlite`（数据集、会话、`session_facts`、`investigation_plans`、`turn_metrics`）与 LangGraph 检查点库 `langgraph_checkpoints.sqlite` 物理隔离。

- **Layer 2 `6+1` 正交确定性原子工具与领域知识资产 (`src/srs_agent/tools/`, `knowledge_assets/`)**：
  - `inspect_schema` / `compute_stats`（7 显式 `op`，含分小区统计与 SPF 5 条件未生效多因漏斗）/ `analyze_series`（3 显式 `op`，含 160ms 物理冷却窗双口径变点聚类、1-to-N 因果深挖 DiD/Lead-Lag/阈值树桩与双指标分小区联动）/ `render_chart`（ECharts 5 `ChartSpec` + 离线 HTML + 同步多面板因果图）/ `drilldown_and_sql`（`SET enable_external_access = false;` 纵深只读沙箱）/ `search_knowledge`（`VERIFIED`/`CODE_VERIFIED` 提权 Hybrid RAG）；
  - `joint_analysis`：固化的 L2 537 + L1 SRS 基于 AMBR 拉齐 5 步联合对照分析（含 6 组共享 Y 轴散点与跨组对比图、按 AMBR 特性生效审计与无 SRS 匹配显式声明）；
  - 声明式字段字典（`field_catalog/`）、9 份诊断剧本（`playbooks/`）与领域因果图（`playbooks/causal_graphs/ta_anomaly.yaml`），支持与外部 Code Agent 源码协同固化（`crystallizer.py`）。

- **Layer 3 四层工作记忆、LangGraph 五节点环图与零幻觉自修复 (`src/srs_agent/agent/`, `verifier.py`)**：
  - **四层持久化工作记忆与调查计划 (`memory.py`)**：
    - `M1 BackgroundMemory`：会话级背景事实库，按 `{entity_type}:{entity_id}:{attribute}` 键控更新并保留 `superseded_by` 纠错链，跨计划永久共享；
    - `M2 ActiveInvestigationPlan`：持久化工作计划，维护单调不回退 `FocusFrame`（`OBSERVE → LOCALIZE → CAUSAL_DEEP_DIVE → HYPOTHESIS_REFINEMENT`）、步骤账本、`HypothesisLedger` 与 `ArtifactIndex`；
    - `M3 ArchivedPlans`：支持多话题计划无损归档切换、自动重激活及 `CROSS_PLAN_CORRELATE` 跨计划关联分析；
    - `M4 LongTermKnowledge`：按需渐进披露知识资产，写回严格受 `validator.py` 契约门禁保护。
  - **LangGraph 五节点有状态环图 + Code-Agent Harness (`graph.py`, `harness_nodes.py`, `redlines.py`, `offline_planner.py`)**：
    - `interpret_and_update_plan → harness_planner ⇄ execute_tools → closure_gate → synthesize_and_verify`，配套 `SqliteSaver` 检查点与原生 `interrupt()/Command(resume=...)` + `mount_config_hash` HITL 漂移防护；
    - 补充背景事实轮次（`SUPPLEMENT_FACTS`）启用 **Tier-1 (`REUSE_PLUS_DELTA`)** 策略：锁定原焦点复用已核验产物，仅对缺失的物理佐证按需增量补证；
    - 激活前置变焦感知语义判重（`SemanticDedupGuard`）、三态回环 `Closure Gate`（`PASS / LOOPBACK_TO_PLANNER / BUDGET_FREEZE`），并保持无 LLM Key 离线同构规划回退。
  - **神经符号双层合成与核验自修复 (`synthesizer.py`, `verifier.py`)**：
    - 同步产出精简对话结论 `chat_summary` 与右侧详尽报告 `rendered_markdown`，全部数值通过 `claimable_metrics` + `{{claim:id}}` 核验；
    - 支持射频频段（`4.9G/2.6G/GHz/n79/n41`）、前置小区号与上下文绑定背景事实复合豁免（严防统计单位伪造），核验异常时触发 `<= 2` 轮 `Verify-Repair` 自修复环并具备确定性模板安全兜底。

- **Layer 4 双模异步 SSE 与 ECharts 5 智能工作台 (`src/srs_agent/app/`)**：
  - `TurnExecutionHub` 支持向后兼容的 `?mode=sync` 与非阻塞 `?mode=async` + 11 类实时 SSE 事件（256 帧 `Last-Event-ID` 重放），并提供 `/api/sessions/{sid}/memory`、`/memory/facts`、`/plan/reset` 记忆管理接口；
  - 单文件轻量化 SPA 工作台：16MB 幂等分片/文件夹递归导入、通栏发丝线记忆/焦点条（`#contextPlanStrip` 实时编辑背景事实与切换计划）、流式步骤进度轨迹、精简对话流与右侧详尽报告/多 AMBR 联合看板联动、ECharts 原生横向框选深挖与毫秒级点击溯源。

## 快速开始

```bash
# 1. 安装核心与开发依赖（Python >= 3.11，含 langgraph 与 langgraph-checkpoint-sqlite）
pip install -e ".[dev]"

# 2. 运行知识资产静态契约门禁与全量自动化测试（67 项，含真实 NR_SRS CSV 与 v6.2 记忆/环图/SSE 套件）
srs-agent validate
pytest -v

# 3. 运行单轮 30 例 Golden Set 与多轮 7 大轨迹评测（MT01~MT07）
PYTHONPATH=src python3 evals/run_eval.py
srs-agent eval-multiturn

# 4. 极速入库、挂载 L2 537、联合分析与一键启动 Web 工作台
srs-agent ingest tests/fixtures/NR_SRS_05-26_17-22-05.csv --name "实测标准集"
srs-agent serve --port 8080
```

## 文档导航

- 架构与模块设计：`docs/00_ARCHITECTURE_OVERVIEW.md` ～ `docs/05_DEVELOPMENT_PLAN.md`
- v6.2 四层记忆、持久化工作计划与 LangGraph Harness 详设：`docs/08_V62_AGENT_HARNESS_MEMORY_AND_LANGGRAPH_DESIGN.md`
- v7.0-Lean 统一单环 CodeAgent 架构详设与测试/盲测设计定稿：`docs/09_V70_CODEAGENT_ARCHITECTURE_AND_DETAILED_DESIGN.md`、`docs/10_V70_CODEAGENT_TEST_AND_EVAL_DESIGN.md`
- L2 537 + L1 SRS 基于 AMBR 拉齐 5 步联合分析手册：`docs/07_JOINT_L2_537_L1_SRS_WORKFLOW.md`
- 实测问题与迭代变更归档（V-01 ～ V-46）：`docs/06_VERIFICATION_ISSUES_AND_CHANGELOG.md`

