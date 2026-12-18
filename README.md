# BesaMasterV6 — 5G NR SRS 基带智能诊断 Agent (v7.0-Lean)

面向 5G NR L1 SRS 宽表（~4,000 列 TLV）与 L2 537 调度跟踪多源跨层分析的智能诊断工作台，采用 **Parquet + DuckDB `:memory:` 安全视图与射频只读宏 + 双 SQLite 隔离持久化 + 四层工作记忆与调查计划 + SQL-First CodeAgent 统一单环（LangGraph 五节点有状态环图） + ECharts 5 / FastAPI 实时 SSE 工作台** 架构（同时向后兼容 v6.2 离线 / `--playbook-only` 确定性轨迹）。

## 核心能力

- **Layer 1 极速无损数据与存储底座 (`src/srs_agent/data/`)**：
  - L1 SRS 宽表无损 ETL：`quote=''` 零行号偏移 + 原位损坏断块 + 保守 `first_bad_idx - 1` 流控截断、首行与正文高字节联合 GBK/UTF-8 编码探测、Pass 2A CSV 向量化导表与 6 窄列流控窗口加速；
  - 分小区实例 `(logicCellId, l2PhyCellInst)` 半周期迟滞 `radio_slot` 展开、带护栏 `BRACKET_EQUAL` 预补齐、最大规格稀疏长数组裁剪（如 64T64R `isRsrp[0..63]`）与 `rxAntNum` 安全清洗；
  - L2 537 零窗口单趟流式入库与目录级文件名前缀确定性分流（`NR_SRS*` → L1 SRS、`Dest_T537*` → L2 537）；
  - 每次查询按需构建 `:memory:` DuckDB `TEMP VIEW`（`v_l1_srs_valid` / `v_l1_srs_raw` / `v_audit_rows` / `v_l2_537_valid` / `v_segment_window` `ASOF JOIN`），并预注册防 `32767` 溢出的射频 `TEMP MACRO`（`rf_dbm_mean` / `rf_p50` / `rf_p95` / `rf_iqr`），Windows 零文件锁；全链路 `CancellationToken` + DuckDB 原生 `con.interrupt()` 强中断；
  - 业务真值库 `srs_agent.sqlite`（数据集、会话、`session_facts`、`investigation_plans`、`turn_metrics` 含 `prompt_cache_hit_tokens`）与 LangGraph 检查点库 `langgraph_checkpoints.sqlite` 物理隔离。

- **Layer 2 `v7.0-Lean` 6 大正交原语 + `propose_conclusion` 与领域知识资产 (`src/srs_agent/tools/`, `knowledge_assets/`)**：
  - **CodeAgent 6 大在线原语 + 结论提案**：
    - `discover_workspace`（4,000 列语义检索、字段元信息、样例值与覆盖率/小区/AMBR 盘点）；
    - `load_skill`（基于 `knowledge/skills.py` `SkillRegistry` 按需渐进披露 6 类领域 SOP）；
    - `run_sql`（`drilldown_and_sql.py` + `safe_sql.py` C++ AST 按需表/列裁剪极窄物化、`dBm` 裸 `AVG()` 拦截、`SET enable_external_access = false;` 纵深只读沙箱、Top-5 缺列模糊自修与 Top-12 自动 Claim）；
    - `run_stat_tool`（`stat_tools.py` 纯 Python stdlib 零外部科学计算依赖的 6 显式统计原语：`compare_groups` / `audit_confounders` / `decision_stump_scan` / `co_moving_causal_scan` / `array_channel_stats` / `domain_workflow`，全量 `where_sql` 强制过 `safe_sql` AST 校验）；
    - `emit_chart`（`render_chart.py` + `chart_spec.py` 动态支持 `scatter`/`bar`/`cdf`/`heatmap`/`pie` 与 `facet_col` 分面）；
    - `search_knowledge`（`VERIFIED`/`CODE_VERIFIED` 提权 Hybrid RAG）与 `propose_conclusion`（结构化 `ConclusionKind`、`PremiseVerdict` 与 `next_mining_leads` 提交）。
  - 保留全部存量确定性原子工具（`inspect_schema` / `compute_stats` / `analyze_series` / `render_chart` / `drilldown_and_sql` / `joint_analysis` L2 537 + L1 SRS 基于 AMBR 拉齐 5 步联合对照分析）与声明式知识资产（`field_catalog/`、`playbooks/`、`playbooks/causal_graphs/ta_anomaly.yaml`、`crystallizer.py`）。

- **Layer 3 四层工作记忆、SQL-First 单环编排、科学门禁与零幻觉自修复 (`src/srs_agent/agent/`, `verifier.py`)**：
  - **四层持久化工作记忆与调查计划 (`memory.py`)**：
    - `M1 BackgroundMemory`：会话级背景事实库，按 `{entity_type}:{entity_id}:{attribute}` 键控更新并保留 `superseded_by` 纠错链，跨计划永久共享；
    - `M2 ActiveInvestigationPlan`：持久化工作计划，维护单调不回退 `FocusFrame`（`OBSERVE → LOCALIZE → CAUSAL_DEEP_DIVE → HYPOTHESIS_REFINEMENT`）、步骤账本、`HypothesisLedger` 与 `ArtifactIndex`；
    - `M3 ArchivedPlans`：支持多话题计划无损归档切换、自动重激活及 `CROSS_PLAN_CORRELATE` 跨计划关联分析；
    - `M4 LongTermKnowledge`：按需渐进披露知识资产，写回严格受 `validator.py`（含 `SkillRegistry`）契约门禁保护。
  - **SQL-First CodeAgent 统一单环 (`graph.py`, `harness_nodes.py`, `investigator.py`, `critic_gate.py`, `redlines.py`, `llm/client.py`)**：
    - 在线单环：`intake_guard`（0-LLM 红线/`Tier-0`/`SOL-01` 双臂常驻锁定/显式 `explicit_shortcut="joint_5step"`）→ `investigator_agent`（字节锁定 KV Cache 系统前缀 + `native_tools` → `json_codeact` 双协议自动降级 + `deepseek-reasoner` `reasoning_content` 隔离）⇄ `execute_tools` → `critic_gate`（`<5ms` 0-LLM Layer A `INV-1~INV-6` 科学不变量门禁 + `DEEP_DIVE` 专属锚点隔离 Layer B Skeptic Critic）→ `synthesize_and_verify`；
    - 配套 `SqliteSaver` 检查点与原生 `interrupt()/Command(resume=...)` + `mount_config_hash` HITL 漂移防护，完整保留离线 (`is_live=False`) 与 `--playbook-only` 同构回退。
  - **Provenance 2.0 神经符号双层合成与核验自修复 (`synthesizer.py`, `verifier.py`)**：
    - 100% 引擎单向生成 `ClaimableMetric`（严禁 LLM 手填数值），将 `provenance_kind` / `sql_or_op_digest` / `sample_size` 透传至 `VerifiedClaim`，流控异常库比率自动打标 `partial`；
    - 同步产出精简对话结论 `chat_summary` 与右侧详尽报告 `rendered_markdown`，全部数值通过 `{{claim:id}}` 核验；支持 `PremiseVerdict` 反迎合首句纠偏、`next_mining_leads` 衍生建议、`<= 2` 轮 `Verify-Repair` 自修复环及通用确定性表格安全兜底。

- **Layer 4 双模异步 SSE 与 ECharts 5 智能工作台 (`src/srs_agent/app/`)**：
  - `TurnExecutionHub` 支持向后兼容的 `?mode=sync` 与非阻塞 `?mode=async`，在既有 11 类 SSE 事件基础上扩展 `sql_or_tool_step`、`gate_evaluated`、`mining_leads_ready`（256 帧 `Last-Event-ID` 重放），并提供 `/api/sessions/{sid}/memory`、`/memory/facts`、`/plan/reset` 记忆管理接口；
  - 单文件轻量化 SPA 工作台：16MB 幂等分片/文件夹递归导入、通栏发丝线记忆/焦点条（`#contextPlanStrip`）、`STANDARD` / `DEEP_DIVE` 推理与审计档位切换、折叠式 SQL/工具执行步骤卡片、报告核验数值 **Provenance 2.0** 悬停溯源气泡、可点击 `next_mining_leads` 追问芯片、`#jointQuickBar` 显式快捷入口、ECharts 原生横向框选深挖与毫秒级点击溯源。

## 快速开始

```bash
# 1. 安装核心与开发依赖（Python >= 3.11，含 langgraph 与 langgraph-checkpoint-sqlite）
pip install -e ".[dev]"

# 2. 运行知识资产/技能静态契约门禁与全量自动化测试（235 项：121 存量 + 114 v7.0 专项/SQL 红队）
srs-agent validate
pytest -q -m "not live_deepseek"

# 3. 运行单轮 30 例 Golden Set、多轮 7 大轨迹评测（MT01~MT07）与 v7.0 30 题 Holdout 盲测
PYTHONPATH=src python3 evals/run_eval.py
LANGGRAPH_STRICT_MSGPACK=true srs-agent eval-multiturn
srs-agent eval-holdout --mode mock          # 支持 --mode mock|offline|live --max-cost-rmb 5.0

# 4. 极速入库、CLI 诊断（支持档位/显式快捷工作流）与一键启动 Web 工作台
srs-agent ingest tests/fixtures/NR_SRS_05-26_17-22-05.csv --name "实测标准集"
srs-agent diagnose --dataset-id <DATASET_ID> "分析 101 小区 preSinr<6 的样本分布" --effort STANDARD
srs-agent diagnose --dataset-id <DATASET_ID> "执行 5 步联合对照分析" --effort DEEP_DIVE --shortcut joint_5step
srs-agent serve --port 8080
```

## 文档导航

- 架构与模块设计：`docs/00_ARCHITECTURE_OVERVIEW.md` ～ `docs/05_DEVELOPMENT_PLAN.md`
- v6.2 四层记忆、持久化工作计划与 LangGraph Harness 详设：`docs/08_V62_AGENT_HARNESS_MEMORY_AND_LANGGRAPH_DESIGN.md`
- v7.0-Lean 统一单环 CodeAgent 架构详设与测试/盲测设计定稿：`docs/09_V70_CODEAGENT_ARCHITECTURE_AND_DETAILED_DESIGN.md`、`docs/10_V70_CODEAGENT_TEST_AND_EVAL_DESIGN.md`
- **v7.1 分段因果深挖 × 多粒度确定性底座 × 双模边界门控 × Verifier 3.0 架构详设与测试评审定稿**：`docs/11_V71_CAUSAL_ARCHITECTURE_AND_DETAILED_DESIGN.md`、`docs/12_V71_CAUSAL_TEST_AND_EVAL_DESIGN.md`
- L2 537 + L1 SRS 基于 AMBR 拉齐 5 步联合分析手册：`docs/07_JOINT_L2_537_L1_SRS_WORKFLOW.md`
- 实测问题与迭代变更归档（V-01 ～ V-58）：`docs/06_VERIFICATION_ISSUES_AND_CHANGELOG.md`
