# BesaMasterV6 — 5G NR SRS 基带智能诊断 Agent (v7.1 Causal + L1/L2 Joint CodeAgent · V-73)

面向 5G NR L1 SRS 宽表（~4,186 列 TLV）与 L2 537 调度跟踪双源跨层分析的智能诊断工作台，采用 **多物理粒度 Parquet + DuckDB `:memory:` 确定性底座 × 分段因果探针与双模边界门控 × `FocusState 2.5` 多轮记忆 × `Verifier 3.0` 无感双账本核验 × 共享 `echarts_shared.js` / FastAPI 实时 SSE 工作台** 架构（同步向后兼容 v6.2 离线 / `--playbook-only` 确定性轨迹）。

## 核心能力

- **Layer 0/1 确定性多物理粒度数据与卫生底座 (`src/srs_agent/data/`)**：
  - **L1 SRS 宽表无损 ETL 与标准时间四元组**：`quote=''` 零行号偏移 + 保守流控截断、GBK/UTF-8 自动探测、入库物化 `sounding_round_id`、全域整秒边界精确标定与 `ueSymPos` 亚时隙精度，统一暴露标准时间四元组（`ts_epoch_ms` / `ts_rel_sec` / `wall_time_hms` / `radio_time_label`）；
  - **多物理粒度防稀释视图家族**（每次查询按需构建 `:memory:` `TEMP VIEW`，Windows 零文件锁）：
    - `v_l1_ue_sounding_round`（UE 轮发周期严格 1 行，消除 `1T4R` vs `2T4R` 行膨胀，内置 `usrRsrp_res_spread_db` 极差告警列）；
    - `v_l1_srs_resource` / `v_l1_srs_valid`（动态全空间流 `[0..K-1]` 感知、内置 `bfgain_stream_spread_db`，按 `l1_srs/v1.yaml` 自动先掩码 `HUMAN`/`CODE_AGENT` 哨兵再做 Q 格式定点换算，如 `cheReliaRho ∈ [0, 1]` 无需手工 `/32767`）；
    - `v_l1_timefreq_ni`、`v_l1_srs_arrays`（折叠长数组同步应用 `list_transform` 哨兵/缩放）、`v_l1_srs_raw`、`v_audit_rows`；
    - `v_l2_537_tti` / `v_l2_537_valid`（跨 SFN-1024 连续解绕 `radio_slot`，Decision 1A 有效 DRB + 全量 DRB 双口径）与 `v_segment_window`（基于 `ts_epoch_ms` 的跨层 `ASOF LEFT JOIN`）；
  - **全链路 `15 / 30 / 60 / 120 kHz` SCS 参数化**、射频只读 `TEMP MACRO`（`rf_dbm_mean` / `rf_p50` / `rf_p95` / `rf_iqr`）、`CancellationToken` + `con.interrupt()` 强中断，以及业务库 `srs_agent.sqlite` 与检查点库 `langgraph_checkpoints.sqlite` 物理隔离。

- **Layer 2 `v7.1` 6 大在线原语 + `propose_conclusion`、因果探针与领域套图 (`src/srs_agent/tools/`, `knowledge_assets/`)**：
  - **CodeAgent 6 大在线原语（`V70_TOOL_SCHEMAS`）+ 结论提案**：
    1. `discover_workspace`（4,186 列混合语义检索、字段元信息、活跃向量维数与覆盖率/小区/AMBR 盘点）；
    2. `load_skill`（基于 `knowledge/skills.py` `SkillRegistry` 按需渐进披露领域 SOP）；
    3. `run_sql`（`drilldown_and_sql.py` + `safe_sql.py` C++ AST 按需列裁剪、`dBm` 裸 `AVG()` 拦截、`uwTime` 解析引导、`SET enable_external_access = false;` 纵深只读沙箱与小分组同列自动差值预注册）；
    4. `run_stat_tool`（纯 Python stdlib 零 `scipy`/`numpy` 依赖，涵盖 6 项统计原语 `compare_groups` / `audit_confounders` / `decision_stump_scan` / `co_moving_causal_scan` / `array_channel_stats` / `domain_workflow`［支持 `spf_audit` / `tdd_cli` / `joint_l1_l2` / `ta_causal` / `changepoint` / `waveform_suite`］及 3 项百毫秒级因果深挖探针 `causal_probes.py`：`anchor_anomaly_window` 三模变点/周期性/平稳检测、`decompose_window_contrast` 同锚点跨层与子实体拆解、`scan_t0_switches_and_comutations` $t_0$ 开关剥离与 Parquet 元数据预裁剪 4,186 列伴随跳变提取）；
    5. `emit_chart`（`render_chart.py` + `chart_spec.py` + `chart_custom.py` 直连 DuckDB 每序列独立配额 `(first, min, max, last)` 四元组保极值降采样，支持多流同图、`dual_panel_metrics`、`>=20x` 跨量纲柱图自动防压扁 Decision 4A）；
    6. `request_clarification`（HITL 澄清原语，接入 LangGraph 原生 `interrupt()` / `Command(resume=...)` 与离线 `WAITING_HITL` 结构化回退）；
    - 外加 `propose_conclusion`（提交 `ConclusionKind`、`PremiseVerdict`［含 `BOTH_REFUTED` 双证伪］与 `next_mining_leads`）。
  - **知识资产与物理信号链本体**：`knowledge_assets/field_catalog/{l1_srs,l2_537}/v1.yaml` + `signal_chain_ontology.yaml`（6 类因果角色、5 条跨维物理一致性不变量 `INV-PHY-1 ~ INV-PHY-5`、4 类指标极性与双场景工程死区）+ `playbooks/`，全部纳入 `srs-agent validate` 静态契约门禁。

- **Layer 3 `FocusState 2.5`、双模边界门控、科学门禁与 `Verifier 3.0` 双账本核验 (`src/srs_agent/agent/`, `verifier.py`)**：
  - **四层持久化工作记忆 + `FocusState 2.5` (`memory.py`)**：在 `M1 BackgroundMemory` / `M2 ActiveInvestigationPlan` / `M3 ArchivedPlans` / `M4 LongTermKnowledge` 基础上扩展 `locked_arms`（A/B 双臂常驻锁）、`active_contrast_anchor`（正交话题自动归档与显式回切无损重激活）、`active_sub_entities` 与 `verified_stage_ledger`；
  - **统一单环编排与模块化布局 (`graph.py`, `harness_nodes.py`, `v62_legacy_nodes.py`, `investigator.py`, `critic_gate.py`)**：
    - 扁平 8 步标准预算（`STANDARD`: 8 步 / 12 次 LLM，`DEEP_DIVE`: 12 步 / 16 次 LLM）叠加门禁有效回环补偿 `loopback_bonus = +2`；字节锁定 KV Cache 系统前缀 + `native_tools` → `json_codeact` 自动降级；
    - 语义感知双模边界门控 `classify_boundary_mode`（默认 `STRICT_OBSERVABLE_ONLY` 严守表内实证边界；仅用户显式提出表外归因假设时激活 `USER_TRIGGERED_HYPOTHESIS_AUDIT` 并支持 `BOTH_REFUTED` 双证伪）；
    - Critic Gate `<5ms` Layer A 科学不变量门禁（`INV-1 ~ INV-7`，含混合 `1T4R`/`2T4R` 轮发去重门禁 `INV-3_SOUNDING_ROUND_DEDUP` 与 Plan B 显式未清洗对照豁免）+ `DEEP_DIVE` Layer B Skeptic Critic（含 `remaining_time > 25s` 保护）；
  - **`Verifier 3.0` 无感双账本零幻觉核验与模块化合成 (`synthesizer.py`, `synthesizer_post.py`, `verifier.py`)**：
    - 彻底废除生成期手写 `{{claim:id}}` 占位符，自然中文直写 `chat_summary` 与 `rendered_markdown`，后台 `<5ms` 四道确定性核验：`ForbiddenTaintedValues`（拦截 `SUPERSEDED_TAINTED` 污染旧均值）、词法语境绑定 `QueriedEntityWhitelist`（封堵空桶绕过，真实查出 `crnti`/时间戳零误删、计数词幻觉 100% 拦截）、`ActiveStatLedger`（含小分组自动派生差值、真值核验 `p < alpha` 与极性反转校验）及 `InBoundaryGuard`；支持局部微修与零英文 SQL `purpose` 的确定性 5 列保底表。

- **Layer 4 共享 `echarts_shared.js`、实时 SSE 与 ECharts 5 智能工作台 (`src/srs_agent/app/`, `src/srs_agent/reporting/`)**：
  - 规范共享渲染器 [`src/srs_agent/app/static/echarts_shared.js`](src/srs_agent/app/static/echarts_shared.js) 同时服务 Web 工作台与离线单文件 `export-html`（`chart_html.py` 内联），保证 Decision 4A 归一化柱图 Tooltip、`15/30/60/120 kHz` `FREQ_RB` 热力图时间轴与模 1024 `SFN / Subframe / Slot` 悬停 100% 一致；
  - 16MB 分片/文件夹递归导入、`#chartSourceSwitcher` `[联合图 (AMBR) | 自定义分析图 (N)]` 双源切换器（Decision 3A）、`#contextPlanStrip` 焦点记忆条、`STANDARD`/`DEEP_DIVE` 档位切换、折叠式工具执行卡片、Provenance 2.0 悬停溯源气泡与可点击 `next_mining_leads` 追问芯片。

## 快速开始

```bash
# 1. 安装核心与开发依赖（Python >= 3.11，含 langgraph 与 langgraph-checkpoint-sqlite）
pip install -e ".[dev]"

# 2. 运行知识资产/信号链本体静态契约门禁与全量离线自动化测试（458 项）
srs-agent validate
pytest -q -m "not live_deepseek"

# 3. 运行全套离线评测门禁（单轮 30 例 + 多轮 7 轨迹 + v7.0 Holdout 30 题 + v7.1 Gate 7 32 单元因果盲测）
PYTHONPATH=src python3 evals/run_eval.py
LANGGRAPH_STRICT_MSGPACK=true srs-agent eval-multiturn
srs-agent eval-holdout --mode mock          # 支持 --mode mock|offline|live --max-cost-rmb 5.0
srs-agent eval-v71 --mode mock              # Gate 7: CE-01~CE-08 × V1~V4 = 32 单元；支持 --mode mock|live --output-json --output-md

# 4. 极速入库、挂载 L2 537、联合分析、CLI 诊断与一键启动 Web 工作台
srs-agent ingest tests/fixtures/NR_SRS_05-26_17-22-05.csv --name "实测标准集"
srs-agent attach-l2 --dataset <DATASET_ID> /path/to/Dest_T537.csv
srs-agent joint-analyze --dataset <DS_A> <DS_B> --feature-flag codeUsrSpfFlag
srs-agent diagnose --dataset-id <DATASET_ID> "分析 101 小区 preSinr<6 的样本分布" --effort STANDARD
srs-agent diagnose --dataset-id <DATASET_ID> "执行 5 步联合对照分析" --effort DEEP_DIVE --shortcut joint_5step
srs-agent serve --port 8080
```

## 文档导航

- 架构与模块设计：`docs/00_ARCHITECTURE_OVERVIEW.md` ～ `docs/05_DEVELOPMENT_PLAN.md`
- v6.2 四层记忆、持久化工作计划与 LangGraph Harness 详设：`docs/08_V62_AGENT_HARNESS_MEMORY_AND_LANGGRAPH_DESIGN.md`
- v7.0-Lean 统一单环 CodeAgent 架构详设与测试/盲测设计定稿：`docs/09_V70_CODEAGENT_ARCHITECTURE_AND_DETAILED_DESIGN.md`、`docs/10_V70_CODEAGENT_TEST_AND_EVAL_DESIGN.md`
- **v7.1 分段因果深挖 × 多粒度确定性底座 × 双模边界门控 × Verifier 3.0 架构详设（含 V-63~V-73 对齐记录）与测试评审定稿**：[`docs/11_V71_CAUSAL_ARCHITECTURE_AND_DETAILED_DESIGN.md`](docs/11_V71_CAUSAL_ARCHITECTURE_AND_DETAILED_DESIGN.md)、[`docs/12_V71_CAUSAL_TEST_AND_EVAL_DESIGN.md`](docs/12_V71_CAUSAL_TEST_AND_EVAL_DESIGN.md)
- L2 537 + L1 SRS 基于 AMBR 拉齐 5 步联合分析手册（已同步 V-72/V-73 双口径与交集裁剪）：[`docs/07_JOINT_L2_537_L1_SRS_WORKFLOW.md`](docs/07_JOINT_L2_537_L1_SRS_WORKFLOW.md)
- 实测问题与迭代变更归档（**V-01 ～ V-73**）：[`docs/06_VERIFICATION_ISSUES_AND_CHANGELOG.md`](docs/06_VERIFICATION_ISSUES_AND_CHANGELOG.md)

