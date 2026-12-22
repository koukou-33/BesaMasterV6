# BesaMasterV6 — 5G NR SRS 基带智能诊断 Agent (v7.2 架构松绑与专家级深挖 · V-74/V-75)

面向 5G NR L1 SRS 宽表（~4,186 列 TLV）与 L2 537 调度跟踪双源跨层分析的智能诊断工作台。基于 [`docs/13` 演进规格](docs/13_V72_HARNESS_UNBINDING_AND_DEEP_MINING_SPEC.md) **Phase 1 & Phase 2（`OPT-01 ~ OPT-14`）全量落地**，采用 **多物理粒度 Parquet + DuckDB `:memory:` 零拷贝底座（含会话动态视图 `v_focus_cohort`）× 5 节点查思写单脑直出 × `DEEP_DIVE` `deepseek-reasoner` 双档路由 × `HypothesisLedger` 跨轮接力 × 靶向四红线 Verifier 与单句手术刀降级 × 共享 `echarts_shared.js` / FastAPI 实时 SSE 工作台** 架构（全仓模块 `<= 2,500L`，同步向后兼容 v6.2 离线 / `--playbook-only` 确定性轨迹）。

## 核心能力

- **Layer 0/1 确定性多物理粒度数据底座与会话零拷贝动态视图 (`src/srs_agent/data/`)**：
  - **L1 SRS 宽表无损 ETL 与标准时间四元组**：`quote=''` 零行号偏移 + 保守流控截断、GBK/UTF-8 自动探测、入库物化 `sounding_round_id`、全域整秒边界精确标定与 `ueSymPos` 亚时隙精度，统一暴露标准时间四元组（`ts_epoch_ms` / `ts_rel_sec` / `wall_time_hms` / `radio_time_label`）；
  - **多物理粒度防稀释视图家族**（每次查询按需构建 `:memory:` `TEMP VIEW`，Windows 零文件锁）：
    - `v_l1_ue_sounding_round`（UE 轮发周期严格 1 行，消除 `1T4R` vs `2T4R` 行膨胀，内置 `usrRsrp_res_spread_db` 极差告警列）；
    - `v_l1_srs_resource` / `v_l1_srs_valid`（动态全空间流 `[0..K-1]` 感知、内置 `bfgain_stream_spread_db`，按 `l1_srs/v1.yaml` 自动先掩码 `HUMAN`/`CODE_AGENT` 哨兵再做 Q 格式定点换算，如 `cheReliaRho ∈ [0, 1]` 无需手工 `/32767`）；
    - `v_l1_timefreq_ni`、`v_l1_srs_arrays`（折叠长数组同步应用 `list_transform` 哨兵/缩放）、`v_l1_srs_raw`、`v_audit_rows`；
    - `v_l2_537_tti` / `v_l2_537_valid`（跨 SFN-1024 连续解绕 `radio_slot`，Decision 1A 有效 DRB + 全量 DRB 双口径）与 `v_segment_window`（基于 `ts_epoch_ms` 的跨层 `ASOF LEFT JOIN`）；
    - **`v_focus_cohort` & `v_focus_segment_window`（`OPT-09`）**：基于 `CohortRecipe`（`validate_cohort_where_sql` 只读 AST 防注入校验）零拷贝挂载会话级动态焦点子集与跨层对齐子集视图，支持跨步/跨轮渐进收窄及正交话题归档与无损回切重激活；
  - **全链路 `15 / 30 / 60 / 120 kHz` SCS 参数化**、射频只读 `TEMP MACRO`（`rf_dbm_mean` / `rf_p50` / `rf_p95` / `rf_iqr`）、`CancellationToken` + `con.interrupt()` 强中断，以及业务库 `srs_agent.sqlite` 与检查点库 `langgraph_checkpoints.sqlite`（启用 `PRAGMA secure_delete=ON`）物理隔离。

- **Layer 2 `v7.2` 6 大在线原语 + 因果直出 `propose_conclusion`、初筛雷达与双阶段字典保护 (`src/srs_agent/tools/`, `knowledge_assets/`)**：
  - **CodeAgent 6 大在线原语（`V70_TOOL_SCHEMAS`）+ 结构化因果直出**：
    1. `discover_workspace`（4,186 列混合语义检索、字段元信息、活跃向量维数与覆盖率/小区/AMBR 盘点）；
    2. `load_skill`（基于 `knowledge/skills.py` `SkillRegistry` 按需渐进披露领域 SOP）；
    3. `run_sql`（`drilldown_and_sql.py` + `safe_sql.py` C++ AST 按需列裁剪、`dBm` 裸 `AVG()` 拦截、`uwTime` 解析引导、`extract_sql_scope_from_ast` 与 `classify_sql_population_scope` 通用跨层作用域自描述［`FULL_MOUNT` / `SUBSET_FILTERED`］、支持查询 `v_focus_cohort` / `v_focus_segment_window`、`SET enable_external_access = false;` 纵深只读沙箱与小分组同列自动差值预注册）；
    4. `run_stat_tool`（纯 Python stdlib 零 `scipy`/`numpy` 依赖，模块化拆分为 `stat_tools.py` / `stat_confounders.py` / `stat_workflows.py` 与初筛雷达家族 `causal_probes.py` / `anchor_detector.py` / `window_decomposer.py` / `t0_comutation_scanner.py`：明确“宏算子初筛雷达 + 自由 `run_sql` 深度解剖”边界，检出局部异常时输出结构化 **`drilldown_candidates`**；`scan_t0_switches_and_comutations` 执行 `verified_comutations` 与 `unmapped_raw_leads` 置信度双层隔离输出）；
    5. `emit_chart`（`render_chart.py` + `chart_spec.py` + `chart_custom.py` + `chart_bar_scales.py` 直连 DuckDB 每序列独立配额 `(first, min, max, last)` 四元组保极值降采样，支持多流同图、`dual_panel_metrics`、`>=20x` 跨量纲柱图自动防压扁 Decision 4A）；
    6. `request_clarification`（HITL 澄清原语，接入 LangGraph 原生 `interrupt()` / `Command(resume=...)` 与离线 `WAITING_HITL` 结构化回退）；
    - 外加升级版 `propose_conclusion`（由 Investigator 直接输出四段式因果骨架 `phenomenon_and_scope` / `causal_chain_steps` / `eliminated_hypotheses` / `companion_leads_and_boundary` 与 `draft_report_markdown` / `draft_chat_summary`、`ConclusionKind`、`PremiseVerdict`［含目标分组绑定 `verified_claim_id` 与 `BOTH_REFUTED` 双证伪］及 `next_mining_leads`）。
  - **知识资产、`VERIFIED` 字段级防覆盖硬锁与缺口导出工具**：`knowledge_assets/field_catalog/{l1_srs,l2_537}/v1.yaml` + `signal_chain_ontology.yaml` + `playbooks/` 全部纳入 `srs-agent validate`；`crystallizer.py` 严锁人工 `status: VERIFIED` 字段与 `array_families` 防 `CODE_AGENT` 覆盖（分歧输出 `conflict_report`）；提供 `srs-agent catalog-gap-report <csv_or_parquet...> --emit-yaml-skeleton` 自动输出活跃 `UNMAPPED_FIELD` 缺口与合规范 YAML 填空模板。

- **Layer 3 5 节点单脑直出、`deepseek-reasoner` 双档路由、`HypothesisLedger` 与靶向四红线 Verifier (`src/srs_agent/agent/`, `verifier.py`)**：
  - **5 节点查思写单脑直出（`graph.py`, `harness_nodes.py`, `v70_executor_node.py`, `investigator.py`, `critic_gate.py`, `synthesizer.py`, `synthesizer_post.py`）**：
    - 严守 5 节点环图拓扑（0 新增节点），`v70_investigator` 直接输出因果草稿，`v70_synthesizer` 主路径退居 **`0` 次额外 LLM 调用** 的确定性核验与装订器（`TurnMetrics` 拆分记录 `investigator_llm_calls` / `synthesizer_repair_llm_calls`）；
    - 移除 `inv_steps >= 2 and has_chart` 早收口紧箍咒，升级为双态探索引导 `build_v72_pacing_footer`（平稳快收口 / 异常深挖 + `loopback_bonus = +2`）；扁平预算 `STANDARD` 8 步 / 12 LLM、`DEEP_DIVE` 12 步 / 16 LLM；
    - **静态 Prompt 瘦身 `-43.6%`（`14,380 -> 8,113` 字符，字节锁定 KV Cache）与 `DEEP_DIVE` 双档推理模型路由（`OPT-08`）**：支持 `SRS_LLM_REASONING_MODEL`（如 `deepseek-reasoner` / `deepseek-r1` / `o1` / `o3` / `qwq`，缺省回退 `SRS_LLM_MODEL`）与 `SRS_LLM_REASONING_TIMEOUT_S`（默认 `120s`）；`llm/client.py` 自动省略不支持采样参数，在最后一条 `user` 消息之后的轮内 `assistant(tool_calls)` 完整保活 `reasoning_content`（0 次 HTTP 400 误降级 `json_codeact`），轮末落盘统一剥离确保 `langgraph_checkpoints.sqlite` **`0 B`** 残留；
  - **`FocusState 2.5` + `HypothesisLedger` + 通用跨层 `population_scope` (`memory.py`, `focus_cohort.py`)**：在四层持久化记忆（`M1~M4`）与 `locked_arms` / `active_contrast_anchor` 基础上，新增结构化三元组假设演进账本 `HypothesisLedger`（`confirmed_chain` / `ruled_out_branches` / `open_questions`）与字典驱动通用跨层子集规则（100% 清除 `_WEAK_FIELD_SUBSET_QUERY_RE` 及单题后置删数补丁），并搭配语义感知双模边界门控 `classify_boundary_mode` 与 Critic Gate Layer A (`INV-1 ~ INV-7`) / Layer B Skeptic Critic；
  - **靶向四红线 Verifier 与单句手术刀降级 (`verifier.py`, `verifier_legacy.py`)**：收束至 A（哨兵/裸 dBm 黑名单）/ B（带物理量纲与业务计数断言及极性）/ C（核心实体 ID 真实性）/ D（`InBoundaryGuard`）四类高危真值红线，释放无害段序号/3GPP 常量/合法墙钟跨度；命中违规时通过 `apply_surgical_sentence_degradation` 仅局部微修或摘除违规单句、100% 保留其余有效因果段落（5 列保底表仅用于 LLM 离线/空响应硬熔断）。

- **Layer 4 共享 `echarts_shared.js`、实时 SSE 与 ECharts 5 智能工作台 (`src/srs_agent/app/`, `src/srs_agent/reporting/`)**：
  - 规范共享渲染器 [`src/srs_agent/app/static/echarts_shared.js`](src/srs_agent/app/static/echarts_shared.js) 同时服务 Web 工作台与离线单文件 `export-html`（`chart_html.py` 内联），保证 Decision 4A 归一化柱图 Tooltip、`15/30/60/120 kHz` `FREQ_RB` 热力图时间轴与模 1024 `SFN / Subframe / Slot` 悬停 100% 一致；
  - 16MB 分片/文件夹递归导入、`#chartSourceSwitcher` `[联合图 (AMBR) | 自定义分析图 (N)]` 双源切换器（Decision 3A）、`#contextPlanStrip` 焦点记忆条、`STANDARD`/`DEEP_DIVE` 档位切换、折叠式工具执行卡片、Provenance 2.0 悬停溯源气泡与可点击 `next_mining_leads` 追问芯片。

## 快速开始

```bash
# 1. 安装核心与开发依赖（Python >= 3.11，含 langgraph 与 langgraph-checkpoint-sqlite）
pip install -e ".[dev]"

# 2. 可选：配置 STANDARD / DEEP_DIVE 双档模型路由（未配置 SRS_LLM_REASONING_MODEL 时自动回退 SRS_LLM_MODEL）
export SRS_LLM_MODEL="deepseek-chat"
export SRS_LLM_REASONING_MODEL="deepseek-reasoner"
export SRS_LLM_REASONING_TIMEOUT_S="120"

# 3. 运行知识资产静态契约门禁、v7.2 Gate A ~ Gate E 门禁与全量离线自动化测试（527 项 / 48 文件）
srs-agent validate
pytest -q tests/test_v72_gate_*.py tests/test_v72_opt07_drilldown_and_splits.py
pytest -q -m "not live_deepseek"

# 4. 运行全套离线评测门禁（单轮 30 例 + 多轮 7 轨迹 + v7.0 Holdout 30 题 + v7.1 Gate 7 32 单元因果盲测）
PYTHONPATH=src python3 evals/run_eval.py
LANGGRAPH_STRICT_MSGPACK=true srs-agent eval-multiturn
srs-agent eval-holdout --mode mock          # 支持 --mode mock|offline|live --max-cost-rmb 5.0
srs-agent eval-v71 --mode mock              # Gate 7: CE-01~CE-08 × V1~V4 = 32 单元；支持 --mode mock|live --output-json --output-md

# 5. 字典缺口扫描与 YAML 填空骨架导出（服务人工 VERIFIED 补典与外部 CodeAgent 批刷）
srs-agent catalog-gap-report tests/fixtures/NR_SRS_05-26_17-22-05.csv --emit-yaml-skeleton

# 6. 极速入库、挂载 L2 537、联合分析、CLI 诊断与一键启动 Web 工作台
srs-agent ingest tests/fixtures/NR_SRS_05-26_17-22-05.csv --name "实测标准集"
srs-agent attach-l2 --dataset <DATASET_ID> /path/to/Dest_T537.csv
srs-agent joint-analyze --dataset <DS_A> <DS_B> --feature-flag codeUsrSpfFlag
srs-agent diagnose --dataset-id <DATASET_ID> "分析 101 小区 preSinr<6 的样本分布" --effort STANDARD
srs-agent diagnose --dataset-id <DATASET_ID> "执行 5 步联合对照分析" --effort DEEP_DIVE --shortcut joint_5step
srs-agent serve --port 8080
```

## 文档导航

- **v7.2 脚手架松绑、去特判与专家级自主深挖优化规格书（Phase 1 & Phase 2 `OPT-01 ~ OPT-14` 已落地，`Gate A ~ Gate F`）**：[`docs/13_V72_HARNESS_UNBINDING_AND_DEEP_MINING_SPEC.md`](docs/13_V72_HARNESS_UNBINDING_AND_DEEP_MINING_SPEC.md)
- **v7.1 分段因果深挖 × 多粒度确定性底座 × 双模边界门控 × Verifier 3.0 架构详设（含 `V-63 ~ V-75` 对齐记录）与测试评审定稿（含 `Gate A ~ Gate E` + Gate 7）**：[`docs/11_V71_CAUSAL_ARCHITECTURE_AND_DETAILED_DESIGN.md`](docs/11_V71_CAUSAL_ARCHITECTURE_AND_DETAILED_DESIGN.md)、[`docs/12_V71_CAUSAL_TEST_AND_EVAL_DESIGN.md`](docs/12_V71_CAUSAL_TEST_AND_EVAL_DESIGN.md)
- 架构与模块设计：`docs/00_ARCHITECTURE_OVERVIEW.md` ～ `docs/05_DEVELOPMENT_PLAN.md`
- v6.2 四层记忆、持久化工作计划与 LangGraph Harness 详设：`docs/08_V62_AGENT_HARNESS_MEMORY_AND_LANGGRAPH_DESIGN.md`
- v7.0-Lean 统一单环 CodeAgent 架构详设与测试/盲测设计定稿：`docs/09_V70_CODEAGENT_ARCHITECTURE_AND_DETAILED_DESIGN.md`、`docs/10_V70_CODEAGENT_TEST_AND_EVAL_DESIGN.md`
- L2 537 + L1 SRS 基于 AMBR 拉齐 5 步联合分析手册（已同步 V-72/V-73 双口径与交集裁剪）：[`docs/07_JOINT_L2_537_L1_SRS_WORKFLOW.md`](docs/07_JOINT_L2_537_L1_SRS_WORKFLOW.md)
- 实测问题与迭代变更归档（**V-01 ～ V-75**）：[`docs/06_VERIFICATION_ISSUES_AND_CHANGELOG.md`](docs/06_VERIFICATION_ISSUES_AND_CHANGELOG.md)


