# 08. BesaMaster v6.2 智能体架构升级详设：四层工作记忆、持久化调查计划与 LangGraph Code-Agent Harness

- **版本目标**：v6.2（`pyproject.toml` `6.2.0`：Layer 3 记忆与编排内核全面升级 + Layer 4 双模异步 SSE 与工作台记忆交互 + Layer 1/2 数据底座与 `6+1` 原子工具链 100% 零改动复用）
- **文档定位**：BesaMasterV6 架构演进权威总设计说明书（承接 `docs/00_ARCHITECTURE_OVERVIEW.md`～`docs/07_JOINT_L2_537_L1_SRS_WORKFLOW.md`，统一定义工作记忆、调查计划状态机、LangGraph `StateGraph` 环图编排、零幻觉自修复门禁、实时 SSE 协议、工作台交互与多轮轨迹评测规范）
- **代码基线锚点**：`src/srs_agent/config.py`、`src/srs_agent/schemas.py`、`src/srs_agent/data/metadata_db.py`、`src/srs_agent/agent/{graph.py,intent_router.py,gate.py}`、`src/srs_agent/verifier.py`、`src/srs_agent/tools/registry.py`、`src/srs_agent/app/{api_server.py,static/index.html,static/styles.css}`
- **核心设计命题**：
  > **“每个问题对话是一个持久化演进的调查计划（Investigation Plan）；对话内的问题与背景陈述自动分类沉淀至会话背景知识库（Background Memory）与当前调查焦点（Focus Frame）进行单调迭代，并以 LangGraph 有状态环图外骨骼 + Code-Agent Harness 认知内核 + 确定性 Oracle 红线实现零退化、零幻觉闭环诊断。”**

---

## 第 0 章 执行摘要、v6.1 根因复盘与 v6.2 核心架构哲学

### 0.1 真实四轮渐进式排查退化现场复盘（Grounded Postmortem）

在真实 5G NR 外场拉网 TA 异常多轮渐进式排查对话中，无线专家按标准排障思维连续发起 4 轮交互：

1. **Turn 1（全局摸底）**：`这个用户的ta变化怎么样`
   - 系统路由至 `METRIC_OBSERVE`，扫描全时段双小区（`1_101` 与 `2_302`）`taValue` 分布，发现 `1_101` 存在高值长尾波动而 `2_302` 平稳。
2. **Turn 2（局部定界）**：`01:34:54～01:34:56内是否存在一个小区的ta突变，另外一个小区没有的现象，是怎么变化的`
   - 系统收窄至 `01:34:54 ~ 01:34:56` 并路由至 `ANOMALY_DIAGNOSE`，检出 `1_101` 小区在 `01:34:56.000`（`SFN 151`）发生 `taValue` `18 -> 74` 持续阶跃跳变，而同帧期 `2_302` 小区维持 `18` 平稳无突变。
3. **Turn 3（因果深挖）**：`Sfn 151这次突变有什么关联指标一起变化了吗能说明什么问题`
   - 系统锚定 `SFN 151` 自动扩展事件前后对比窗 `[-15s, +10s]`（即 `01:34:41 ~ 01:35:06`），路由至 `METRIC_COUPLING` 执行双轮全表伴随扫描并驱动 `knowledge_assets/playbooks/causal_graphs/ta_anomaly.yaml` 六大假设检验，确认 `H1_LINK_BUDGET_THRESHOLD_COLLAPSE`（`1_101` 的 `usrRsrp` 较 `2_302` 存在 `pre_gap = -6.2 dB` 基线劣势且率先跌破 `-114.5 dBm` 首径检测门限），并在报告下一步建议中提示专家核查两小区载波频段路损差异。
4. **Turn 4（背景物理陈述补充 —— v6.1 灾难性退化点）**：`101是4.9G小区，302是2.6G小区`
   - 用户直接响应 T3 报告建议，补充两小区的载波频段事实以完成物理机理闭环；**然而 v6.1 却丢失了 T3 锁定的 `SFN 151` 事件锚点、`01:34:41 ~ 01:35:06` 局部时间窗与 `H1` 假设账本，直接退化回全时段、全数据集的 `METRIC_OBSERVE` 基础描述统计！**

结合对现网代码库的逐行审计，造成该多轮退化及智能体能力瓶颈的根因可精确归结为 **记忆层 5 大断裂（M-G1～M-G5）** 与 **编排运行时 5 大结构性断层（O-G1～O-G5）**：

| 缺陷编号 | 缺陷模块与真实代码位置 | v6.1 现网运行机制剖析 | 引发的线上退化与工程后果 |
| --- | --- | --- | --- |
| **M-G1** | **无区分的语句硬分类**<br>`src/srs_agent/agent/intent_router.py:37-40, 480-488, 867-870` | 将所有用户输入一视同仁当作“独立新提问”做 10 类意图路由；`_ASSERTION_CLAUSE_RE` 仅匹配 `均为\|都是\|其实是\|视为\|同一用户\|假设`，无法识别 `101是4.9G小区，302是2.6G小区` 主系表实体属性陈述。 | T4 未命中突变/联动词且 `extract_metrics_from_text` 返回 `[]`，识别出双小区号后落入 `_is_intra_dataset_cell_comparison` 默认分支被降级为 `METRIC_OBSERVE`。 |
| **M-G2** | **单向脆弱的意图继承补丁**<br>`src/srs_agent/agent/intent_router.py:489-528` | `_apply_context_inheritance()` 仅对 `active_intent == FEATURE_AUDIT` 与 `ANOMALY_DIAGNOSE` 编写了正则白名单延续分支，**完全缺失 `METRIC_COUPLING` 因果深挖态的延续保护**。 | T3 的 `active_intent` 为 `METRIC_COUPLING`，T4 仅继承了 `target_metrics=["taValue"]`，主意图从 `METRIC_COUPLING` 塌缩回 `METRIC_OBSERVE`。 |
| **M-G3** | **局部时间窗与事件锚点蒸发**<br>`src/srs_agent/agent/intent_router.py:671-691` | 跨轮 `wall_time_range` 继承要求命中 `_TIME_INHERIT_HINT_RE` / `_EVENT_ANAPHORA_RE` 或 `primary == METRIC_COUPLING`。T4 纯背景陈述不含时间指代词且主意图已塌缩。 | T3 锁定的 `SFN 151` 事件锚点与 `01:34:41 ~ 01:35:06` 局部窗口在 T4 被清空为 `None`，退回全量 CSV 时间范围重扫。 |
| **M-G4** | **假设账本与非变点产物跨轮丢失**<br>`src/srs_agent/agent/graph.py:277-393, 631-644`<br>`src/srs_agent/schemas.py:284-286` | `_build_inherited_context()` 每轮全表扫描 `list_turns()`（未过滤 `WAITING_HITL / CANCELLED / FAILED`），仅从磁盘重读最近 4 个 `CHANGEPOINT_SCAN` 的 `summary.json`；`causal_context` 未落库；`InheritedSessionContext.refuted_hypotheses` 与 `available_artifact_index` 恒为空列表。 | T3 耗费双轮 DuckDB 扫描产出的耦合产物（含 `usrRsrp` 双小区 `pre_gap`、1D 门限、Lead-Lag）与 `H1~H6` 假设评分在 T4 全部蒸发，无法零重算复用已有证据。 |
| **M-G5** | **单列 `subject_assertion` 覆写风险**<br>`src/srs_agent/data/metadata_db.py:93, 423`<br>`src/srs_agent/agent/graph.py:155-157` | `sessions.subject_assertion` 仅为单个 `TEXT` 列，新轮次命中 `detected_subject_assertion` 即整串覆盖更新。 | 专家分多轮补充“所有 crnti 为同一拉网终端”、“101 是 4.9G”、“302 是 2.6G”或后续纠偏频段时，新陈述会直接抹除前序前提或残留冲突文本。 |
| **O-G1** | **名义依赖 LangGraph，实为单向过程脚本**<br>`pyproject.toml:27`<br>`src/srs_agent/agent/graph.py:66-3518` | `langgraph>=0.2.0` 被置于可选组 `llm`，`src/` 下 **0 处引用** `StateGraph`、`SqliteSaver` 或 `interrupt()`；`SRSOrchestrator`（3,518 行）实为同步线性三段式过程代码（`plan_and_scope` → `for g in goals` → `_synthesize_verified_report`），`fold_old_tool_messages` 产出的消息列表从未被模型消费。 | 缺乏多步动态重规划、原生检查点持久化与门禁驳回后的有界回环补证能力，无法构成真正的有状态智能体运行时。 |
| **O-G2** | **后置判重浪费与 `cache_hits=0` 失真**<br>`src/srs_agent/agent/graph.py:575, 3498`<br>`src/srs_agent/agent/gate.py:25-33` | `SemanticDedupGuard.check_and_record` 在 DuckDB 工具**执行落盘之后**才调用且未传 `window_slots`，使 `gate.py:30` 的 `<0.5x / >2.0x` 合法变焦豁免成为死代码；`turn_metrics.cache_hits` 硬编码为 `0`。 | 无法在执行前阻断同窗口重复查询，也无法准确度量进程内 `_cache` 与跨轮产物复用的算力收益。 |
| **O-G3** | **单次记日志伪门禁与死状态 `PARTIAL_BUDGET`**<br>`src/srs_agent/agent/gate.py:36-87`<br>`src/srs_agent/schemas.py:501` | `evaluate_closure_gate` 仅在静态循环结束后做一次布尔校验记日志，缺证据时不回环补调工具；`PARTIAL_BUDGET` 已在 Schema 声明但从未触发落库。 | 漏跑 `confounder_check` 或因果第 2 轮扫描时无法自动补救；超预算收敛与正常域外拒答混为一谈。 |
| **O-G4** | **HITL `/resume` 恢复断链与生命周期漏写**<br>`src/srs_agent/agent/graph.py:395-470`<br>`src/srs_agent/app/api_server.py:923-974` | `resume_turn` 手工重建 `AnalysisContext` 时遗漏 `inherited_context`、`subject_assertion` 与 `CancellationToken`；`RUNNING / CANCELLED / FAILED` 状态均未落库 `analysis_turns`；`/events` 仅为事后读库静态三帧伪 SSE。 | HITL 恢复后丢失会话记忆且长查询无法被 `/cancel-turn` 中断；前端在多步推理期间黑盒等待，刷新或崩溃后取消/异常记录丢失。 |
| **O-G5** | **受控合成覆盖窄且 `verifier.py` 频段误杀**<br>`src/srs_agent/agent/graph.py:1405-1772`<br>`src/srs_agent/verifier.py:21-48` | 受控 `{{claim:id}}` LLM 合成仅接入 `METRIC_COUPLING`，其余意图锁死在 ~1,800 行硬编码模板；`verifier.py` 仅豁免 `5G` 与后置 `小区 101`，遇到 `4.9G / 2.6G / n79 / 101小区` 即误判为幻觉数字，且无错误回喂自修复回路。 | 模型引入用户提供的 `4.9G` / `2.6G` 频段背景或偶发写出单个裸数字时一次性核验失败坠落，无法输出融合无线物理先验的高质量报告。 |

### 0.2 v6.2 核心架构范式跃迁

为从根源上终结“正则打补丁猜上下文”与“线性脚本假装状态图”，v6.2 确立 **四位一体（Four-Pillar Neuro-Symbolic Agent Harness）** 核心架构范式：

1. **四层工作记忆与单调持久化调查计划（4-Layer Working Memory & Persistent Investigation Plan）**：
   将会话状态严格解耦为 **M1 `BackgroundMemory`（会话级实体键控背景事实 + `superseded_by` 纠错链）**、**M2 `ActiveInvestigationPlan`（问题级单调 `FocusFrame` + `plan_steps` 待办账本 + 跨轮 `hypothesis_ledger` + 轻量 `artifact_index`）**、**M3 `ArchivedPlans`（同会话暂停话题无损归档与自动重激活）** 与 **M4 `LongTermKnowledge`（权威知识资产渐进披露与 `crystallizer.py` 防火墙）**。
2. **LangGraph 有状态环图外骨骼（LangGraph Stateful Cyclic Skeleton）**：
   将 `langgraph` 与 `langgraph-checkpoint-sqlite` 升级为核心运行时，构建 **5 节点有状态环图**（`interpret_and_update_plan` → `harness_planner` ↔ `execute_tools` → `closure_gate` ↺ → `synthesize_and_verify` ↺），采用物理隔离的 `langgraph_checkpoints.sqlite`（`thread_id = "{session_id}:{analysis_id}"`）托管原生 `interrupt() / Command(resume=...)` 与 `mount_config_hash` 挂载防漂移门禁。
3. **Code-Agent Harness 认知内核（Context Engineering & Compute Governance）**：
   借鉴现代 Code Agent（Claude Code / Cursor / Antigravity Harness）上下文工程，通过 4 段式 Token 预算化 `ContextAssembler`（置顶记忆头 + `ArtifactIndex` 轻量摘要表 + 按需单剧本/因果图/字段字典披露 + 保 `tool_call_id` 结构折叠轨迹）与三档跨轮产物复用策略，在 T4 类背景补充轮次实现 **0 次重复 DuckDB 扫描（Tier 0 直通）** 或 **单步窄窗增量核验（Tier 1 Delta）**。
4. **确定性红线与零幻觉自修复 Oracle（Deterministic Redlines & Verify-Repair Loop）**：
   前置/后置纯 Python `redlines.py` 守住物理超域（OOS）、A/B 数据集基数、精确时钟算术与焦点单调不退化硬锁；`closure_gate` 作为 0-LLM 环路验收员自动驱使缺口补证；`verifier.py` 扩展严格边界的射频频段（`4.9G / 2.6G / n79`）与上下文绑定背景事实复合豁免，配合有界 `max_repairs = 2` 的 `Verify-Repair` 自修复闭环与确定性双层模板安全底板，确保 **数值幻觉率恒等于 `0.0%`**，且在无外网/无 API Key 的离线模式（`llm_client.is_live == False`）下 **100% 双轨同构运行**。

---

## 第 1 章 全系统四层架构演进全景（v6.1 → v6.2）

### 1.1 v6.2 全栈四层协同架构图

```mermaid
flowchart TB
    subgraph L4["Layer 4: 交互、双模流式生命周期与多轮评测层 (v6.2 升级)"]
        API["FastAPI TurnExecutionHub (默认 mode=sync 兼容 + mode=async 11事件实时 SSE + 记忆 REST API)"]
        WB["ECharts 5 三栏工作台 (通栏发丝线 Context & Plan 记忆条 + 流式步骤条 + 双层 chat_summary / 详尽报告)"]
        CLI["CLI 工具链 (ingest / diagnose / explain / serve / validate / eval / eval-multiturn)"]
        EVAL["双轨评测体系 (golden_dataset.jsonl 30例单轮 + multi_turn_golden.jsonl 7大轨迹 MT01~MT07)"]
    end

    subgraph L3["Layer 3: LangGraph 有状态环图 + Code-Agent Harness + 4层工作记忆 (v6.2 核心重构)"]
        MEM["4-Layer SessionWorkingMemory (M1 BackgroundMemory + M2 ActivePlan + M3 ArchivedPlans + M4 Assets)"]
        N1["Node 1: interpret_and_update_plan (redlines.py 硬红线 + LLM 解释器 / offline_planner + 单调防退化归约)"]
        N2["Node 2: harness_planner (4段式 ContextAssembler + ArtifactIndex 三档复用 + 原生 interrupt 挂起)"]
        N3["Node 3: execute_tools (前置 window_slots 变焦判重 + RAM 缓存记账 + DuckDB 强中断 + 假设账本写回)"]
        N4["Node 4: closure_gate (0-LLM 环路验收 Oracle: PASS / LOOPBACK_TO_PLANNER / BUDGET_FREEZE)"]
        N5["Node 5: synthesize_and_verify (全意图受控 claim 双层合成 + RF 频段/事实复合豁免 + <=2轮自修复环)"]
        CKPT[("langgraph_checkpoints.sqlite (WAL SqliteSaver · thread_id = session_id:analysis_id)")]

        N1 -->|"常规诊断 / 追问 / SUPPLEMENT_FACTS"| N2
        N1 -->|"Fast-Path: 纯控制 / 硬超域 OOS"| N5
        N2 -->|"DELTA_QUERY / DISPATCH_TOOLS"| N3
        N3 -->|"写回 ArtifactRef + HypothesisLedger"| N2
        N2 -->|"REUSE_ONLY / FINISH"| N4
        N4 -->|"LOOPBACK_TO_PLANNER (缺必查证据)"| N2
        N4 -->|"PASS / BUDGET_FREEZE"| N5
        N5 -->|"VERIFY_REPAIR (repair_attempts < 2)"| N5
        MEM <--> N1
        MEM <--> N3
        MEM <--> N5
        CKPT <--> N2
    end

    subgraph L2["Layer 2: 6+1 最小正交原子工具与权威声明式知识资产 (100% 原生冻结保留)"]
        TOOLS["6+1 原子工具: inspect_schema / compute_stats(7 op) / analyze_series(3 op) / render_chart(5类+因果图) / drilldown_and_sql / search_knowledge / joint_analysis(L1+L2)"]
        REG["ToolRuntime (四联冻结 Artifact + claimable_metrics + query_fingerprint 缓存探针)"]
        KBASE["权威知识资产: field_catalog(l1_srs, l2_537, _concepts) + features(spf.md) + 9 Playbooks + ta_anomaly.yaml + crystallizer/validator"]
    end

    subgraph L1["Layer 1: 极速数据底座、SQL 安全沙箱与业务真值库 (ETL/DuckDB 100% 保留 + SQLite 增量扩展)"]
        ETL["极速无损 ETL: etl_srs.py + etl_l2_537.py (quote='' 1:1 零偏移 + GBK 探测 + 分小区迟滞 radio_slot + 主表/稀疏数组分离 Parquet)"]
        DUCK[":memory: DuckDB 临时安全视图 (v_l1_srs_valid / raw / arrays / audit / v_l2_537_valid / v_segment_window + bind_duckdb 毫秒中断)"]
        SSQL["safe_sql.py (ALLOWED_VIEWS 静态白名单 + SET enable_external_access=false + 15s 超时保护)"]
        BIZDB[("srs_agent.sqlite (AppSettings.sqlite_path · WAL 业务真值库: 原7表 + session_facts + investigation_plans)")]
    end

    WB <--> API
    CLI --> N1
    EVAL -.-> API
    API <--> N1
    API <--> N2
    API <--> N5
    N3 --> TOOLS
    TOOLS --> REG
    N2 -.->|"按焦点渐进披露单剧本 / 因果图 / 字段上下文"| KBASE
    N5 -.->|"CodeHandoffPayload 触发源码补齐"| KBASE
    TOOLS --> DUCK
    TOOLS --> SSQL
    DUCK --> ETL
    MEM <--> BIZDB
    API <--> BIZDB
```

### 1.2 四层职责边界与“100% 冻结保留 vs 平滑升级”精确对照矩阵

v6.2 严格遵循 **“底层算子与数据契约零破坏、认知记忆与状态图内核外科手术式升级”** 的工程原则：

| 架构层级 | 核心模块与真实仓库路径 | v6.2 策略 | 职责与边界详细说明 |
| --- | --- | --- | --- |
| **Layer 1**<br>数据底座与安全沙箱 | `src/srs_agent/data/etl_srs.py`<br>`src/srs_agent/data/etl_l2_537.py`<br>`src/srs_agent/data/{header_norm.py,input_resolver.py,time_align.py,waveform.py,metrics.py,joint_l1_l2.py}`<br>`src/srs_agent/data/duckdb_session.py`<br>`src/srs_agent/safe_sql.py`<br>`src/srs_agent/cancel.py` | **100% 零改动保留** | 4,186 列超宽 CSV `quote=''` 零偏移流式入库、分小区迟滞 `radio_slot`、`main.parquet + arrays.parquet` 双表架构、`:memory:` DuckDB 按需视图挂载、`SET enable_external_access=false` 沙箱与 `CancellationToken.bind_duckdb` C++ 级 `con.interrupt()` 完全不动。 |
| **Layer 1**<br>业务元数据持久化 | `src/srs_agent/config.py`<br>`src/srs_agent/data/metadata_db.py` | **向后兼容增量扩展** | 保持 `AppSettings.sqlite_path`（`workspace_storage/srs_agent.sqlite`）及原有 7 张表零破坏；新增 `session_facts`、`investigation_plans` 表与幂等列迁移，新增 `list_valid_turns()` 有效轮次过滤与 `recover_stale_running_turns()` 启动自愈；新增 `AppSettings.checkpoint_sqlite_path`（`workspace_storage/langgraph_checkpoints.sqlite`）。 |
| **Layer 2**<br>`6+1` 正交原子工具 | `src/srs_agent/tools/inspect_schema.py` (`run_inspect_schema`)<br>`src/srs_agent/tools/compute_stats.py` (`run_compute_stats`)<br>`src/srs_agent/tools/analyze_series.py` (`run_analyze_series`)<br>`src/srs_agent/tools/render_chart.py` (`run_render_chart`, `render_causal_coupling_chart`)<br>`src/srs_agent/tools/drilldown_and_sql.py` (`run_explain_result`, `run_safe_sql_tool`)<br>`src/srs_agent/tools/search_knowledge.py` (`run_search_knowledge`)<br>`src/srs_agent/tools/joint_analysis.py` (`run_joint_ambr_analysis`) | **100% 零改动保留** | 全部 6 个基础正交工具 + 第 7 个跨层 `L1+L2` 联合分析工具的函数签名、`ComputeStatsOp(7) / AnalyzeSeriesOp(3) / ChartType(5) -> EvidenceType(20)` 严格映射、扁平 `claimable_metrics` 与 `ChartSpec` 输出契约 100% 原样复用；仅在 `tools/registry.py` (`ToolRuntime`) 补齐缓存命中计数探针。 |
| **Layer 2**<br>声明式领域知识资产 | `knowledge_assets/field_catalog/{_concepts.yaml,l1_srs/v1.yaml,l2_537/v1.yaml}`<br>`knowledge_assets/features/spf.md`<br>`knowledge_assets/playbooks/*.yaml`（9 个剧本 + `intent_matrix.yaml`）<br>`knowledge_assets/playbooks/causal_graphs/ta_anomaly.yaml`<br>`src/srs_agent/knowledge/{catalog.py,playbook.py,causal_graph.py,store.py,crystallizer.py,validator.py}` | **100% 零改动保留** | 全部 YAML/Markdown 权威知识资产、`evaluate_causal_hypotheses` 因果评估引擎、`HybridKnowledgeStore` 8x `VERIFIED` 提权检索、`crystallizer.py`（禁覆写 `source="HUMAN"`）与 `validator.py` 静态门禁原样作为 Harness 的声明式弹药库。 |
| **Layer 3**<br>记忆、编排与核验内核 | `src/srs_agent/schemas.py` *(扩展)*<br>`src/srs_agent/agent/memory.py` *(新建)*<br>`src/srs_agent/agent/state.py` *(新建)*<br>`src/srs_agent/agent/redlines.py` *(新建)*<br>`src/srs_agent/agent/input_interpreter.py` *(新建)*<br>`src/srs_agent/agent/offline_planner.py` *(新建)*<br>`src/srs_agent/agent/context_assembler.py` *(新建)*<br>`src/srs_agent/agent/harness_nodes.py` *(新建)*<br>`src/srs_agent/agent/synthesizer.py` *(新建)*<br>`src/srs_agent/reporting/templates_by_intent.py` *(拆出)*<br>`src/srs_agent/agent/{graph.py,intent_router.py,gate.py}` *(重构/升级)*<br>`src/srs_agent/verifier.py` *(升级)* | **v6.2 核心重构升级** | 落地 M1～M4 四层工作记忆与单调 `InvestigationPlan`；将 883 行 `intent_router.py` 拆解为硬红线 + 在线 LLM 解释器 + 计划感知离线规划器（保留 `parse_intent_two_stage` 兼容入口）；将 3,518 行 `graph.py` 重构为真实 LangGraph 5 节点有状态环图（保留 `SRSOrchestrator` 同步门面）；激活前置变焦判重、环路 `closure_gate`、RF 频段/背景事实复合豁免与 `max_repairs=2` 自修复环。 |
| **Layer 4**<br>流式交付、工作台与评测 | `src/srs_agent/app/turn_runner.py` *(新建)*<br>`src/srs_agent/app/{api_server.py,cli.py}` *(升级)*<br>`src/srs_agent/app/static/{index.html,styles.css}` *(升级)*<br>`evals/{multi_turn_golden.jsonl,run_multiturn_eval.py}` *(新建)* | **平滑功能增强** | 闭合 6 大轮次生命周期写库缺口；支持 `?mode=sync\|async` 双模与 11 类事件实时 SSE（兼容已完成轮次 `event: report` 回放）；新增工作记忆 REST API 与遵循 `gemini-frontend-design` 的发丝线 `#contextPlanStrip` 记忆条；落地 7 大多轮轨迹（`MT01~MT07`）评测硬门禁。 |

---

## 第 2 章 四层工作记忆体系与持久化调查计划（4-Layer Memory & Persistent Plan）

### 2.1 四层记忆职责划分与协同拓扑

v6.2 将智能体运行期与跨期知识按 **作用域（Scope）× 易变性（Mutability）× 信任边界（Trust Boundary）** 正交划分为 `M1 ~ M4` 四层：

| 层级 | 名称与核心模型 | 作用域与生命周期 | 核心承载内容 | 读写演进与隔离规则 |
| --- | --- | --- | --- | --- |
| **Layer M1** | **`BackgroundMemory`**<br>会话背景知识库 | **Session 级持久化**<br>（绑定 `session_id`，跨调查计划切换全程共享保留） | 1. `domain_facts`：用户/专家声明的领域事实（如 `1_101=4.9GHz`、`2_302=2.6GHz`、共站拓扑、单终端拉网重接入前提）<br>2. `metric_definitions`：会话内指标口径或经验门限补充<br>3. `entity_profiles`：由活跃事实确定性编译的实体画像字典（`cell / ue / site / dataset / session`）<br>4. `scope_constraints`：全局过滤与哨兵剔除（`exclude_values`） | **规范化 `fact_key` 实体键控 Upsert + `superseded_by` 链式纠错**（严禁物理覆写抹除审计链；双向同步兼容 `sessions.subject_assertion` 与 `sessions.active_scope_json`）。 |
| **Layer M2** | **`ActiveInvestigationPlan`**<br>当前活跃调查计划 | **Topic / Problem 级持久化**<br>（同一诊断主线内跨轮单调迭代，直至闭环或切换话题） | 1. `plan_id`、`topic_signature`、`problem_statement`、`root_question`<br>2. **单调 `FocusFrame`**：`stage`（`OBSERVE -> LOCALIZE -> CAUSAL_DEEP_DIVE -> HYPOTHESIS_REFINEMENT`）、`primary_intent`、`target_metrics`、`target_cells`、`wall_time_range`、`slot_range`、`event_anchor`、`known_events`<br>3. `plan_steps`：持久化诊断步骤 Todo 账本<br>4. `hypothesis_ledger`：跨轮持久化的因果假设检验账本（`OPEN / CONFIRMED / PLAUSIBLE / FALSIFIED / INSUFFICIENT_DATA`）<br>5. `artifact_index`：带 `scope_hash` 与 `key_metrics_digest` 的轻量可复用产物索引 | **5 类 `PlanAction` 受控归约状态机**；在 `SUPPLEMENT_FACTS` 与 `DEEPEN_INVESTIGATION` 动作下受硬防退化不变量（I1/I2）保护，严禁清空局部时间窗/事件锚点或降级 `stage`。 |
| **Layer M3** | **`ArchivedPlans`**<br>同会话归档计划栈 | **Session 内非活跃 Topic 级**<br>（切换正交话题时无损冻结，支持三维匹配自动重激活） | 同一 `session_id` 内已暂停（`PAUSED`）或已完结（`COMPLETED`）的历史 `InvestigationPlan` 完整快照（完好封存其局部 `FocusFrame`、`hypothesis_ledger` 与 `artifact_index`）。 | 开启正交新问题（如 T5 查全时段 SPF）时 `M2 -> M3(PAUSED)`，新计划用干净全局窗口防串味；回指早期事件（如 T6“回到刚才 SFN 151”）时自动从 `M3` 唤醒回 `M2` 并融合最新 `M1` 背景。 |
| **Layer M4** | **`LongTermKnowledge`**<br>跨会话权威领域知识资产 | **Global 仓库级持久化**<br>（Git 版本受控，受 `validator.py` CI 静态门禁保护） | 1. `knowledge_assets/field_catalog/`（`_concepts.yaml`、`l1_srs/v1.yaml`、`l2_537/v1.yaml`）<br>2. `knowledge_assets/features/spf.md`<br>3. `knowledge_assets/playbooks/*.yaml` 与 `playbooks/causal_graphs/ta_anomaly.yaml`<br>4. `HybridKnowledgeStore`（FTS5 + `VERIFIED` 8x 提权检索） | 会话运行期 **只读按需渐进披露**；会话私有事实严禁直接写 `M4`；仅通过 `CodeHandoffPayload` 或 `logs/tool_exec.jsonl` 高频探针聚合，经 `crystallizer.py`（禁覆写 `source="HUMAN"` + `validator.py` 校验）受控沉淀。 |

```mermaid
flowchart TD
    USER["用户输入 Utterance (提问 / 背景事实陈述 / 混合句 / 控制指令 / 框选)"] --> N1["Node 1: interpret_and_update_plan (前置红线 + 语义解释 + 纯Python归约器)"]

    subgraph MEM["4-Layer Persistent Working Memory (SessionWorkingMemory)"]
        direction TB
        M1["Layer M1: BackgroundMemory (Session级持久化) - domain_facts / entity_profiles / scope_constraints"]
        M2["Layer M2: ActiveInvestigationPlan (当前问题主线) - FocusFrame / plan_steps / hypothesis_ledger / artifact_index"]
        M3["Layer M3: ArchivedPlans (同会话暂停/完结话题栈) - 按 event_anchor / topic_signature 自动重激活"]
        M4["Layer M4: LongTermKnowledge (全局权威知识库) - field_catalog / playbooks / ta_anomaly.yaml / HybridKnowledgeStore"]
    end

    N1 -->|"1. 事实分类键控 Upsert (superseded_by 纠错链)"| M1
    N1 -->|"2. PlanAction 状态转移 (I1/I2 单调防退化硬锁)"| M2
    M2 <-->|"INIT_OR_SWITCH_PLAN 归档隔离 / 话题回归唤醒"| M3

    M1 -->|"置顶注入 Pinned Header"| N2["Node 2: harness_planner (ContextAssembler & 三档复用判定)"]
    M2 -->|"注入焦点 / Todo步骤 / 假设账本 / ArtifactIndex"| N2
    M4 -->|"按 FocusFrame 按需渐进披露单剧本与因果图"| N2

    N2 -->|"REUSE_ONLY (Tier 0 零DuckDB直通)"| N4["Node 4: closure_gate (0-LLM 环路验收 Oracle)"]
    N2 -->|"DELTA_QUERY / DISPATCH_TOOLS"| N3["Node 3: execute_tools (6+1 原子工具执行与前置变焦判重)"]
    N3 -->|"更新 ArtifactIndex / known_events / HypothesisLedger"| M2
    N3 --> N2
    N4 -->|"LOOPBACK_TO_PLANNER"| N2
    N4 -->|"PASS / BUDGET_FREEZE"| N5["Node 5: synthesize_and_verify (融合 M1 物理先验 + M2 假设 + claim_table 零幻觉合成)"]

    N5 -->|"仅合法终态原子提交 (I5 不变量)"| DB[("srs_agent.sqlite (sessions + session_facts + investigation_plans)")]
    N5 -.->|"CodeHandoffPayload -> crystallizer.py + validator.py"| M4
```

### 2.2 各层深度工程机制设计

#### 2.2.1 Layer M1 `BackgroundMemory`：实体键控 Upsert、`superseded_by` 纠错链与双向兼容

1. **为什么严禁单字符串覆盖或无脑文本追加**：
   在外场排障中，专家往往跨多轮补充前提并可能中途纠偏：
   - 第 1 轮：`"所有 crnti 均为同一测试终端在拉网过程中重新接入"`（主体同一性前提）
   - 第 4 轮：`"101是4.9G小区，302是2.6G小区"`（双小区载波频段属性）
   - 第 6 轮：`"更正一下，302是2.1G小区"`（事实纠偏）
   若单字段覆盖，后一条会抹掉前一条；若纯文本追加，第 6 轮后上下文将同时存在 `"302是2.6G"` 与 `"302是2.1G"` 导致推理冲突。

2. **规范化三元组键（Canonical `fact_key`）与四态演进规则**：
   每条 `DomainFact` 拥有唯一 `fact_id`（如 `fact_7a2c91e0`）及规范化实体属性键 `fact_key = "{entity_type}:{entity_id}:{attribute}"`（其中简称小区号自动对齐当前挂载数据集的 `cell_key`，如 `"101"` 对齐为 `"1_101"`，生成 `cell:1_101:band`；会话级前提生成 `session:global:subject_assertion`）：
   - **正交新增（`INSERTED`）**：`fact_key` 在当前 `ACTIVE` 事实集中不存在时（如已有 `cell:1_101:band`，新增 `cell:2_302:band`），直接以 `status="ACTIVE"` 插入，互不干扰。
   - **幂等重申（`UNCHANGED`）**：`fact_key` 相同且归一化 `value` 与 `unit` 一致时，仅刷新 `updated_at` 并追加 `confirmed_turn_ids`，绝不产生重复条目。
   - **冲突纠错（`SUPERSEDED`）**：`fact_key` 相同但 `value` 变更时（如 `cell:2_302:band` 从 `"2.6GHz"` 改为 `"2.1GHz"`），**绝不物理删除旧记录**，而是将旧条目置为 `status="SUPERSEDED"` 并写入 `superseded_by = new_fact.fact_id`，同时插入 `status="ACTIVE"` 的新条目。Prompt 组装器与 `entity_profiles` **仅读取 `status == "ACTIVE"` 的条目**，而数据库与日志完整保留纠错血缘。
   - **显式撤回（`RETRACTED`）**：用户通过对话或工作台 `PATCH /api/sessions/{sid}/memory/facts` 移除某条背景事实时，将其置为 `status="RETRACTED"` 并立即重算 `entity_profiles`。

3. **`entity_profiles` 确定性派生视图与 `sessions.subject_assertion` 双向兼容**：
   - 每次 `domain_facts` 更新后，`BackgroundMemory.rebuild_entity_profiles()` 自动编译出结构化嵌套字典（如 `{"cell": {"1_101": {"band": "4.9GHz", "freq_ghz": 4.9, "nr_band": "n79"}, "2_302": {"band": "2.6GHz", "freq_ghz": 2.6, "nr_band": "n41"}}}`），供合成节点直接按实体键读取。
   - 同时 `compile_subject_assertion_summary()` 将全部 `ACTIVE` 事实渲染为紧凑单行摘要（如 `"所有crnti均为同一拉网终端重接入；101=4.9GHz；302=2.6GHz"`），同步回写至 `sessions.subject_assertion` 与 `AnalysisContext.subject_assertion`；读取存量 v6.1 旧会话时若 `sessions.subject_assertion` 非空，亦自动反向包装为初始 `ACTIVE` `DomainFact`，实现 100% 双向无缝兼容。

#### 2.2.2 Layer M2 `ActiveInvestigationPlan`：单调焦点帧、Todo 账本、假设账本与产物索引

1. **单调演进 `FocusFrame`**：
   - 显式定义四阶偏序诊断阶段 `InvestigationStage`：`OBSERVE (1)` → `LOCALIZE (2)` → `CAUSAL_DEEP_DIVE (3)` → `HYPOTHESIS_REFINEMENT (4)`。
   - 统一收敛空间焦点（`target_cells`、`primary_cell`、`peer_cell`）、指标焦点（`target_metrics`、`co_focus_metrics`）、时间/时频焦点（`wall_time_range`、`slot_range`、`rb_range`）以及结构化突变事件锚点 `event_anchor` 与已检出事件表 `known_events`（彻底淘汰 v6.1 每轮重读磁盘 4 个 `summary.json` 的开销）。
2. **持久化步骤账本 `plan_steps`**：
   - 将单轮即焚的 `GoalItem` 升级为跨轮演进的 `PlanStep` 列表，记录每步所属 `stage`、必查 `EvidenceType`、状态（`PENDING / IN_PROGRESS / COMPLETED / SKIPPED_REUSED / BLOCKED`）及产出/复用的 `artifact_id`。
3. **跨轮因果假设账本 `hypothesis_ledger`**：
   - 与 `src/srs_agent/knowledge/causal_graph.py`（`evaluate_causal_hypotheses`）无缝打通。T3 完成双轮耦合扫描后，`H1_LINK_BUDGET_THRESHOLD_COLLAPSE`（`CONFIRMED`）、`H3_MULTIPATH_FIRST_PATH_JUMP`（`PLAUSIBLE`）及已被表内证据排除的 `H4 / H5 / H6`（`FALSIFIED`）连同其 `(artifact_id, metric_path)` 证据指针与 `pending_checks` 全量持久化落盘。T4 补充 `101=4.9G, 302=2.6G` 后，直接在账本上对 `H1` 写入 `physics_alignment_notes` 并核销 `pending_checks`，无需重跑假设证伪。
4. **轻量可复用产物索引 `artifact_index`**：
   - 严格遵循 `ArtifactRef` 轻量化原则（不存原始采样数组与 `ChartSpec` 点阵），额外携带 `scope_hash`、`mount_config_hash`、`metrics_covered`、`cells_covered` 与精选 Top 12 `key_metrics_digest`（如 `{"$.coupling.anchor_before": 18, "$.coupling.anchor_after": 74, "$.coupling.did_comparison[0].pre_gap": -6.2}`），使 `harness_planner` 仅凭内存索引即可完成 **0-DuckDB 命中判定**。

#### 2.2.3 Layer M3 `ArchivedPlans` 与 Layer M4 `LongTermKnowledge` 边界

- **M3 话题无损切换与三维重激活**：当 `plan_action == PlanAction.INIT_OR_SWITCH_PLAN` 时，先在 `archived_plans` 中按 **① 事件锚点精确命中（如 `SFN 151` / `18->74`）**、**② 回指词 + `topic_signature` 命中（如 `taValue@1_101,2_302`）**、**③ LLM `target_plan_id` 显式指向** 做三维检索。未命中则将当前 `active_plan` 置为 `PAUSED` 压入 `archived_plans` 并创建全新干净 `FocusFrame(stage=OBSERVE, wall_time_range=None)`（防止局部 `25s` 窗口污染新话题的全时段统计）；一旦命中则原地交换恢复历史计划的全部焦点、假设与产物索引，并自动共享期间在 `M1` 新增或更正的背景事实。
- **M4 渐进披露与反向沉淀防火墙**：运行期按 `FocusFrame` 仅向 Planner/Synthesizer 注入当前匹配的 1 个 Playbook、1 个因果图及活跃字段的 `KnowledgeCatalog.get_field_context()`；单次会话私有拓扑事实（如 `101=4.9G`）严禁写入全局 `knowledge_assets/`，仅当生成 `CodeHandoffPayload` 或经 `crystallizer.aggregate_probe_leaderboard` 聚合跨会话共性未映射字段后，才经 `apply_field_catalog_patch(..., actor="CODE_AGENT")` + `validate_knowledge_assets()` 门禁固化入 `M4`。

---

### 2.3 Pydantic v2 权威数据契约定义（合入 `src/srs_agent/schemas.py`）

以下契约 100% 基于 Pydantic v2 编写，直接复用 `src/srs_agent/schemas.py` 既有的 `sanitize_json_value`、`safe_json_dumps`、`EvidenceType`、`DrillLevel`、`PrimaryIntent`、`ScopeFilter`、`RefutedHypothesis` 与 `InheritedSessionContext`，全篇第 2～5 章严格统一使用本节定义的枚举名与字段名：

```python
# ============================================================================
# BesaMaster v6.2: 4-Layer Working Memory & Persistent Investigation Plan Schemas
# Drop-in extension for src/srs_agent/schemas.py (Pydantic v2)
# ============================================================================

from __future__ import annotations

import datetime as dt
import hashlib
import uuid
from enum import Enum
from typing import Any, Literal

from pydantic import BaseModel, Field, field_validator, model_validator

from srs_agent.schemas import (
    DrillLevel,
    EvidenceType,
    InheritedSessionContext,
    PrimaryIntent,
    RefutedHypothesis,
    ScopeFilter,
    safe_json_dumps,
    sanitize_json_value,
)


def _utc_now_iso() -> str:
    return dt.datetime.now(dt.timezone.utc).isoformat()


def compute_scope_hash(
    scope: ScopeFilter,
    dataset_ids: list[str],
    mount_config_hash: str,
) -> str:
    """计算锚定数据集集合、挂载角色指纹与有效过滤条件（含时间窗/小区/哨兵剔除）的确定性作用域哈希。"""
    canonical_payload = {
        "datasets": sorted(str(d) for d in dataset_ids),
        "mount_hash": str(mount_config_hash or ""),
        "scope": scope.model_dump(mode="json"),
    }
    return hashlib.sha256(safe_json_dumps(canonical_payload, sort_keys=True).encode("utf-8")).hexdigest()[:16]


class InvestigationStage(str, Enum):
    """单问题调查计划的四阶单调演进阶段枚举。"""

    OBSERVE = "OBSERVE"                              # 阶段 1：全局/基线分布与趋势摸底
    LOCALIZE = "LOCALIZE"                            # 阶段 2：异常时段、突变事件点或问题小区/子群定界
    CAUSAL_DEEP_DIVE = "CAUSAL_DEEP_DIVE"            # 阶段 3：多指标伴随联动、Lead-Lag、DiD 与因果图假设检验
    HYPOTHESIS_REFINEMENT = "HYPOTHESIS_REFINEMENT"  # 阶段 4：融合外部频段/拓扑/配置背景事实做物理机制印证与收敛


STAGE_RANK: dict[InvestigationStage, int] = {
    InvestigationStage.OBSERVE: 1,
    InvestigationStage.LOCALIZE: 2,
    InvestigationStage.CAUSAL_DEEP_DIVE: 3,
    InvestigationStage.HYPOTHESIS_REFINEMENT: 4,
}


class PlanAction(str, Enum):
    """每轮用户输入对调查计划的 5 类标准状态机转移操作。"""

    INIT_OR_SWITCH_PLAN = "INIT_OR_SWITCH_PLAN"    # 开启首个计划、切换至正交新问题，或重激活归档计划
    NARROW_SCOPE = "NARROW_SCOPE"                  # 在当前主线内收窄时间窗、锁定目标小区/连接段或框选时频区间
    DEEPEN_INVESTIGATION = "DEEPEN_INVESTIGATION"  # 沿当前焦点继续下钻（追问突变关联指标、物理根因、微观回查）
    SUPPLEMENT_FACTS = "SUPPLEMENT_FACTS"          # 补充领域背景事实/物理拓扑陈述（如 T4: "101是4.9G，302是2.6G"）
    RESET_SCOPE = "RESET_SCOPE"                    # 用户显式要求回到全时段/全局视角，解除局部时间窗与事件锚点


class FactCategory(str, Enum):
    """Layer M1 会话背景知识分类枚举。"""

    ENTITY_PROFILE = "ENTITY_PROFILE"          # 小区/站点/终端物理属性（如频段 4.9G/2.6G、64T64R、功率配置）
    SUBJECT_ASSERTION = "SUBJECT_ASSERTION"    # 测试对象同一性前提（如“所有 crnti 均为同一拉网终端重接入”）
    RADIO_TOPO_ENV = "RADIO_TOPO_ENV"          # 无线拓扑与外场环境（如共站同覆盖、拉远路线、高架遮挡）
    METRIC_SEMANTIC = "METRIC_SEMANTIC"        # 专家对字段口径或经验门限的补充说明
    SCOPE_CONSTRAINT = "SCOPE_CONSTRAINT"      # 会话级分析约束（如指定将某异常常数视为哨兵剔除）


class HypothesisStatus(str, Enum):
    """跨轮持久化因果假设状态枚举（兼容 causal_graph.py 并扩展 OPEN 初始态）。"""

    OPEN = "OPEN"                              # 待检验
    CONFIRMED = "CONFIRMED"                    # 已被量化证据确认
    PLAUSIBLE = "PLAUSIBLE"                    # 部分证据吻合，待物理背景或增量指标进一步收敛
    FALSIFIED = "FALSIFIED"                    # 已被表内证据明确证伪排除
    INSUFFICIENT_DATA = "INSUFFICIENT_DATA"    # 当前挂载数据源缺少关键检验列


# ---------------- Layer M1 Models ----------------


class DomainFact(BaseModel):
    """Layer M1 实体键控领域背景事实（支持 superseded_by 纠错审计链，严禁盲目物理覆盖）。"""

    fact_id: str = Field(default_factory=lambda: f"fact_{uuid.uuid4().hex[:8]}")
    fact_key: str = Field(
        default="",
        description="规范化唯一属性键 '{entity_type}:{entity_id}:{attribute}'，如 'cell:1_101:band'",
    )
    category: FactCategory = FactCategory.ENTITY_PROFILE
    entity_type: Literal["cell", "ue", "site", "dataset", "metric", "session"] = "cell"
    entity_id: str = "global"
    attribute: str
    value: str | int | float | bool | dict[str, Any] | list[Any]
    unit: str = ""
    display_text: str = Field(
        default="",
        description="供工作台 Context & Plan Strip 与 SSE 紧凑展示的短标签（如 '101=4.9GHz'）",
    )
    normalized_meta: dict[str, Any] = Field(
        default_factory=dict,
        description="结构化物理元数据（如 {'freq_ghz': 4.9, 'nr_band': 'n79'}）",
    )
    raw_statement: str = ""
    physical_implication: str = ""
    source: Literal["USER_DIALOG", "USER_UI_EDIT", "SESSION_META", "SYSTEM_INFERRED"] = "USER_DIALOG"
    source_turn_id: str | None = None
    confirmed_turn_ids: list[str] = Field(default_factory=list)
    status: Literal["ACTIVE", "SUPERSEDED", "RETRACTED"] = "ACTIVE"
    superseded_by: str | None = None
    confidence: float = Field(default=1.0, ge=0.0, le=1.0)
    created_at: str = Field(default_factory=_utc_now_iso)
    updated_at: str = Field(default_factory=_utc_now_iso)

    @field_validator("value", "normalized_meta", mode="before")
    @classmethod
    def _clean_fact_json(cls, v: Any) -> Any:
        return sanitize_json_value(v)

    @model_validator(mode="after")
    def _ensure_canonical_fields(self) -> DomainFact:
        if not self.fact_key.strip():
            self.fact_key = f"{self.entity_type}:{self.entity_id.strip()}:{self.attribute.strip()}"
        if not self.display_text.strip():
            if self.category == FactCategory.SUBJECT_ASSERTION:
                self.display_text = str(self.raw_statement or self.value)[:36]
            elif self.entity_type == "cell":
                short_cell = self.entity_id.split("_")[-1] if "_" in self.entity_id else self.entity_id
                val_s = f"{self.value}{self.unit}" if self.unit and not str(self.value).endswith(self.unit) else str(self.value)
                self.display_text = f"{short_cell}={val_s}"
            else:
                self.display_text = str(self.raw_statement or f"{self.entity_id}.{self.attribute}={self.value}")[:36]
        return self


class MetricDefinitionNote(BaseModel):
    """Layer M1 会话内用户/专家补充的指标语义口径或自定义门限备忘。"""

    note_id: str = Field(default_factory=lambda: f"mnote_{uuid.uuid4().hex[:8]}")
    metric_name: str
    source_type: str = "l1_srs"
    note_kind: Literal["UNIT_OR_SCALE_HINT", "CUSTOM_THRESHOLD", "INTERPRETATION_RULE", "SENTINEL_NOTE"] = (
        "INTERPRETATION_RULE"
    )
    content: str
    structured_params: dict[str, Any] = Field(default_factory=dict)
    source_turn_id: str | None = None
    status: Literal["ACTIVE", "SUPERSEDED", "RETRACTED"] = "ACTIVE"
    superseded_by: str | None = None
    updated_at: str = Field(default_factory=_utc_now_iso)

    @field_validator("structured_params", mode="before")
    @classmethod
    def _clean_params(cls, v: Any) -> Any:
        return sanitize_json_value(v)


class BackgroundMemory(BaseModel):
    """Layer M1 会话级持久化背景知识库（跨 InvestigationPlan 话题切换全程保留）。"""

    domain_facts: list[DomainFact] = Field(default_factory=list)
    metric_definitions: list[MetricDefinitionNote] = Field(default_factory=list)
    entity_profiles: dict[str, dict[str, dict[str, Any]]] = Field(
        default_factory=dict,
        description="由 ACTIVE domain_facts 派生编译的快速视图: {entity_type: {entity_id: {attr: val, ...}}}",
    )
    scope_constraints: ScopeFilter = Field(
        default_factory=ScopeFilter,
        description="会话级全局过滤约束（如 exclude_values 哨兵剔除），与 sessions.active_scope_json 同步",
    )

    def active_facts(self) -> list[DomainFact]:
        return [f for f in self.domain_facts if f.status == "ACTIVE"]

    def upsert_fact(self, incoming: DomainFact) -> tuple[DomainFact, Literal["INSERTED", "UNCHANGED", "SUPERSEDED"]]:
        """按 fact_key 执行幂等合并或链式纠错（绝不物理覆盖旧记录）。"""
        now = _utc_now_iso()
        canonical_key = incoming.fact_key.strip()
        superseded_any = False
        for existing in self.domain_facts:
            if existing.status == "ACTIVE" and existing.fact_key == canonical_key:
                if existing.value == incoming.value and existing.unit == incoming.unit:
                    existing.updated_at = now
                    if incoming.source_turn_id and incoming.source_turn_id not in existing.confirmed_turn_ids:
                        existing.confirmed_turn_ids.append(incoming.source_turn_id)
                    if incoming.normalized_meta:
                        existing.normalized_meta.update(incoming.normalized_meta)
                    self.rebuild_entity_profiles()
                    return existing, "UNCHANGED"
                existing.status = "SUPERSEDED"
                existing.superseded_by = incoming.fact_id
                existing.updated_at = now
                superseded_any = True

        incoming.status = "ACTIVE"
        incoming.updated_at = now
        if incoming.source_turn_id and incoming.source_turn_id not in incoming.confirmed_turn_ids:
            incoming.confirmed_turn_ids.append(incoming.source_turn_id)
        self.domain_facts.append(incoming)
        self.rebuild_entity_profiles()
        return incoming, ("SUPERSEDED" if superseded_any else "INSERTED")

    def retract_fact(self, fact_id: str) -> bool:
        for f in self.domain_facts:
            if f.fact_id == fact_id and f.status == "ACTIVE":
                f.status = "RETRACTED"
                f.updated_at = _utc_now_iso()
                self.rebuild_entity_profiles()
                return True
        return False

    def rebuild_entity_profiles(self) -> dict[str, dict[str, dict[str, Any]]]:
        profiles: dict[str, dict[str, dict[str, Any]]] = {}
        for f in self.active_facts():
            ent_bucket = profiles.setdefault(f.entity_type, {}).setdefault(f.entity_id, {})
            val_s = f"{f.value}{f.unit}" if f.unit and not str(f.value).endswith(f.unit) else f.value
            ent_bucket[f.attribute] = val_s
            for mk, mv in f.normalized_meta.items():
                ent_bucket[mk] = mv
        self.entity_profiles = profiles
        return profiles

    def compile_subject_assertion_summary(self) -> str | None:
        """向后兼容投影：将 ACTIVE 领域事实编译为紧凑单行摘要，同步回 sessions.subject_assertion。"""
        active = self.active_facts()
        if not active:
            return None
        return "；".join(f.display_text or str(f.raw_statement or f.value) for f in active)


# ---------------- Layer M2 & M3 Models ----------------


class EventAnchor(BaseModel):
    """持久化突变/异常事件锚点（消除每轮重读磁盘 summary.json 的开销）。"""

    event_id: str = Field(default_factory=lambda: f"ev_{uuid.uuid4().hex[:8]}")
    source_turn_id: str | None = None
    source_artifact_id: str | None = None
    metric: str
    cell_key: str | None = None
    peer_cell: str | None = None
    wall_time: str | None = None
    sfn: int | None = None
    radio_slot: int | None = None
    event_frame_seq: int | None = None
    value_before: float | int | None = None
    value_after: float | int | None = None
    step_delta: float | int | None = None
    pattern: str | None = None
    significance_score: float = 0.0
    expanded_wall_time_range: tuple[str | None, str | None] | None = None


class FocusFrame(BaseModel):
    """Layer M2 当前调查计划的单调焦点帧（受防退化不变量 I1/I2 严格保护）。"""

    stage: InvestigationStage = InvestigationStage.OBSERVE
    primary_intent: PrimaryIntent = PrimaryIntent.METRIC_OBSERVE
    secondary_intents: list[PrimaryIntent] = Field(default_factory=list)
    primary_grain: DrillLevel = DrillLevel.CELL
    matched_playbook_id: str | None = None
    target_metrics: list[str] = Field(default_factory=list)
    co_focus_metrics: list[str] = Field(default_factory=list)
    target_cells: list[str] = Field(default_factory=list)
    primary_cell: str | None = None
    peer_cell: str | None = None
    wall_time_range: tuple[str | None, str | None] | None = None
    time_range_source: Literal["explicit", "event_anchor", "inherited_plan", "brush", "none"] = "none"
    slot_range: tuple[int, int] | None = None
    rb_range: tuple[int, int] | None = None
    event_anchor: EventAnchor | None = None
    known_events: list[EventAnchor] = Field(default_factory=list)

    def to_effective_scope(self, global_constraints: ScopeFilter) -> ScopeFilter:
        """将 M1 会话级全局约束（如哨兵剔除）与 M2 当前焦点帧合并为工具执行态 ScopeFilter。"""
        scope_dict = global_constraints.model_dump()
        if self.target_cells and not scope_dict.get("cell_keys"):
            scope_dict["cell_keys"] = list(self.target_cells)
        if self.wall_time_range is not None:
            scope_dict["wall_time_range"] = self.wall_time_range
        if self.slot_range is not None:
            scope_dict["slot_range"] = self.slot_range
        if self.rb_range is not None:
            scope_dict["rb_range"] = self.rb_range
        return ScopeFilter.model_validate(scope_dict)


class PlanStep(BaseModel):
    """Layer M2 调查计划中的单步诊断任务项（跨轮持久化的 Todo Ledger）。"""

    step_id: str
    stage: InvestigationStage
    title: str
    required_evidence_types: list[EvidenceType] = Field(default_factory=list)
    status: Literal["PENDING", "IN_PROGRESS", "COMPLETED", "SKIPPED_REUSED", "BLOCKED"] = "PENDING"
    produced_artifact_ids: list[str] = Field(default_factory=list)
    reused_artifact_ids: list[str] = Field(default_factory=list)
    turn_id: str | None = None
    notes: str = ""


class PersistedHypothesis(BaseModel):
    """Layer M2 跨轮持久化的因果假设检验条目（衔接 ta_anomaly.yaml 与物理背景印证）。"""

    hypothesis_id: str
    causal_graph_id: str | None = None
    title: str
    mechanism_brief: str = ""
    status: HypothesisStatus = HypothesisStatus.OPEN
    confidence_score: float = Field(default=0.0, ge=0.0, le=1.0)
    supporting_evidence: list[dict[str, Any]] = Field(default_factory=list)
    falsifying_evidence: list[dict[str, Any]] = Field(default_factory=list)
    physics_alignment_notes: list[str] = Field(default_factory=list)
    pending_checks: list[str] = Field(default_factory=list)
    engineering_next_steps: list[str] = Field(default_factory=list)
    scope_hash: str = ""
    mount_config_hash: str = ""
    is_stale: bool = False
    last_updated_turn_id: str | None = None

    @field_validator("supporting_evidence", "falsifying_evidence", mode="before")
    @classmethod
    def _clean_ev_lists(cls, v: Any) -> Any:
        return sanitize_json_value(v)


class ArtifactIndexEntry(BaseModel):
    """Layer M2 轻量级跨轮产物索引项（携带 scope_hash 与核心可引用指标摘要，实现 0-DuckDB 命中判定）。"""

    artifact_id: str
    turn_id: str
    tool_name: str
    op: str = ""
    evidence_type: EvidenceType
    grain: DrillLevel
    coverage_status: Literal["complete", "partial", "assumed_complete", "unknown"] = "complete"
    dataset_ids: list[str] = Field(default_factory=list)
    mount_config_hash: str
    scope_hash: str
    query_fingerprint: str
    semantic_fingerprint: str
    metrics_covered: list[str] = Field(default_factory=list)
    cells_covered: list[str] = Field(default_factory=list)
    wall_time_range: tuple[str | None, str | None] | None = None
    row_count: int = 0
    brief_highlights: str = ""
    key_metrics_digest: dict[str, float | int | str | None] = Field(default_factory=dict)
    summary_json_path: str
    chart_spec_path: str | None = None
    reusable: bool = True
    stale_reason: str | None = None
    created_at: str = Field(default_factory=_utc_now_iso)

    @field_validator("key_metrics_digest", mode="before")
    @classmethod
    def _clean_digest(cls, v: Any) -> Any:
        return sanitize_json_value(v)


class InvestigationPlan(BaseModel):
    """Layer M2 / M3 单个完整诊断问题的工作计划聚合根。"""

    plan_id: str = Field(default_factory=lambda: f"plan_{uuid.uuid4().hex[:10]}")
    session_id: str
    topic_signature: str = Field(
        default="",
        description="归一化话题签名（如 'taValue@1_101,2_302' 或 'feature:SPF'），用于 M3 归档计划自动匹配重激活",
    )
    problem_statement: str
    root_question: str
    status: Literal["ACTIVE", "PAUSED", "COMPLETED", "ABANDONED"] = "ACTIVE"
    focus: FocusFrame = Field(default_factory=FocusFrame)
    plan_steps: list[PlanStep] = Field(default_factory=list)
    hypothesis_ledger: list[PersistedHypothesis] = Field(default_factory=list)
    artifact_index: list[ArtifactIndexEntry] = Field(default_factory=list)
    key_conclusions: list[str] = Field(default_factory=list)
    turn_ids: list[str] = Field(default_factory=list)
    created_at_turn_id: str | None = None
    updated_at_turn_id: str | None = None
    created_at: str = Field(default_factory=_utc_now_iso)
    updated_at: str = Field(default_factory=_utc_now_iso)

    def find_reusable_artifacts(
        self,
        *,
        scope_hash: str,
        mount_config_hash: str,
        evidence_types: set[EvidenceType] | None = None,
    ) -> list[ArtifactIndexEntry]:
        """按严格作用域与挂载一致性检索可直接零重算复用的历史产物。"""
        hits: list[ArtifactIndexEntry] = []
        for entry in self.artifact_index:
            if not entry.reusable:
                continue
            if entry.mount_config_hash != mount_config_hash or entry.scope_hash != scope_hash:
                continue
            if evidence_types is not None and entry.evidence_type not in evidence_types:
                continue
            hits.append(entry)
        return hits


class SessionWorkingMemory(BaseModel):
    """单会话四层工作记忆总容器（M1 BackgroundMemory + M2 ActiveInvestigationPlan + M3 ArchivedPlans）。"""

    schema_version: str = "working_memory.v6.2"
    session_id: str
    memory_version: int = 0
    mount_config_hash: str = ""
    last_valid_turn_id: str | None = None
    background: BackgroundMemory = Field(default_factory=BackgroundMemory)
    active_plan: InvestigationPlan | None = None
    archived_plans: list[InvestigationPlan] = Field(default_factory=list)
    updated_at: str = Field(default_factory=_utc_now_iso)

    def mark_mount_drift(self, new_mount_hash: str) -> int:
        """当参算数据集增减或 role_arm 变更时，保留 M1 背景事实与计划框架，但将旧挂载产物与假设标为 stale。"""
        if not self.mount_config_hash or self.mount_config_hash == new_mount_hash:
            self.mount_config_hash = new_mount_hash
            return 0
        staled = 0
        plans = ([self.active_plan] if self.active_plan else []) + list(self.archived_plans)
        for p in plans:
            for art in p.artifact_index:
                if art.mount_config_hash != new_mount_hash and art.reusable:
                    art.reusable = False
                    art.stale_reason = f"mount_config_changed:{art.mount_config_hash}->{new_mount_hash}"
                    staled += 1
            for hyp in p.hypothesis_ledger:
                if hyp.mount_config_hash and hyp.mount_config_hash != new_mount_hash:
                    hyp.is_stale = True
        self.mount_config_hash = new_mount_hash
        return staled

    def to_legacy_inherited_context(self) -> InheritedSessionContext:
        """生成 100% 兼容 v6.1 AnalysisContext.inherited_context 的桥接视图（同时填满原空置的假设与产物索引）。"""
        ap = self.active_plan
        refuted = [
            RefutedHypothesis(
                hypothesis=f"{h.hypothesis_id}: {h.title}",
                artifact_id=str((h.falsifying_evidence[0].get("artifact_id") if h.falsifying_evidence else "") or ""),
                evidence_brief=str((h.falsifying_evidence[0].get("summary") if h.falsifying_evidence else "") or ""),
                scope_hash=h.scope_hash,
                is_stale=h.is_stale,
            )
            for h in (ap.hypothesis_ledger if ap else [])
            if h.status == HypothesisStatus.FALSIFIED
        ]
        avail_arts = [
            {
                "artifact_id": a.artifact_id,
                "evidence_type": a.evidence_type.value,
                "scope_hash": a.scope_hash,
                "highlights": a.brief_highlights[:180],
            }
            for a in (ap.artifact_index if ap else [])
            if a.reusable
        ]
        known_evs = [e.model_dump() for e in (ap.focus.known_events if ap else [])]
        return InheritedSessionContext(
            parent_analysis_id=self.last_valid_turn_id,
            root_question=ap.root_question if ap else "",
            subject_assertion=self.background.compile_subject_assertion_summary(),
            active_metrics=list(ap.focus.target_metrics) if ap else [],
            active_intent=ap.focus.primary_intent if ap else None,
            active_time_range=ap.focus.wall_time_range if ap else None,
            known_events=known_evs,
            stacked_history=[],
            inherited_conclusions=list(ap.key_conclusions[-4:]) if ap else [],
            refuted_hypotheses=refuted,
            available_artifact_index=avail_arts,
        )


# ---------------- Node 1 Structured Input Interpretation Contract ----------------


class FocusDelta(BaseModel):
    """用户输入解析出的焦点增量（注意：None 代表‘本轮未提及/保持继承’，绝不代表清空！）。"""

    proposed_stage: InvestigationStage | None = None
    target_metrics_add: list[str] = Field(default_factory=list)
    target_metrics_replace: list[str] | None = None
    target_cells: list[str] | None = None
    primary_cell: str | None = None
    peer_cell: str | None = None
    wall_time_range: tuple[str | None, str | None] | None = None
    time_range_source: Literal["explicit", "event_anchor", "inherited_plan", "brush", "none"] = "none"
    slot_range: tuple[int, int] | None = None
    rb_range: tuple[int, int] | None = None
    resolved_event_anchor: EventAnchor | None = None
    start_grain: DrillLevel | None = None


class InputInterpretationResult(BaseModel):
    """Node 1 interpret_and_update_plan（在线 LLM 解释器与离线确定性规划器共用）的标准输出契约。"""

    raw_question: str
    utterance_kind: Literal[
        "QUESTION",                 # 纯分析提问（如 T1, T2, T3）
        "DECLARATIVE_FACT",         # 纯背景事实陈述（如 T4: "101是4.9G小区，302是2.6G小区"）
        "MIXED_FACT_AND_QUESTION",  # 陈述事实同时附带新追问（如 "101是4.9G，那它的路损比302高多少？"）
        "CONTROL_ONLY",             # 纯会话控制指令（如 "把 taValue=32767 当作哨兵剔除"）
        "CLARIFICATION_REPLY",      # HITL 澄清恢复回答
    ] = "QUESTION"
    plan_action: PlanAction
    target_plan_id: str | None = Field(
        default=None,
        description="当 plan_action == INIT_OR_SWITCH_PLAN 且命中 M3 ArchivedPlans 时指向待重激活的 plan_id",
    )
    updated_problem_statement: str | None = None
    facts_to_upsert: list[DomainFact] = Field(default_factory=list)
    metric_notes_to_upsert: list[MetricDefinitionNote] = Field(default_factory=list)
    control_actions: list[dict[str, Any]] = Field(default_factory=list)
    focus_updates: FocusDelta = Field(default_factory=FocusDelta)
    delta_verification_metrics: list[str] = Field(
        default_factory=list,
        description="SUPPLEMENT_FACTS 时如需额外补查 CSV 列予以佐证的目标指标；若既有 ArtifactIndex 已覆盖则为空",
    )
    explicit_reset_dims: list[
        Literal["wall_time_range", "slot_range", "rb_range", "target_cells", "event_anchor", "all"]
    ] = Field(default_factory=list)
    candidate_intent: PrimaryIntent | None = None
    secondary_intents: list[PrimaryIntent] = Field(default_factory=list)
    dataset_bindings: dict[str, str] = Field(default_factory=dict)
    time_parse_note: str | None = None
    unparsed_time_warning: str | None = None
    needs_clarification: bool = False
    clarification_prompt: str | None = None
    clarification_options: list[dict[str, str]] = Field(default_factory=list)
    confidence: float = Field(default=1.0, ge=0.0, le=1.0)
    interpreter_source: Literal["llm", "offline_rule", "pre_redline"] = "llm"
    redline_overrides: list[str] = Field(default_factory=list)
    reasoning: str = ""
```

---

### 2.4 调查计划状态机、5 类 `PlanAction` 转移规则与 5 条防退化硬不变量

#### 2.4.1 调查计划状态与阶段单调推进图

```mermaid
stateDiagram-v2
    [*] --> OBSERVE : INIT_OR_SWITCH_PLAN (首轮摸底问题 T1)

    state "ActiveInvestigationPlan (ACTIVE)" as Active {
        OBSERVE --> LOCALIZE : NARROW_SCOPE (收窄时段/定位小区突变 T2)
        OBSERVE --> CAUSAL_DEEP_DIVE : DEEPEN_INVESTIGATION (直接追问联动成因)
        LOCALIZE --> LOCALIZE : NARROW_SCOPE (二次框选/细化子时段)
        LOCALIZE --> CAUSAL_DEEP_DIVE : DEEPEN_INVESTIGATION (锚定 SFN 151 查伴随因果 T3)
        CAUSAL_DEEP_DIVE --> CAUSAL_DEEP_DIVE : DEEPEN_INVESTIGATION (追加深挖微观 RB/数组证据)
        CAUSAL_DEEP_DIVE --> HYPOTHESIS_REFINEMENT : SUPPLEMENT_FACTS (补充 101=4.9G, 302=2.6G T4)
        HYPOTHESIS_REFINEMENT --> HYPOTHESIS_REFINEMENT : SUPPLEMENT_FACTS 或 DEEPEN_INVESTIGATION

        LOCALIZE --> OBSERVE : RESET_SCOPE (显式回到全时段/全局趋势)
        CAUSAL_DEEP_DIVE --> OBSERVE : RESET_SCOPE (显式回到全时段/全局趋势)
        HYPOTHESIS_REFINEMENT --> OBSERVE : RESET_SCOPE (显式回到全时段/全局趋势)
    }

    Active --> Archived_PAUSED : INIT_OR_SWITCH_PLAN (开启正交新话题 T5, 原计划无损冻结)
    Archived_PAUSED --> Active : INIT_OR_SWITCH_PLAN (命中归档计划锚点/签名 T6, 原焦点满血恢复)
```

#### 2.4.2 5 类 `PlanAction` 形式化状态转移矩阵

所有记忆与计划状态修改统一由 `src/srs_agent/agent/memory.py` 中的纯 Python 确定性归约函数 `apply_interpretation_to_memory(memory, interp, turn_id)` 执行，**LLM 仅输出结构化 `InputInterpretationResult` 提案，无权绕过归约器直接篡改 `FocusFrame`**：

| `PlanAction` | 触发条件与话语模式 | Layer M1 (`BackgroundMemory`) 变更 | Layer M2 (`ActiveInvestigationPlan` & `FocusFrame`) 变更 | Layer M3 (`ArchivedPlans`) 变更 | 产物复用与工具调度档位 | 典型实例 |
| --- | --- | --- | --- | --- | --- | --- |
| **`INIT_OR_SWITCH_PLAN`** | ① 会话首轮有效提问；② 显式切换至与当前计划无因果关联的正交指标族/剧本（如从局部 `taValue` 突变切换至全时段 `SPF` 审计）；③ 显式回指早期归档话题。 | 若语句附带背景事实/控制动作，照常 Upsert 至 `M1`（跨计划共享）。 | 若 `target_plan_id` 命中 `M3` 则原地恢复该计划；否则新建 `plan_id` 并按新意图初始化干净 `FocusFrame`（未指定时间则 `wall_time_range=None`，`stage=OBSERVE`）。 | 原 `ActivePlan`（若存在）置 `status="PAUSED"` 迁入 `ArchivedPlans`；重激活时从 `ArchivedPlans` 弹出目标计划。 | 新建计划走 Tier 2 `DISPATCH_TOOLS`；重激活计划直接复用其封存的 `artifact_index`。 | **T1**：`这个用户的ta变化怎么样`<br>**T5**：`先看下整份数据的SPF生效比例` |
| **`NARROW_SCOPE`** | 同一话题主线内，新增或收紧 `wall_time_range`、`slot_range`、`rb_range`、`target_cells`，或询问特定时段内的突变/小区间差异。 | 若附带事实照常 Upsert。 | `plan_id` 不变；更新对应时空过滤字段；**`stage = max(cur_stage, LOCALIZE)`**；`primary_intent` 按需从 `METRIC_OBSERVE` 升级为 `ANOMALY_DIAGNOSE` 或 `MICRO_DRILLDOWN`。 | 不变 | `scope_hash` 改变，执行局部窗口定向扫描（如 `CHANGEPOINT_SCAN`），新突变事件写入 `FocusFrame.known_events`。 | **T2**：`01:34:54～01:34:56内是否存在一个小区的ta突变...` |
| **`DEEPEN_INVESTIGATION`** | 在当前时间窗或事件锚点（如 `SFN 151` / `这次突变`）追问伴随指标、物理根因、多维拆解或微观数组下钻。 | 若附带事实照常 Upsert。 | `plan_id` 不变；若命中 `known_events`（如 `SFN 151`），锁定 `event_anchor` 并自动扩展事件前后对比窗 `[-15s, +10s]`；若未指定新时间，**100% 继承既有 `wall_time_range` 与 `event_anchor`**；**`stage = max(cur_stage, CAUSAL_DEEP_DIVE)`**。 | 不变 | 同 `scope_hash` 已有产物直接复用，仅补调深挖工具（如 `analyze_series(COUPLING)`），因果结论持久化至 `hypothesis_ledger`。 | **T3**：`Sfn 151这次突变有什么关联指标一起变化了吗...` |
| **`SUPPLEMENT_FACTS`** | 用户输入为声明式领域事实（`DECLARATIVE_FACT`）或事实附带当前结论影响追问（`MIXED_FACT_AND_QUESTION`），补充频段、天线、共站拓扑、终端状态。 | **核心写入路径**：按 `fact_key` 执行 `upsert_fact()`（含 `superseded_by` 纠错链），重算 `entity_profiles` 与 `subject_assertion` 摘要。 | `plan_id` 不变；**硬锁不变**：`wall_time_range`、`slot_range`、`event_anchor`、`target_metrics`、`target_cells`、`primary_intent` **严禁清空或降级**；若当前 `stage >= CAUSAL_DEEP_DIVE`，推进至 **`HYPOTHESIS_REFINEMENT`**。 | 不变 | **优先 Tier 0 零 DuckDB 直接复用（`REUSE_ONLY`）**，或最多 1~2 步窄窗增量核验（Tier 1 `DELTA_QUERY`），更新 `physics_alignment_notes` 后合成报告。 | **T4**：`101是4.9G小区，302是2.6G小区` |
| **`RESET_SCOPE`** | 用户显式发出全局重置指令（匹配 `全时段\|全局\|全量\|整份数据\|回到全局` 或工作台点击“重置焦点”按钮）。 | `M1` 背景知识（如 `101=4.9GHz`）**100% 保持活跃**（除非用户显式撤回事实）。 | `plan_id` 不变；仅清空 `explicit_reset_dims` 指定的局部限定（默认清空 `wall_time_range`、`slot_range`、`rb_range`、`event_anchor` 为 `None`）；`stage` 显式重置回 `OBSERVE`。 | 不变 | 若 `artifact_index` 已有全时段同 `scope_hash` 产物（如 T1 统计）则秒级复用，否则全量重算。 | `"回到全时段看下整份数据的usrRsrp分布"` |

#### 2.4.3 五条硬单调性防退化不变量（Hard Anti-Regression Invariants）

归约层在纯 Python 代码（`src/srs_agent/agent/memory.py` 与 `redlines.py`）中强制施加以下 5 条数学不变量，确保无论在线大模型偶发漏填 JSON 字段还是离线规则模式运行，都**绝对不可能重演 T4 焦点退化事故**：

1. **不变量 I1（局部焦点非空锁定不变量 / Scope Non-Null Lock）**：
   $$
   \forall a \in \{\texttt{SUPPLEMENT\_FACTS}, \texttt{DEEPEN\_INVESTIGATION}\}, \quad \text{Focus}_{\text{old}}.\tau \neq \varnothing \implies \text{Focus}_{\text{new}}.\tau \neq \varnothing
   $$
   其中 $\tau \in \{\texttt{wall\_time\_range}, \texttt{event\_anchor}, \texttt{slot\_range}, \texttt{rb\_range}, \texttt{target\_cells}\}$。`FocusDelta` 中任何值为 `None` 的字段语义严格定义为 **`NO_CHANGE`（继承原值）**。即便 LLM 在解析 T4 时返回 `wall_time_range: null`，归约器也绝不抹除 T3 的 `("01:34:41", "01:35:06")` 与 `SFN 151` 锚点。
2. **不变量 I2（诊断阶段与意图单调棘轮不变量 / Monotonic Stage & Intent Ratchet）**：
   在同一 `plan_id` 且 `plan_action != PlanAction.RESET_SCOPE` 时，阶段排名严格单调不减：
   $$
   \texttt{STAGE\_RANK}[\text{Focus}_{\text{new}}.\text{stage}] \ge \texttt{STAGE\_RANK}[\text{Focus}_{\text{old}}.\text{stage}]
   $$
   且当旧阶段处于 `CAUSAL_DEEP_DIVE` 或 `HYPOTHESIS_REFINEMENT` 时，**严禁** `primary_intent` 从 `METRIC_COUPLING` / `ANOMALY_DIAGNOSE` 倒退回 `METRIC_OBSERVE` 或 `DATA_AUDIT`。
3. **不变量 I3（离线/在线双轨同构事实捕获不变量 / Dual-Mode Declarative Fact Parity）**：
   在 `llm_client.is_live == False` 离线模式下，`offline_planner.py` 通过确定性实体属性模式（如 `<小区号>是<频段/天线>小区`）识别背景陈述，当提取到 `facts_to_upsert` 非空、无切换新指标疑问词且 `active_plan is not None` 时，100% 确定性输出 `plan_action = PlanAction.SUPPLEMENT_FACTS`，保证离线与在线轨迹完全同构。
4. **不变量 I4（挂载漂移脏标记隔离不变量 / Mount-Drift Stale Isolation）**：
   当侧边栏增删参算数据集或修改 `role_arm` 导致 `mount_config_hash` 改变时，`SessionWorkingMemory.mark_mount_drift(new_hash)` 保留 `M1` 背景事实与 `M2` 问题框架，但强制将所有旧挂载下产出的 `ArtifactIndexEntry.reusable = False` 与 `PersistedHypothesis.is_stale = True`，彻底杜绝跨数据集缓存串味。
5. **不变量 I5（合法终态原子提交不变量 / Valid-Turn Atomic Commit）**：
   `SessionWorkingMemory` **仅在轮次抵达合法业务终态**（`COMPLETED`、`COMPLETED_FACT_ONLY`、`PARTIAL_BUDGET` 或纯 `SESSION_CONTROL` / 工作台显式记忆编辑）时原子提交回 `srs_agent.sqlite`。处于 `WAITING_HITL`、`CANCELLED` 或 `FAILED` 的轮次绝不污染已提交的工作记忆。

#### 2.4.4 三档 `ArtifactIndex` 跨轮产物复用矩阵

| 复用档位与 `PlannerDecision.mode` | 严格触发条件 | DuckDB 扫描开销 | 执行动作 | 典型命中场景 |
| --- | --- | --- | --- | --- |
| **Tier 0：零重算直接复用**<br>`mode = "REUSE_ONLY"` | `plan_action == SUPPLEMENT_FACTS`，`cur_scope_hash` 与 `mount_config_hash` 未变，`artifact_index` 已持有同作用域核心证据（如 T3 的 `METRIC_COUPLING` + `SCATTER_CHART` 已含双小区 `usrRsrp` `pre_gap`），且 `delta_verification_metrics` 为空。 | **0 次 DuckDB 查询（0 ms 扫描）** | 直接通过 `ToolRuntime.load_artifact(aid)` 从本地磁盘/RAM `_cache` 加载既有 `ToolArtifact`，将计划步骤标为 `SKIPPED_REUSED`，直达 `closure_gate -> synthesize_and_verify` 重合成！ | **T4**：`101是4.9G小区，302是2.6G小区`（直接复用 T3 的 `art_t3_coup` 与 `art_t3_chart`） |
| **Tier 1：保留主证 + 定向增量补证**<br>`mode = "DELTA_QUERY"` | `plan_action in {SUPPLEMENT_FACTS, DEEPEN_INVESTIGATION}`，`cur_scope_hash` 未变且已持有锚点主产物，但新事实或追问指向尚未进入 `metrics_covered` 的 CSV 列（如 `delta_verification_metrics = ["usrRsrp", "srsPathLoss"]`）。 | **仅 1~2 次局部窄窗原子查询**（绝不重跑全表扫描或变点检测） | 复用既有主产物 `reused_artifact_ids`，仅在锁定的局部 `FocusFrame` 窗口（如 `01:34:41~01:35:06`）内补调 1 个定向工具，合并新旧产物进入合成。 | 用户补充 `"101天线挂高比302高20米，看下垂直波束列有差异吗"` → 复用 `art_t3_coup` + 窄窗补查波束列 |
| **Tier 2：新作用域标准调度**<br>`mode = "DISPATCH_TOOLS"` | `plan_action in {INIT_OR_SWITCH_PLAN, NARROW_SCOPE, RESET_SCOPE}` 产生全新 `scope_hash`，或 `SESSION_CONTROL` 修改了 `exclude_values` / `role_arm`。 | 常规 Playbook / Planner 多步原子查询 | 按焦点 Playbook 与 Planner 决策采集完整证据链，并将新生成的 `ToolArtifact` 摘要注册入 `ActiveInvestigationPlan.artifact_index`。 | **T1**（全时段摸底）、**T2**（`01:34:54~56` 变点定位）、**T3**（首次 `SFN 151` 全表伴随扫描）、**T5**（全时段 SPF 审计） |

> [!IMPORTANT]
> **v6.2 落盘架构决策锁定（Tier-1 `REUSE_PLUS_DELTA` 与跨计划关联 `CROSS_PLAN_CORRELATE`）**：
> 1. **Tier-1 `REUSE_PLUS_DELTA`（代码态对应 `PlannerDecision.mode == "DELTA_QUERY"`，工作台步骤条兼容 `REUSE_PLUS_DELTA | DELTA_QUERY`）**：当 `plan_action == PlanAction.SUPPLEMENT_FACTS`（例如补充 `101=4.9G, 302=2.6G` 频段背景）时，`harness_planner` 先从 `active_plan.artifact_index` 零重算加载既有同作用域主产物（如 T3 的 `METRIC_COUPLING` 与 `SCATTER_CHART`），再调用 `compute_uncovered_verification_metrics()` 比对 `ArtifactIndexEntry.covered_metrics` 与物理佐证指标（如 `["usrRsrp", "srsMaxTmDelay"]`）：若既有产物尚未覆盖对应物理汇总列且数据集中存在该列，则在锁定的 `FocusFrame` 局部窗口内**仅派发 1 次定向 `compute_stats(SUMMARY)` 增量补证查询**并与复用产物合并进入合成；若已全部覆盖，则自动退化为 **0-DuckDB 的 Tier-0 `REUSE_ONLY`** 快速路径。
> 2. **跨调查计划关联（`PlanAction.CROSS_PLAN_CORRELATE` & `InvestigationPlan.linked_plan_ids`）**：在原有 5 类 `PlanAction` 基础上正式锁定第 6 类转移 `CROSS_PLAN_CORRELATE`。当工程师要求将当前主线（如 SPF 生效审计）与 `M3 ArchivedPlans` 中的历史主线（如 `SFN 151` TA 突变）联合复盘时，归约器通过 `linked_plan_ids` 建立跨计划指针而不破坏各自独立封存的 `FocusFrame`；`ContextAssembler` 与 `harness_planner` 同时注入活跃计划与关联归档计划的 `conclusion_digest` 及可复用 `ToolArtifact`，由 `synthesize_and_verify` 在统一零幻觉核验护栏下输出跨主线联合因果报告。

---

### 2.5 双 SQLite 物理隔离、精确 DDL 与平滑迁移方案

#### 2.5.1 为什么物理分离 `srs_agent.sqlite` 与 `langgraph_checkpoints.sqlite`？

结合 `src/srs_agent/config.py:72-73`（`AppSettings.sqlite_path` 指向 `workspace_storage/srs_agent.sqlite`）与 `src/srs_agent/data/metadata_db.py:34-44` 的 Windows WAL 短连接设计，v6.2 采用 **双 SQLite 物理隔离 + 单轮独立 `thread_id = "{session_id}:{analysis_id}"`** 架构：

```mermaid
flowchart LR
    subgraph WS["workspace_storage/ (AppSettings.workspace_dir)"]
        direction TB
        BIZ[("1. srs_agent.sqlite (AppSettings.sqlite_path · MetadataDB) - 业务真值库: datasets / sessions / session_facts / investigation_plans / analysis_turns / turn_metrics")]
        CKPT[("2. langgraph_checkpoints.sqlite (AppSettings.checkpoint_sqlite_path · SqliteSaver) - 图执行检查点库: thread_id = session_id:analysis_id")]
    end

    UI["Workbench REST API (GET/PATCH /memory, GET /turns, /drilldown)"] -->|"WAL 短连接毫秒级直读直改 (0 锁竞争)"| BIZ
    LG["LangGraph 5-Node StateGraph Runtime"] -->|"Turn 启动 O(1) Hydrate / 合法终态 Atomic Commit"| BIZ
    LG <-->|"Superstep 状态保存 / interrupt() 冻结 / Command(resume=...) 唤醒"| CKPT
```

1. **根治 Windows 文件锁争抢（Zero `database is locked`）**：`SqliteSaver` 在流式执行期间长持连接高频写 `checkpoint_writes`，而前端工作台在流式接收期间并发请求 `/memory`、`/turns` 与 `/drilldown`。物理拆分为 `srs_agent.sqlite` 与 `langgraph_checkpoints.sqlite`（均开启 `PRAGMA journal_mode=WAL; PRAGMA synchronous=NORMAL; PRAGMA busy_timeout=30000;`）实现业务读写与图检查点写入零锁隔离。
2. **杜绝单会话 `thread_id` 二次方膨胀与脏轮次污染**：若 20 轮对话共用一个 LangGraph `thread_id`，不仅检查点 Blob 呈 $O(N^2)$ 膨胀，且一旦某轮中途 `CANCELLED` 或 `FAILED`，残留半截消息会毒化后续轮次；同时用户在两轮之间通过 UI 手动修改背景事实也无法反映进冻结的二进制 Blob。采用 **`thread_id = f"{session_id}:{analysis_id}"` + `MetadataDB` 跨轮 `SessionWorkingMemory` 注水/原子提交**，天然实现取消/异常完全隔离、UI 外部编辑下一轮即刻生效、以及超过 `log_retention_days`（默认 14 天，`config.py:50`）的历史非挂起检查点安全定期清理。

#### 2.5.2 `src/srs_agent/data/metadata_db.py` 新增关系表 DDL 与幂等列迁移

采用 **“规范化明细表（支撑 UI 单条事实 CRUD 与跨会话 SQL 审计）+ `sessions.working_memory_json` 聚合快照（支撑 Turn 启动单行 $O(1)$ 反序列化）”** 同事务双写设计：

```sql
-- 1. Layer M1 会话领域背景事实明细表 (session_facts)
CREATE TABLE IF NOT EXISTS session_facts (
    session_id TEXT NOT NULL,
    fact_id TEXT NOT NULL,
    fact_key TEXT NOT NULL,                  -- 规范化唯一属性键，如 'cell:1_101:band'
    category TEXT NOT NULL DEFAULT 'ENTITY_PROFILE',
    entity_type TEXT NOT NULL DEFAULT 'cell',
    entity_id TEXT NOT NULL DEFAULT 'global',
    attribute TEXT NOT NULL,
    value_json TEXT NOT NULL,                -- safe_json_dumps 序列化值
    unit TEXT DEFAULT '',
    display_text TEXT DEFAULT '',
    normalized_meta_json TEXT DEFAULT '{}',  -- 如 '{"freq_ghz": 4.9, "nr_band": "n79"}'
    raw_statement TEXT DEFAULT '',
    physical_implication TEXT DEFAULT '',
    source TEXT DEFAULT 'USER_DIALOG',
    source_turn_id TEXT,
    confirmed_turn_ids_json TEXT DEFAULT '[]',
    status TEXT NOT NULL DEFAULT 'ACTIVE',   -- 'ACTIVE' | 'SUPERSEDED' | 'RETRACTED'
    superseded_by TEXT,                      -- 指向替换本条目的新 fact_id
    confidence REAL DEFAULT 1.0,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    PRIMARY KEY (session_id, fact_id),
    FOREIGN KEY (session_id) REFERENCES sessions(session_id) ON DELETE CASCADE
);

CREATE INDEX IF NOT EXISTS idx_session_facts_lookup
    ON session_facts(session_id, status, fact_key);

-- 2. Layer M2 & M3 持久化调查计划表 (investigation_plans)
CREATE TABLE IF NOT EXISTS investigation_plans (
    plan_id TEXT PRIMARY KEY,
    session_id TEXT NOT NULL,
    topic_signature TEXT DEFAULT '',         -- 如 'taValue@1_101,2_302'
    problem_statement TEXT NOT NULL,
    root_question TEXT NOT NULL,
    status TEXT NOT NULL DEFAULT 'ACTIVE',   -- 'ACTIVE' | 'PAUSED' | 'COMPLETED' | 'ABANDONED'
    stage TEXT NOT NULL DEFAULT 'OBSERVE',   -- 'OBSERVE' | 'LOCALIZE' | 'CAUSAL_DEEP_DIVE' | 'HYPOTHESIS_REFINEMENT'
    primary_intent TEXT NOT NULL,
    focus_frame_json TEXT NOT NULL DEFAULT '{}',
    plan_steps_json TEXT NOT NULL DEFAULT '[]',
    hypothesis_ledger_json TEXT NOT NULL DEFAULT '[]',
    artifact_index_json TEXT NOT NULL DEFAULT '[]',
    key_conclusions_json TEXT NOT NULL DEFAULT '[]',
    turn_ids_json TEXT NOT NULL DEFAULT '[]',
    created_at_turn_id TEXT,
    updated_at_turn_id TEXT,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    FOREIGN KEY (session_id) REFERENCES sessions(session_id) ON DELETE CASCADE
);

CREATE INDEX IF NOT EXISTS idx_investigation_plans_session
    ON investigation_plans(session_id, status, updated_at DESC);
```

既有三张核心表（`sessions`、`analysis_turns`、`turn_metrics`）沿用 `metadata_db.py:154-156` 的 `PRAGMA table_info` 模式执行 **零破坏幂等列迁移**，并新增有效轮次过滤与启动僵尸轮次自愈方法：

```python
VALID_MEMORY_TURN_STATUSES: tuple[str, ...] = (
    "COMPLETED",
    "COMPLETED_FACT_ONLY",
    "PARTIAL_BUDGET",
)


def _migrate_v62_columns(con: sqlite3.Connection) -> None:
    """在 MetadataDB._init_schema() 尾部调用的幂等列迁移，100% 兼容存量 v6.0/v6.1 srs_agent.sqlite。"""
    table_migrations: dict[str, list[tuple[str, str]]] = {
        "sessions": [
            ("working_memory_json", "TEXT DEFAULT '{}'"),
            ("active_plan_id", "TEXT DEFAULT NULL"),
            ("memory_version", "INTEGER DEFAULT 0"),
        ],
        "analysis_turns": [
            ("plan_id", "TEXT DEFAULT NULL"),
            ("plan_action", "TEXT DEFAULT ''"),
            ("memory_version_after", "INTEGER DEFAULT 0"),
            ("reused_artifact_ids_json", "TEXT DEFAULT '[]'"),
            ("causal_context_json", "TEXT DEFAULT '{}'"),
        ],
        "turn_metrics": [
            ("plan_id", "TEXT DEFAULT ''"),
            ("plan_action", "TEXT DEFAULT ''"),
            ("reused_artifact_cnt", "INTEGER DEFAULT 0"),
            ("gate_loopbacks", "INTEGER DEFAULT 0"),
            ("verifier_repairs", "INTEGER DEFAULT 0"),
            ("llm_calls", "INTEGER DEFAULT 0"),
            ("llm_tokens_in", "INTEGER DEFAULT 0"),
            ("llm_tokens_out", "INTEGER DEFAULT 0"),
            ("turn_status", "TEXT DEFAULT 'COMPLETED'"),
        ],
    }
    for table, additions in table_migrations.items():
        existing_cols = {r["name"] for r in con.execute(f"PRAGMA table_info({table})").fetchall()}
        for col_name, col_ddl in additions:
            if col_name not in existing_cols:
                con.execute(f"ALTER TABLE {table} ADD COLUMN {col_name} {col_ddl}")
```

- **有效轮次过滤 `MetadataDB.list_valid_turns(session_id)`**：仅检索 `status IN ('COMPLETED', 'COMPLETED_FACT_ONLY', 'PARTIAL_BUDGET')` 的历史轮次，彻底跳过 `RUNNING / WAITING_HITL / CANCELLED / FAILED` 脏轮次；原有 `list_turns(session_id)` 保持返回全量轮次供工作台对话流展示气泡。
- **存量 v6.1 会话惰性迁移（Lazy Backfill）**：当 `load_working_memory(session_id)` 遇到 `memory_version == 0` 且存在历史轮次的旧会话时，自动从 `sessions.subject_assertion`、`sessions.active_scope_json` 与 `list_valid_turns(session_id)` 一次性构建 `SessionWorkingMemory` 并提交固化为 `memory_version = 1`。

---

### 2.6 端到端六轮状态演进全景推演（T1 → T2 → T3 → T4 → T5 → T6）

设诊断会话 `session_id = "sess_ta_demo01"` 挂载单份外场拉网 L1 SRS 数据集 `ds_drive_01`（`scs_khz = 30`，覆盖墙钟 `01:30:00 ~ 01:38:00`，含双小区 `1_101` 与 `2_302`，`mount_config_hash = "9c4e1b20a8f3"`）：

#### Turn 1（`ana_t1`）：全局基线摸底
- **用户输入**：`这个用户的ta变化怎么样`
- **Node 1 解析**：`utterance_kind = "QUESTION"`，`plan_action = "INIT_OR_SWITCH_PLAN"`，`candidate_intent = "METRIC_OBSERVE"`。创建 `plan_ta_01`，`focus.stage = "OBSERVE"`，`target_metrics = ["taValue"]`，`wall_time_range = null`。
- **工具与落盘**：执行 `metric_observe_v1` 产出 `art_t1_stats`、`art_t1_prof`、`art_t1_scat`（全时段 `scope_hash = "sc_full_81a2"`）写入 `artifact_index`；`memory_version` 升至 `1`。

#### Turn 2（`ana_t2`）：局部时间窗定界与跨小区非对称突变检测
- **用户输入**：`01:34:54～01:34:56内是否存在一个小区的ta突变，另外一个小区没有的现象，是怎么变化的`
- **Node 1 解析**：`plan_action = "NARROW_SCOPE"`，延续 `plan_ta_01`，`focus.stage` 推进至 `"LOCALIZE"`，`primary_intent = "ANOMALY_DIAGNOSE"`，`wall_time_range = ["01:34:54", "01:34:56"]`（`time_range_source = "explicit"`）。RL-5 硬红线确保单数据集双小区对比绝不误触跨数据集 `AB_COMPARISON` 挂起。
- **工具与落盘**：`CHANGEPOINT_SCAN`（`art_t2_cp`）检出 `1_101` 于 `01:34:56.000`（`SFN 151`, `radio_slot = 3024`）发生 `taValue` `18 -> 74` 持续阶跃跳变，同帧期 `2_302` 稳定在 `18` 未突变。该突变作为结构化 `EventAnchor(event_id="ev_sfn151_101", sfn=151, expanded_wall_time_range=["01:34:41", "01:35:06"])` 持久化写入 `focus.known_events`；`memory_version` 升至 `2`。

#### Turn 3（`ana_t3`）：锚定 `SFN 151` 因果深挖与假设账本持久化
- **用户输入**：`Sfn 151这次突变有什么关联指标一起变化了吗能说明什么问题`
- **Node 1 解析**：`plan_action = "DEEPEN_INVESTIGATION"`，直接从内存 `focus.known_events` 命中 `sfn == 151`（0 磁盘 JSON 重读），锁定 `focus.event_anchor = ev_sfn151_101`，自动采用事件前后对比窗 `["01:34:41", "01:35:06"]`（`scope_hash = "sc_ev151_41_06_f91d"`），`focus.stage` 推进至 `"CAUSAL_DEEP_DIVE"`，`primary_intent = "METRIC_COUPLING"`。
- **工具与落盘**：执行 Round-1 + Round-2 全表伴随扫描（`art_t3_coup`）与多面板同步因果图（`art_t3_chart`），驱动 `ta_anomaly.yaml` 评估并将 `H1_LINK_BUDGET_THRESHOLD_COLLAPSE`（`CONFIRMED`, `confidence_score=0.88`, `pre_gap=-6.2 dB`, 门限 `-114.5 dBm`, 领先 `6` 帧）、`H3`（`PLAUSIBLE`）、`H4/H5/H6`（`FALSIFIED`）全量写入 `active_plan.hypothesis_ledger`；`memory_version` 升至 `3`。

#### Turn 4（`ana_t4`，核心防退化闭环轮）：声明式频段背景补充与 0-DuckDB 物理收敛
- **用户输入**：`101是4.9G小区，302是2.6G小区`
- **Node 1 输出 `InputInterpretationResult` 快照**：
```json
{
  "raw_question": "101是4.9G小区，302是2.6G小区",
  "utterance_kind": "DECLARATIVE_FACT",
  "plan_action": "SUPPLEMENT_FACTS",
  "target_plan_id": null,
  "updated_problem_statement": "结合 1_101 (4.9GHz) 与 2_302 (2.6GHz) 双频传播损耗特性，复核 SFN 151 处 1_101 taValue 18->74 单边突变的链路预算门限坍塌根因",
  "facts_to_upsert": [
    {
      "fact_id": "fact_101_band",
      "fact_key": "cell:1_101:band",
      "category": "ENTITY_PROFILE",
      "entity_type": "cell",
      "entity_id": "1_101",
      "attribute": "band",
      "value": "4.9GHz",
      "display_text": "101=4.9GHz",
      "normalized_meta": {"freq_ghz": 4.9, "nr_band": "n79", "band_tier": "high_freq"},
      "raw_statement": "101是4.9G小区",
      "physical_implication": "4.9GHz 高频载波自由空间与穿透路损较 2.6GHz 高约 5.5 dB",
      "source": "USER_DIALOG",
      "source_turn_id": "ana_t4"
    },
    {
      "fact_id": "fact_302_band",
      "fact_key": "cell:2_302:band",
      "category": "ENTITY_PROFILE",
      "entity_type": "cell",
      "entity_id": "2_302",
      "attribute": "band",
      "value": "2.6GHz",
      "display_text": "302=2.6GHz",
      "normalized_meta": {"freq_ghz": 2.6, "nr_band": "n41", "band_tier": "mid_freq"},
      "raw_statement": "302是2.6G小区",
      "physical_implication": "2.6GHz 中频载波具备更优边缘链路预算余量",
      "source": "USER_DIALOG",
      "source_turn_id": "ana_t4"
    }
  ],
  "focus_updates": {},
  "delta_verification_metrics": [],
  "explicit_reset_dims": [],
  "candidate_intent": null,
  "needs_clarification": false,
  "confidence": 0.98,
  "interpreter_source": "llm"
}
```
- **状态归约、Tier 0 零重算复用与 Turn 4 提交后 `SessionWorkingMemory` 快照**：
  1. `M1` 写入两条频段事实并编译 `entity_profiles`，同步更新 `sessions.subject_assertion = "101=4.9GHz；302=2.6GHz"`；
  2. **不变量 I1 & I2 硬锁生效**：`focus.wall_time_range = ["01:34:41", "01:35:06"]`、`focus.event_anchor (SFN 151)` 与 `focus.primary_intent = "METRIC_COUPLING"` **100% 锁定不丢失**，`focus.stage` 单调推进至 `"HYPOTHESIS_REFINEMENT"`；
  3. **Tier 0 `REUSE_ONLY` 命中**：`cur_scope_hash` 仍为 `"sc_ev151_41_06_f91d"`，`harness_planner` 直接复用 `art_t3_coup` 与 `art_t3_chart`（**0 次 DuckDB 查询**），Node 5 融合 `4.9G vs 2.6G` 频段路损物理先验与 `{{claim:id}}` 实测证据（`pre_gap = -6.2 dB`）将 `H1` 置信度提升至 `0.96`，`verifier.py` 精准豁免 `101小区 / 4.9G / 2.6G` 一次核验通过：

```json
{
  "schema_version": "working_memory.v6.2",
  "session_id": "sess_ta_demo01",
  "memory_version": 4,
  "mount_config_hash": "9c4e1b20a8f3",
  "last_valid_turn_id": "ana_t4",
  "background": {
    "domain_facts": [
      {
        "fact_id": "fact_101_band",
        "fact_key": "cell:1_101:band",
        "category": "ENTITY_PROFILE",
        "entity_type": "cell",
        "entity_id": "1_101",
        "attribute": "band",
        "value": "4.9GHz",
        "unit": "",
        "display_text": "101=4.9GHz",
        "normalized_meta": {"freq_ghz": 4.9, "nr_band": "n79", "band_tier": "high_freq"},
        "raw_statement": "101是4.9G小区",
        "physical_implication": "4.9GHz 高频载波自由空间与穿透路损较 2.6GHz 高约 5.5 dB",
        "source": "USER_DIALOG",
        "source_turn_id": "ana_t4",
        "confirmed_turn_ids": ["ana_t4"],
        "status": "ACTIVE",
        "superseded_by": null
      },
      {
        "fact_id": "fact_302_band",
        "fact_key": "cell:2_302:band",
        "category": "ENTITY_PROFILE",
        "entity_type": "cell",
        "entity_id": "2_302",
        "attribute": "band",
        "value": "2.6GHz",
        "unit": "",
        "display_text": "302=2.6GHz",
        "normalized_meta": {"freq_ghz": 2.6, "nr_band": "n41", "band_tier": "mid_freq"},
        "raw_statement": "302是2.6G小区",
        "physical_implication": "2.6GHz 中频载波具备更优边缘链路预算余量",
        "source": "USER_DIALOG",
        "source_turn_id": "ana_t4",
        "confirmed_turn_ids": ["ana_t4"],
        "status": "ACTIVE",
        "superseded_by": null
      }
    ],
    "metric_definitions": [],
    "entity_profiles": {
      "cell": {
        "1_101": {"band": "4.9GHz", "freq_ghz": 4.9, "nr_band": "n79", "band_tier": "high_freq"},
        "2_302": {"band": "2.6GHz", "freq_ghz": 2.6, "nr_band": "n41", "band_tier": "mid_freq"}
      }
    },
    "scope_constraints": {"cell_keys": [], "wall_time_range": null, "exclude_values": {}}
  },
  "active_plan": {
    "plan_id": "plan_ta_01",
    "session_id": "sess_ta_demo01",
    "topic_signature": "taValue@1_101,2_302",
    "problem_statement": "结合 1_101 (4.9GHz) 与 2_302 (2.6GHz) 双频传播损耗特性，复核 SFN 151 处 1_101 taValue 18->74 单边突变的链路预算门限坍塌根因",
    "root_question": "这个用户的ta变化怎么样",
    "status": "ACTIVE",
    "focus": {
      "stage": "HYPOTHESIS_REFINEMENT",
      "primary_intent": "METRIC_COUPLING",
      "primary_grain": "resource",
      "matched_playbook_id": "metric_coupling_v1",
      "target_metrics": ["taValue"],
      "co_focus_metrics": ["usrRsrp", "preSinr", "cheReliaRho", "srsUeNiDb"],
      "target_cells": ["1_101", "2_302"],
      "primary_cell": "1_101",
      "peer_cell": "2_302",
      "wall_time_range": ["01:34:41", "01:35:06"],
      "time_range_source": "event_anchor",
      "event_anchor": {
        "event_id": "ev_sfn151_101",
        "source_turn_id": "ana_t2",
        "source_artifact_id": "art_t2_cp",
        "metric": "taValue",
        "cell_key": "1_101",
        "peer_cell": "2_302",
        "wall_time": "01:34:56.000",
        "sfn": 151,
        "radio_slot": 3024,
        "event_frame_seq": 412,
        "value_before": 18,
        "value_after": 74,
        "step_delta": 56,
        "expanded_wall_time_range": ["01:34:41", "01:35:06"]
      }
    },
    "plan_steps": [
      {"step_id": "s1_global_observe", "stage": "OBSERVE", "title": "全时段 taValue 统计摘要与波形轮廓摸底", "status": "COMPLETED", "turn_id": "ana_t1"},
      {"step_id": "s2_localize_jump", "stage": "LOCALIZE", "title": "01:34:54~01:34:56 双小区突变定界与同帧对比", "status": "COMPLETED", "turn_id": "ana_t2"},
      {"step_id": "s3_causal_scan", "stage": "CAUSAL_DEEP_DIVE", "title": "SFN 151 事件前后全表伴随扫描与 6 大假设检验", "status": "COMPLETED", "turn_id": "ana_t3"},
      {"step_id": "s4_rf_band_refinement", "stage": "HYPOTHESIS_REFINEMENT", "title": "融合 4.9GHz/2.6GHz 频段路损物理先验重评假设账本", "required_evidence_types": ["metric_coupling", "scatter_chart"], "status": "SKIPPED_REUSED", "reused_artifact_ids": ["art_t3_coup", "art_t3_chart"], "turn_id": "ana_t4"}
    ],
    "hypothesis_ledger": [
      {
        "hypothesis_id": "H1_LINK_BUDGET_THRESHOLD_COLLAPSE",
        "causal_graph_id": "ta_anomaly_causal_graph",
        "title": "双频/同射频拉远链路预算门限触发坍塌",
        "status": "CONFIRMED",
        "confidence_score": 0.96,
        "physics_alignment_notes": [
          "1_101 为 4.9GHz 高频段，较 2_302 的 2.6GHz 中频段存在约 5.5 dB 自由空间路损劣势，与事件前实测 usrRsrp 基线缺口 pre_gap=-6.2 dB 高度吻合",
          "拉远同向衰落中 4.9GHz 小区 1_101 提前 6 帧跌破 -114.5 dBm 首径检测门限引发 taValue 18->74 跳变，2.6GHz 小区 2_302 仍高于门限保持平稳"
        ],
        "pending_checks": [],
        "scope_hash": "sc_ev151_41_06_f91d",
        "mount_config_hash": "9c4e1b20a8f3",
        "last_updated_turn_id": "ana_t4"
      }
    ],
    "turn_ids": ["ana_t1", "ana_t2", "ana_t3", "ana_t4"]
  },
  "archived_plans": []
}
```

#### Turn 5（`ana_t5`）：正交话题切换、旧计划无损归档与 M1 背景跨计划赋能
- **用户输入**：`先看下整份数据的SPF特性生效比例和未生效原因`
- **状态流转**：识别出正交主题 `FEATURE_AUDIT`（`codeUsrSpfFlag`）+ `"整份数据"` → `plan_action = "INIT_OR_SWITCH_PLAN"`。原 `plan_ta_01` 置 `status = "PAUSED"` 移入 `archived_plans[0]`（其 `SFN 151` 焦点完好封存）；新建 `plan_spf_02`（`focus.stage = "OBSERVE"`, `wall_time_range = null`，绝不被 `25s` 局部窗污染！）；同时 `M1` 中的 `1_101=4.9GHz, 2_302=2.6GHz` 继续跨计划生效，赋能全时段 SPF 差异归因。

#### Turn 6（`ana_t6`）：自动重激活归档计划 + 背景事实链式纠偏
- **用户输入**：`回到刚才SFN 151那个TA突变，更正一下302是2.1G小区，重新评估下结论`
- **状态流转**：
  1. **M1 链式纠偏**：`fact_key = "cell:2_302:band"` 检出值从 `"2.6GHz"` 变为 `"2.1GHz"`，旧事实 `fact_302_band` 自动打标 `status = "SUPERSEDED", superseded_by = "fact_302_band_v2"`，新事实 `"2.1GHz"` 置为 `ACTIVE`，`entity_profiles["cell"]["2_302"]["band"]` 即刻更新为 `"2.1GHz"`；
  2. **M3 → M2 自动重激活**：`SFN 151` + `TA突变` 精确命中 `archived_plans[0]`（`plan_ta_01`），系统输出 `plan_action = "INIT_OR_SWITCH_PLAN", target_plan_id = "plan_ta_01"`，将 `plan_spf_02` 暂存归档，把 `plan_ta_01` 连同 `["01:34:41", "01:35:06"]` 窗口与 `art_t3_coup` 满血唤醒回 `active_plan`，0-DuckDB 重算直接基于 `4.9GHz vs 2.1GHz`（理论自由空间路损差约 `7.4 dB`）输出更新后的物理复核报告！

---

## 第 3 章 LangGraph `StateGraph`、Code-Agent Harness 内核、确定性红线与零幻觉自修复 Oracle

### 3.1 五节点有状态环图拓扑（含 3 条受控自环与原生 HITL 挂起恢复）

v6.2 将原 `src/srs_agent/agent/graph.py`（3,518 行单向过程代码）重构为基于官方 `langgraph.graph.StateGraph` 的 **5 节点有状态环图**，内置 **工具迭代环（Loop 1）**、**门禁补证回环（Loop 2）**、**核验自修复环（Loop 3）** 以及 **原生 `interrupt() / Command(resume=...)` 持久化挂起链**：

```mermaid
stateDiagram-v2
    [*] --> interpret_and_update_plan

    state "Node 1: interpret_and_update_plan (前置红线 + LLM解释器/离线规划器 + 更新M1/M2/M3 + 后置防退化锁)" as interpret_and_update_plan
    state "Node 2: harness_planner (4段式ContextAssembler + ArtifactIndex三档复用 + 原生interrupt挂起)" as harness_planner
    state "LangGraph interrupt() 挂起态 (langgraph_checkpoints.sqlite 冻结 + status=WAITING_HITL)" as hitl_suspended
    state "Node 3: execute_tools (前置window_slots变焦判重 + RAM缓存记账 + DuckDB强中断 + 假设账本写回)" as execute_tools
    state "Node 4: closure_gate (0-LLM 五维验收 Oracle: PASS / LOOPBACK_TO_PLANNER / BUDGET_FREEZE)" as closure_gate
    state "Node 5: synthesize_and_verify (全意图受控claim双层合成 + RF频段/事实复合豁免 + <=2轮自修复)" as synthesize_and_verify

    interpret_and_update_plan --> synthesize_and_verify : Fast-Path 纯 SESSION_CONTROL 或硬超域 OOS
    interpret_and_update_plan --> harness_planner : 常规诊断 / 追问下钻 / SUPPLEMENT_FACTS

    harness_planner --> hitl_suspended : REQUEST_HITL 调用 interrupt(hitl_payload)
    hitl_suspended --> harness_planner : Command(resume=payload) 通过 mount_config_hash 防漂移校验

    harness_planner --> execute_tools : Loop 1 (DELTA_QUERY 或 DISPATCH_TOOLS)
    execute_tools --> harness_planner : 写回 ArtifactRef + HypothesisLedger + 保结构折叠消息

    harness_planner --> closure_gate : REUSE_ONLY (含 T4 零重算直通) 或 FINISH

    closure_gate --> harness_planner : Loop 2 (LOOPBACK_TO_PLANNER 补齐缺失证据且预算充足)
    closure_gate --> synthesize_and_verify : PASS (GOALS_VERIFIED) 或 BUDGET_FREEZE (激活 PARTIAL_BUDGET)

    synthesize_and_verify --> synthesize_and_verify : Loop 3 (VERIFY_REPAIR 检出裸数字/失配标签且 repair_attempts < 2)
    synthesize_and_verify --> [*] : 核验通过或满 2 次自修复确定性双层模板保底原子落盘
```

---

### 3.2 `AgentGraphState` 类型契约与保结构 Reducers（`src/srs_agent/agent/state.py`）

> [!IMPORTANT]
> **检查点零膨胀铁律（Zero-Bloat Checkpoint Rule）**：`SqliteSaver` 在每个 Superstep 完成后序列化 `AgentGraphState`。因此状态图中**严禁存入完整 `ToolArtifact`（含大体积 `summary_dict` / `sample_rows`）或 `ChartSpec` 序列点阵**，仅存放单条 `< 600 bytes` 的轻量指针 `ArtifactRef` 与 `SessionWorkingMemory` 摘要；Node 5 合成时再经 `ToolRuntime.load_artifact(artifact_id)` 从本地 `workspace_storage/artifacts/art_xxx/summary.json`（或进程内 `_cache`）按需加载 `claimable_metrics`。

```python
"""src/srs_agent/agent/state.py — LangGraph 状态契约与确定性保结构 Reducers（v6.2）。"""

from __future__ import annotations

from typing import Annotated, Any, Literal, TypedDict

from pydantic import BaseModel, Field

from srs_agent.schemas import (
    ArtifactRef,
    DrillLevel,
    EvidenceType,
    ScopeFilter,
)


class PlannedToolCall(BaseModel):
    """harness_planner 派发的单步工具调用指令（严格限定在 Layer 2 的 6+1 正交原子工具集内）。"""

    call_id: str
    tool_name: Literal[
        "inspect_schema",
        "compute_stats",
        "analyze_series",
        "render_chart",
        "explain_result",
        "run_safe_sql",
        "search_knowledge",
        "joint_ambr_analysis",
    ]
    op: str = ""
    dataset_ids: list[str] = Field(default_factory=list)
    metrics: list[str] = Field(default_factory=list)
    drill_level: DrillLevel = DrillLevel.CELL
    scope_override: ScopeFilter | None = None
    extra_params: dict[str, Any] = Field(default_factory=dict)
    expected_evidence: EvidenceType
    rationale: str = ""


class PlannerDecision(BaseModel):
    """Node 2 harness_planner 的五态结构化调度决策（与第 2 章三档复用矩阵及第 4 章 SSE 严格对齐）。"""

    mode: Literal[
        "REUSE_ONLY",       # Tier 0: 0-DuckDB 跨轮产物直接复用（直通 closure_gate）
        "DELTA_QUERY",      # Tier 1: 复用既有锚点主产物 + 派发 1~2 个窄窗增量补证工具
        "DISPATCH_TOOLS",   # Tier 2: 常规 Playbook / 自适应工具批量或顺序派发
        "REQUEST_HITL",     # 触发 LangGraph 原生 interrupt() 挂起请求用户澄清
        "FINISH",           # 本轮工具采集已齐备，进入 closure_gate 验收
    ]
    reused_artifact_ids: list[str] = Field(default_factory=list)
    tool_calls: list[PlannedToolCall] = Field(default_factory=list)
    hitl_prompt: str | None = None
    hitl_options: list[dict[str, str]] = Field(default_factory=list)
    reasoning_brief: str = ""
    ui_step_label: str = ""


class GateOutcome(BaseModel):
    """Node 4 closure_gate 的三态环路验收输出（同时在 gate.py 保留旧 GateDecision 兼容既有单测）。"""

    verdict: Literal["PASS", "LOOPBACK_TO_PLANNER", "BUDGET_FREEZE"]
    stop_reason: str
    missing_evidence: list[str] = Field(default_factory=list)
    missing_causal_checks: list[str] = Field(default_factory=list)
    rejection_reasons: list[str] = Field(default_factory=list)
    remediation_hint: str = ""


class VerifierDiagnostic(BaseModel):
    """verifier.py 生成的细粒度可修复错误诊断项（直接注入 Node 5 Verify-Repair 自修复 Prompt）。"""

    target_field: Literal["report_markdown", "chat_summary", "claims"]
    error_kind: Literal[
        "UNDEFINED_CLAIM_TAG",
        "UNVERIFIED_BARE_NUMBER",
        "CLAIM_VALUE_OR_SIGN_MISMATCH",
        "PARTIAL_COVERAGE_RATIO_BAN",
        "FORBIDDEN_ARABIC_SECTION_NUMBER",
        "CHAT_SUMMARY_CONSTRAINT_VIOLATION",
    ]
    offending_token: str
    context_snippet: str
    candidate_claims: list[str] = Field(default_factory=list)
    fix_instruction: str


# ---------------- Structure-Preserving Reducers ----------------


def fold_and_append_messages(
    existing: list[dict[str, Any]] | None,
    new_items: list[dict[str, Any]] | None,
) -> list[dict[str, Any]]:
    """保结构消息追加与原地折叠 Reducer：
    1. 严禁删减或拆散 assistant(tool_calls) 与对应 tool(tool_call_id) 消息配对，根绝 vLLM/SGLang HTTP 400；
    2. 自动将早于最近 keep_recent=2 个工具步的 ToolMessage.content 压缩为单行指针摘要。
    """
    merged = list(existing or []) + list(new_items or [])
    tool_indices = [i for i, m in enumerate(merged) if m.get("role") == "tool"]
    keep_recent = 2
    to_fold = set(tool_indices[:-keep_recent]) if len(tool_indices) > keep_recent else set()
    out: list[dict[str, Any]] = []
    for idx, msg in enumerate(merged):
        cp = dict(msg)
        if idx in to_fold and not str(cp.get("content", "")).startswith("[已落盘折叠"):
            cp["content"] = (
                f"[已落盘折叠 artifact_id={cp.get('artifact_id', 'unknown')}, "
                f"evidence_type={cp.get('evidence_type', '')}, "
                f"highlights={str(cp.get('highlights', ''))[:140]}]"
            )
        out.append(cp)
    return out


def upsert_artifact_refs(
    existing: list[ArtifactRef] | None,
    new_refs: list[ArtifactRef] | None,
) -> list[ArtifactRef]:
    """按 artifact_id 保序去重合并轻量产物指针。"""
    out = list(existing or [])
    seen = {a.artifact_id for a in out}
    for ref in new_refs or []:
        if ref.artifact_id not in seen:
            seen.add(ref.artifact_id)
            out.append(ref)
    return out


def merge_dedup_ledger(
    existing: dict[str, int] | None,
    updates: dict[str, int] | None,
) -> dict[str, int]:
    """合并 zoom_invariant_semantic_fp -> window_slots 判重账本（支持跨 interrupt() 持久化）。"""
    merged = dict(existing or {})
    if updates:
        merged.update(updates)
    return merged


# ---------------- LangGraph 主状态契约 ----------------


class AgentGraphState(TypedDict, total=False):
    # 1. 请求与会话身份锚点
    trace_id: str
    session_id: str
    analysis_id: str
    parent_analysis_id: str | None
    question: str
    started_at_monotonic: float

    # 2. 挂载快照与防漂移哈希
    mounts: list[dict[str, Any]]          # SessionDatasetMount.model_dump() 列表
    datasets: list[dict[str, Any]]        # DatasetAsset.model_dump() 列表
    mount_config_hash: str                # compute_mount_config_hash(mounts)
    scope: dict[str, Any]                 # 本轮有效 ScopeFilter.model_dump()
    budget: dict[str, Any]                # BudgetConfig.model_dump()

    # 3. 四层工作记忆快照与意图路由契约（与第 2 章 SessionWorkingMemory 100% 对齐）
    working_memory: dict[str, Any]        # SessionWorkingMemory.model_dump() (含 background / active_plan / archived_plans)
    plan_action: str                      # PlanAction.value
    interpretation: dict[str, Any]        # InputInterpretationResult.model_dump()
    parsed_intent: dict[str, Any]         # 兼容既有 API/评测的 IntentParseResult.model_dump()
    goals: list[dict[str, Any]]           # GoalItem.model_dump() 列表
    fast_terminal_mode: Literal["NONE", "SESSION_CONTROL", "OOS_REFUSAL"]

    # 4. Harness 规划与工具轨迹（绑定确定性 Reducers）
    messages: Annotated[list[dict[str, Any]], fold_and_append_messages]
    planner_decision: dict[str, Any]      # PlannerDecision.model_dump()
    turn_artifacts: Annotated[list[ArtifactRef], upsert_artifact_refs]
    reused_artifact_ids: list[str]        # 从 active_plan.artifact_index 零重算复用的历史产物 ID
    dedup_ledger: Annotated[dict[str, int], merge_dedup_ledger]

    # 5. 预算、门禁与因果追踪计数器
    steps_taken: int
    stalled_rounds: int
    gate_loopbacks: int
    cache_hits: int
    llm_calls_count: int
    llm_tokens_in: int
    llm_tokens_out: int
    causal_context: dict[str, Any]
    gate_outcome: dict[str, Any]          # GateOutcome.model_dump()
    is_frozen: bool

    # 6. 双层合成与零幻觉自修复状态
    draft_report_template: str | None
    draft_chat_summary_template: str | None
    repair_attempts: int
    verifier_diagnostics: list[dict[str, Any]]  # VerifierDiagnostic.model_dump() 列表
    final_report: dict[str, Any] | None         # FinalReport.model_dump()
    turn_status: Literal["RUNNING", "WAITING_HITL", "COMPLETED", "COMPLETED_FACT_ONLY", "PARTIAL_BUDGET"]
```

---

### 3.3 `SqliteSaver` 检查点装配与 `mount_config_hash` HITL 恢复防漂移实现

在 `src/srs_agent/config.py` 中新增只读属性 `checkpoint_sqlite_path`（返回 `self.workspace_dir / "langgraph_checkpoints.sqlite"`，与业务真值库 `self.sqlite_path = self.workspace_dir / "srs_agent.sqlite"` 同目录物理分离），并在 `src/srs_agent/agent/graph.py` 中构建有状态主图与防漂移恢复门禁：

```python
"""src/srs_agent/agent/graph.py — 五节点 StateGraph 装配、SqliteSaver 容错与防漂移 HITL 恢复骨架。"""

from __future__ import annotations

import sqlite3
import time
from pathlib import Path
from typing import Any

from langgraph.checkpoint.memory import MemorySaver
from langgraph.graph import END, START, StateGraph
from langgraph.types import Command

from srs_agent.cancel import CancellationToken
from srs_agent.schemas import compute_mount_config_hash
from srs_agent.agent.state import AgentGraphState


def _create_checkpointer(checkpoint_db_path: Path) -> Any:
    """优先启用 WAL 模式 SqliteSaver (langgraph_checkpoints.sqlite)；受限离线环境优雅降级至 MemorySaver。"""
    try:
        from langgraph.checkpoint.sqlite import SqliteSaver

        checkpoint_db_path.parent.mkdir(parents=True, exist_ok=True)
        conn = sqlite3.connect(str(checkpoint_db_path), check_same_thread=False, timeout=30.0)
        conn.execute("PRAGMA journal_mode=WAL;")
        conn.execute("PRAGMA synchronous=NORMAL;")
        conn.execute("PRAGMA busy_timeout=30000;")
        return SqliteSaver(conn)
    except ImportError:
        return MemorySaver()


def build_srs_state_graph(rt: Any, llm_client: Any, checkpoint_db_path: Path, node_fns: Any) -> Any:
    """构建编译期绑定的 v6.2 五节点有状态环图。"""
    checkpointer = _create_checkpointer(checkpoint_db_path)

    builder = StateGraph(AgentGraphState)
    builder.add_node("interpret_and_update_plan", lambda s: node_fns.interpret_and_update_plan_node(s, rt, llm_client))
    builder.add_node("harness_planner", lambda s: node_fns.harness_planner_node(s, rt, llm_client))
    builder.add_node("execute_tools", lambda s: node_fns.execute_tools_node(s, rt))
    builder.add_node("closure_gate", lambda s: node_fns.closure_gate_node(s, rt))
    builder.add_node("synthesize_and_verify", lambda s: node_fns.synthesize_and_verify_node(s, rt, llm_client))

    builder.add_edge(START, "interpret_and_update_plan")
    builder.add_conditional_edges(
        "interpret_and_update_plan",
        node_fns.route_after_interpret,
        {
            "harness_planner": "harness_planner",
            "synthesize_and_verify": "synthesize_and_verify",
        },
    )
    builder.add_conditional_edges(
        "harness_planner",
        node_fns.route_after_planner,
        {
            "execute_tools": "execute_tools",
            "closure_gate": "closure_gate",
        },
    )
    builder.add_edge("execute_tools", "harness_planner")
    builder.add_conditional_edges(
        "closure_gate",
        node_fns.route_after_closure_gate,
        {
            "harness_planner": "harness_planner",
            "synthesize_and_verify": "synthesize_and_verify",
        },
    )
    builder.add_conditional_edges(
        "synthesize_and_verify",
        node_fns.route_after_verify,
        {
            "repair_loop": "synthesize_and_verify",
            "end": END,
        },
    )
    return builder.compile(checkpointer=checkpointer)


def resume_hitl_turn_safely(
    compiled_graph: Any,
    rt: Any,
    *,
    analysis_id: str,
    user_choice: str = "",
    slot_range: tuple[int, int] | None = None,
    rb_range: tuple[int, int] | None = None,
    selected_dataset_ids: list[str] | None = None,
    cancel_token: CancellationToken | None = None,
    format_response_fn: Any = None,
) -> dict[str, Any]:
    """恢复 LangGraph interrupt() 挂起轮次：强制校验 mount_config_hash、刷新 SessionWorkingMemory 并绑定 CancellationToken。"""
    turn = rt.db.get_turn(analysis_id)
    if turn is None:
        raise ValueError(f"轮次不存在: {analysis_id}")
    sess = rt.db.get_session(turn["session_id"])
    if sess is None:
        raise ValueError(f"会话不存在: {turn['session_id']}")

    # 1. 硬核验挂载指纹：仅改 display_name / alias_in_session 时哈希不变放行；增删参算集或改 role_arm 时立即拦截！
    cur_hash = compute_mount_config_hash(sess.mounted_datasets)
    saved_hash = turn.get("mount_config_hash") or ""
    if saved_hash and cur_hash != saved_hash:
        rt.logger.emit(
            "agent_trace",
            "mount_drift_blocked",
            {"analysis_id": analysis_id, "saved_hash": saved_hash, "current_hash": cur_hash},
        )
        return {
            "status": "MOUNT_DRIFT_DETECTED",
            "analysis_id": analysis_id,
            "message": "挂起期间当前会话的参算数据集或 role_arm 配置已变更，已拦截旧检查点恢复，请基于最新配置发起新轮次。",
            "saved_mount_hash": saved_hash,
            "current_mount_hash": cur_hash,
        }

    # 2. 用户主动取消挂起轮次 -> 确定性持久化 CANCELLED，不污染工作记忆
    if user_choice == "cancel":
        rt.db.save_turn(
            analysis_id=analysis_id,
            session_id=sess.session_id,
            parent_analysis_id=turn.get("parent_analysis_id"),
            question=turn["question"],
            parsed_intent=turn["parsed_intent"],
            status="CANCELLED",
            stop_reason="USER_CANCELLED",
            mount_config_hash=cur_hash,
        )
        return {"status": "CANCELLED", "analysis_id": analysis_id}

    # 3. 注入最新 mounts 与挂起期间可能通过 UI 编辑更新的 SessionWorkingMemory，激活 CancellationToken 唤醒检查点
    latest_memory = rt.db.load_working_memory(sess.session_id)
    config = {"configurable": {"thread_id": f"{sess.session_id}:{analysis_id}"}}
    resume_payload = {
        "user_choice": user_choice,
        "slot_range": slot_range,
        "rb_range": rb_range,
        "selected_dataset_ids": selected_dataset_ids,
        "refreshed_mounts": [m.model_dump() for m in sess.mounted_datasets],
        "refreshed_working_memory": latest_memory.model_dump(),
        "resumed_at_monotonic": time.perf_counter(),
    }
    tok = cancel_token or CancellationToken()
    with tok.activate():
        final_state = compiled_graph.invoke(Command(resume=resume_payload), config=config)
    return format_response_fn(final_state) if format_response_fn else dict(final_state)
```

---

### 3.4 五节点逐节点工程详细设计（Online LLM 主轨 + Offline `is_live == False` 同构回退）

#### 3.4.1 Node 1：`interpret_and_update_plan`（前置红线 + 结构化输入解释器 + 计划感知离线规划器）

Node 1 将原 883 行单体 `src/srs_agent/agent/intent_router.py` 正交拆解为三层职责清晰的子模块，并保留 `intent_router.parse_intent_two_stage()` 薄兼容封装供既有单测（如 `tests/test_causal_deep_dive.py:25`）零改动调用：

1. **前置/后置确定性硬红线（`src/srs_agent/agent/redlines.py`，约 120 行，在线/离线 100% 强制生效）**：

| 红线编号 | 执行阶段 | 确定性规则与保护机制 | 拦截或保护的故障模式 |
| --- | --- | --- | --- |
| **RL-1 框选与单行溯源直通** | **Pre-LLM** | 请求 `scope_override` 含非空 `slot_range` / `rb_range`，或命中 `record_id=\d+` / `展开 <array_col>` | 直接锁定 `PrimaryIntent.MICRO_DRILLDOWN` + `DrillLevel.RECORD` + `PlanAction.NARROW_SCOPE`，0 LLM 延迟直通工具层 |
| **RL-2 会话控制确定性提取** | **Pre-LLM** | 确定性提取 `剔除 <int>` / `设为哨兵`（`exclude_value`）与 `设为 A/B 组`（`assign_role_arm`） | 立即更新 `M1.scope_constraints` / `session_datasets` 并重算 `mount_config_hash`；若无后续分析问句则置 `fast_terminal_mode="SESSION_CONTROL"` |
| **RL-3 超域物理边界（OOS）** | **Pre-LLM** | 命中域外硬词表：`L3 信令 / RRC 重配 / 核心网 / 硬件告警 / 风扇温度 / 电源模块 / 天馈驻波比 / 光模块` | 立即锁定 `PrimaryIntent.EXPLORATORY_OR_OOS` + `fast_terminal_mode="OOS_REFUSAL"`，杜绝 LLM 对 CSV 缺失域编造因果 |
| **RL-4 精确时钟与事件锚点预解析** | **Pre-LLM** | 复用成熟确定性时钟解析器 `_parse_wall_time_expression` 与内存 `FocusFrame.known_events` 匹配器 `_resolve_event_reference`（精确计算 `SFN 151 @ 01:34:56 -> [-15s, +10s] = 01:34:41 ~ 01:35:06` 及 `unparsed_time_warning`） | 消除 LLM 做秒级时间加减时的算术漂移，并将预解析锚点作为强提示输入给语义解释器 |
| **RL-5 数据集基数与单集双小区防误判** | **Post-LLM** | ① 无启用数据集且非控制/OOS → 强制 `needs_clarification=True`；② `AB_COMPARISON` 且 `len(enabled) < 2` 或 `>=3` 未配对 → 强制 `needs_clarification=True`（严禁静默降级单集）；③ `len(enabled) == 1` 且仅对比单集内多小区（如 `101 vs 302`，无 `两份数据/A组B组/开关前后`）→ 严禁误判为 `AB_COMPARISON` | 彻底保护单数据集双小区对比（如 T2/T3/T4）不误触跨数据集 A/B HITL 挂起，同时守住真 A/B 基数门禁 |
| **RL-6 调查计划单调防退化硬锁** | **Post-LLM** | 强制执行第 2.4.3 节 **不变量 I1 与 I2**：当 `active_plan` 存在且 `plan_action in {SUPPLEMENT_FACTS, DEEPEN_INVESTIGATION}` 时，禁止清空 `wall_time_range / slot_range / event_anchor`，禁止降低 `STAGE_RANK[focus.stage]`，禁止将深度意图倒退回 `METRIC_OBSERVE` | 从代码不变量层面彻底封死 T4 `101是4.9G，302是2.6G` 丢失 `SFN 151` 焦点的时间窗退化漏洞 |

2. **在线 LLM 结构化语义解释器（`src/srs_agent/agent/input_interpreter.py`）**：
   - 当 `llm_client.is_live == True` 且未在 Pre-LLM 红线终结时，向模型输入 `(1) 当前挂载数据集与已知 cell_keys 列表`、` (2) M1 BackgroundMemory 活跃事实`、` (3) M2 ActiveInvestigationPlan 焦点与假设账本摘要`、` (4) M3 ArchivedPlans 候选标题列表`、` (5) RL-4 预解析出的时钟/事件锚点与词典指标命中结果`，单次 JSON 输出第 2.3 节定义的 `InputInterpretationResult`。
   - 核心语义指令：明确区分提问（`QUESTION`）、声明式背景事实（`DECLARATIVE_FACT` → 提取 `facts_to_upsert: list[DomainFact]`，对齐简称 `'101'` 到 `'1_101'`，输出 `plan_action = PlanAction.SUPPLEMENT_FACTS`）与混合句（`MIXED_FACT_AND_QUESTION`），以及正交话题切换或归档计划重激活（`INIT_OR_SWITCH_PLAN` + `target_plan_id`）。

3. **计划感知的离线确定性规划器（`src/srs_agent/agent/offline_planner.py`）**：
   - 为确保在无外部 API Key 的内网 CI 环境（`llm_client.is_live == False`）下不仅 **既有 30 条 Golden Evals 与 43 个 pytest 100% 全绿**，且 **离线模式同样能零退化跑通 T1 → T6 多轮轨迹**，`offline_planner.py` 实现确定性领域事实抽取与状态感知动作判定：

```python
"""src/srs_agent/agent/offline_planner.py — 计划感知的离线确定性输入解释与事实抽取核心实现。"""

from __future__ import annotations

import re

# 识别无线物理/拓扑背景陈述（频段、带宽、站型、天馈、共站关系）
_CELL_BAND_FACT_RE = re.compile(
    r"(?:小区\s*)?(?P<cell>(?:\d+_)?\d{1,5})\s*(?:号?小区)?\s*(?:是|为|属于|工作在|配置为|频段为?)\s*"
    r"(?P<band>(?:\d+(?:\.\d+)?\s*(?:GHz|MHz|G|M))|(?:[nNbB]\d{1,3}))(?:\s*小区|\s*频段|\s*载波)?",
    re.IGNORECASE,
)
_CO_SITE_FACT_RE = re.compile(
    r"(?P<c1>(?:\d+_)?\d{1,5})\s*(?:与|和|跟)\s*(?P<c2>(?:\d+_)?\d{1,5})\s*(?P<rel>共站[^\s，。；]*)",
    re.IGNORECASE,
)
_INTERROGATIVE_CUE_RE = re.compile(
    r"(\?|？|吗|呢|怎么|如何|多少|几个|几次|哪些|什么|为什么|为何|是不是|有没有|是否存在|看看|统计|对比|画出|盘点)",
    re.IGNORECASE,
)
_NR_BAND_HINT: dict[str, tuple[float, str]] = {
    "4.9GHZ": (4.9, "n79"),
    "3.5GHZ": (3.5, "n78"),
    "2.6GHZ": (2.6, "n41"),
    "2.1GHZ": (2.1, "n1"),
    "700MHZ": (0.7, "n28"),
}


def align_cell_key(raw_cell: str, known_cells: list[str]) -> str:
    if raw_cell in known_cells:
        return raw_cell
    suffix_hits = [ck for ck in known_cells if ck.endswith(f"_{raw_cell}") or ck.startswith(f"{raw_cell}_")]
    return suffix_hits[0] if len(suffix_hits) == 1 else raw_cell


def extract_deterministic_domain_facts(
    question: str,
    known_cells: list[str],
    detected_subject_assertion: str | None = None,
    turn_id: str | None = None,
) -> tuple[list[DomainFact], str]:
    """确定性提取小区频段/共站/单用户拓扑陈述，并返回剥离陈述子句后的剩余文本。"""
    facts: list[DomainFact] = []
    residual = question

    for m in _CELL_BAND_FACT_RE.finditer(question):
        raw_c, raw_b = m.group("cell").strip(), m.group("band").strip()
        aligned_c = align_cell_key(raw_c, known_cells)
        b_up = raw_b.upper().replace(" ", "")
        if b_up.endswith("G"):
            norm_val = f"{b_up[:-1]}GHz"
        elif b_up.endswith("M"):
            norm_val = f"{b_up[:-1]}MHz"
        else:
            norm_val = raw_b
        meta: dict[str, object] = {}
        if norm_val.upper() in _NR_BAND_HINT:
            freq_g, nr_b = _NR_BAND_HINT[norm_val.upper()]
            meta = {"freq_ghz": freq_g, "nr_band": nr_b}
        facts.append(
            DomainFact(
                fact_key=f"cell:{aligned_c}:band",
                category=FactCategory.ENTITY_PROFILE,
                entity_type="cell",
                entity_id=aligned_c,
                attribute="band",
                value=norm_val,
                display_text=f"{raw_c}={norm_val}",
                normalized_meta=meta,
                raw_statement=m.group(0).strip(),
                physical_implication=f"小区 {aligned_c} 工作频段为 {norm_val}，决定其自由空间与穿透路径损耗基线",
                source="USER_DIALOG",
                source_turn_id=turn_id,
            )
        )
        residual = residual.replace(m.group(0), " ")

    for m in _CO_SITE_FACT_RE.finditer(question):
        c1 = align_cell_key(m.group("c1"), known_cells)
        c2 = align_cell_key(m.group("c2"), known_cells)
        pair_id = "_".join(sorted([c1, c2]))
        facts.append(
            DomainFact(
                fact_key=f"site:{pair_id}:co_location",
                category=FactCategory.RADIO_TOPO_ENV,
                entity_type="site",
                entity_id=pair_id,
                attribute="co_location",
                value=m.group("rel").strip(),
                display_text=m.group(0).strip(),
                raw_statement=m.group(0).strip(),
                source="USER_DIALOG",
                source_turn_id=turn_id,
            )
        )
        residual = residual.replace(m.group(0), " ")

    if detected_subject_assertion:
        facts.append(
            DomainFact(
                fact_key="session:global:subject_assertion",
                category=FactCategory.SUBJECT_ASSERTION,
                entity_type="session",
                entity_id="global",
                attribute="subject_assertion",
                value=detected_subject_assertion,
                display_text=detected_subject_assertion[:32],
                raw_statement=detected_subject_assertion,
                source="USER_DIALOG",
                source_turn_id=turn_id,
            )
        )
    return facts, residual.strip(" ，,。；;、")
```

   - **离线 T4 防退化判定保证**：当 `memory.active_plan is not None`、`facts` 非空且剥离事实子句后的 `residual` 不含切换到新指标的疑问词（`not _INTERROGATIVE_CUE_RE.search(residual)`）时，`offline_planner` 直接产出 `InputInterpretationResult(utterance_kind="DECLARATIVE_FACT", plan_action=PlanAction.SUPPLEMENT_FACTS, facts_to_upsert=facts, candidate_intent=memory.active_plan.focus.primary_intent, interpreter_source="offline_rule")`，与在线大模型路径 100% 归约至同一焦点状态！

---

#### 3.4.2 Node 2：`harness_planner` 与四段式 `ContextAssembler`

1. **四段式 Token 预算化上下文装配器（`src/srs_agent/agent/context_assembler.py`）**：
   摒弃全量对话历史拼接或一次性塞入全部 9 份 YAML 剧本的粗放模式，将每次 Planner 推理上下文严格控制在 **1,200 ~ 2,200 Tokens** 高信噪比区间：
   - **Block 1 — 置顶工作记忆常驻头 `Pinned Working Memory Header`（永不折叠，~350 Tokens）**：挂载数据集清单（`dataset_id, alias_in_session, role_arm, source_types, scs_khz`）+ `M1 BackgroundMemory` 活跃事实键值表与 `entity_profiles` + `M2 ActiveInvestigationPlan` 核心看板（`problem_statement`、`FocusFrame` 时空焦点与 `SFN 151` 事件锚点、`plan_steps` Todo 进度、`hypothesis_ledger` 各假设当前状态）。
   - **Block 2 — 轻量可复用产物索引表 `ArtifactIndex Table`（零原始 JSON 膨胀，~200 Tokens）**：紧凑列出 `artifact_id | evidence_type | scope_match (EXACT_FOCUS / GLOBAL) | metrics_covered | key_metrics_digest (<=160 chars)`，使 Planner 无需重扫 DuckDB 即可判定现有证据是否已覆盖 `usrRsrp` 高低频电平缺口。
   - **Block 3 — 按需渐进知识披露 `Progressive Knowledge Disclosure`（~300 Tokens）**：
     - 仅注入当前 `focus.matched_playbook_id` 对应的 **1 份** Playbook `required_steps`；
     - 仅当 `focus.stage in {CAUSAL_DEEP_DIVE, HYPOTHESIS_REFINEMENT}` 且 `find_causal_graph_for_metric` 命中时，注入 `ta_anomaly.yaml` 候选假设及 `pending_checks`；
     - 仅注入活跃 `target_metrics + delta_verification_metrics`（上限 8 个字段）的 `catalog.get_field_context(m)`；
     - 若上一跳来自 `closure_gate` 的 `LOOPBACK_TO_PLANNER`，高亮注入 `gate_outcome.missing_evidence` 与 `remediation_hint`。
   - **Block 4 — 保结构折叠工具轨迹 `Structure-Preserving Folded Messages`（~350 Tokens）**：由 `fold_and_append_messages` 维护，完整保留全部 `tool_call_id` 配对，最近 2 步展示详细 `brief_highlights`，更早步骤原地折叠为单行指针。

2. **`harness_planner_node` 决策与原生 `interrupt()` 挂起恢复**：
   - **HITL 原生挂起（`mode == "REQUEST_HITL"`）**：当 `intent.ambiguity_reason` 非空或 `interpretation.needs_clarification` 为真时，先调用 `rt.db.save_turn(..., status="WAITING_HITL", mount_config_hash=state["mount_config_hash"], checkpoint=hitl_payload)` 并通过 `get_stream_writer()` 发射 `hitl_interrupt` 事件，随即执行 `resume_data = interrupt(hitl_payload)` 原子冻结 `SqliteSaver` 检查点。被 `Command(resume=...)` 唤醒后，原地吸收 `slot_range / rb_range` 或 `user_choice`、同步 `refreshed_working_memory`、将 DB 状态切回 `RUNNING` 并继续规划工具。
   - **三档复用与自适应工具编排（`REUSE_ONLY / DELTA_QUERY / DISPATCH_TOOLS / FINISH`）**：
     - 命中第 2.4.4 节 Tier 0（如 T4 频段补充且 `art_t3_coup` 已含 `usrRsrp` `pre_gap`）：直接返回 `PlannerDecision(mode="REUSE_ONLY", reused_artifact_ids=["art_t3_coup", "art_t3_chart"])`，由 `route_after_planner` 跳过 `execute_tools` 直达 `closure_gate`；
     - 命中 Tier 1（需补查未覆盖列）：返回 `PlannerDecision(mode="DELTA_QUERY", reused_artifact_ids=[...], tool_calls=[...])`；
     - 多步条件驱动：在 `CHANGEPOINT_SCAN` 检出变点后自动向后续 `render_chart(SCATTER)` 注入 `changepoint_markers`；在 `METRIC_COUPLING` 第 1 轮返回 `followup_plan.should_run_round2 == True` 时自动派发第 2 轮定向数组/离散标志复扫与 `render_causal_coupling_chart`；在 `FEATURE_AUDIT` 检出 `off_total > 0` 时自动补派 `render_chart(BAR)` 非互斥原因拆解图。

---

#### 3.4.3 Node 3：`execute_tools`（前置变焦判重、真实缓存记账、DuckDB 毫秒中断与假设账本同步）

1. **前置变焦感知 `SemanticDedupGuard`（激活 `gate.py:25-33` 合法变焦分支）**：
   - 在调用任何 DuckDB 工具**之前**，构造剥离时间缩放维度的 `zoom_invariant_semantic_fp`（仅对 `(tool_name, op, sorted(dataset_ids), sorted(metrics), evidence_type, drill_level, entity_filters)` 哈希），并按优先级计算等效时隙跨度 `eff_window_slots`：
     1. 显式 `call.extra_params.get("window_slots")`；
     2. `eff_scope.slot_range` 非空时取 `max(1, slot_range[1] - slot_range[0])`；
     3. `eff_scope.wall_time_range` 非空时按数据集 `scs_khz`（默认 `30 kHz -> 2000 slots/s`）换算 `max(1, int(delta_seconds * (scs_khz // 15) * 1000))`；
     4. 全量范围取数据集总 `radio_slot` 跨度。
   - 调用 `dedup.check_and_record(zoom_invariant_semantic_fp, window_slots=eff_window_slots)`：
     - **同窗口空转重试**（缩放比在 `[0.5x, 2.0x]` 内）：**执行前直接拦截**，0 DuckDB I/O；若整批工具全被判重拦截则令 `stalled_rounds += 1` 防死锁。
     - **跨量级合法变焦**（如 T1 全时段 `300,000 slots` → T2 收窄 2s `4,000 slots` 缩放比 `0.013x < 0.5x`，或 T2 `4,000 slots` → T3 扩展事件窗 25s `50,000 slots` 缩放比 `12.5x > 2.0x`）：命中 `< 0.5x` 或 `> 2.0x` 合法放行并刷新窗口基准！
2. **RAM `query_fingerprint` 与跨轮 `ArtifactIndex` 缓存真实记账**：
   - 在 `src/srs_agent/tools/registry.py` 的 `ToolRuntime` 中新增 `check_or_get_cached(query_fp) -> tuple[ToolArtifact | None, bool]`：工具命中进程内 `self._cache` 时累加 `cache_hits += 1` 并发射 `tool_exec` 日志（`cache_hit=True, latency_ms=0.0`），配合 `turn_metrics.reused_artifact_cnt` 彻底修复 `cache_hits` 恒为 `0` 的盲区。
3. **`CancellationToken` 全程绑定与 `< 50ms` DuckDB 原生强中断**：
   - 循环每步首行执行 `tok = get_active_cancel_token(); if tok: tok.check()`；底层 `open_session_duckdb`（`src/srs_agent/data/duckdb_session.py`）自动执行 `cancel_token.bind_duckdb(con)`，收到取消指令时 C++ 引擎级 `con.interrupt()` 在 `< 50ms` 内终止宽表 Parquet 扫描并抛出 `OperationCancelledError`。
4. **实时回写 `SessionWorkingMemory`（内存草稿态）**：
   - 每个 `ToolArtifact` 落盘后立即通过 `get_stream_writer()` 发射 `artifact_ready` 事件（若含 `chart_spec_path` 则前端右栏即刻抢先渲染 ECharts），同时写入 `active_plan.artifact_index`；
   - `CHANGEPOINT_SCAN` 新检出变点自动归并入 `active_plan.focus.known_events`；
   - `METRIC_COUPLING`（`co_moving_scan`）自动调用 `causal_graph.evaluate_causal_hypotheses` 并将 `H1~H6` 的 `CONFIRMED / PLAUSIBLE / FALSIFIED` 状态与量化证据指针写入 `active_plan.hypothesis_ledger`。

---

#### 3.4.4 Node 4：`closure_gate`（0-LLM 五维环路验收 Oracle）

在 `src/srs_agent/agent/gate.py` 中完整保留旧 `GateDecision` 与 `evaluate_closure_gate` 签名（确保既有导入零破坏），新增三态环路验收函数 `evaluate_cyclic_closure_gate(...) -> GateOutcome`：

1. **五维确定性完备性检查（0 LLM Token 消耗）**：
   - **Check 1（Playbook / PlanStep 必查证据齐备与真实 ID 绑定）**：对 `effective_artifacts = turn_artifacts ∪ load_reused_refs(reused_artifact_ids)` 核验所有 `GoalItem.required_evidence_types` 是否齐备，且 `VERIFIED` 目标必须绑定真实 `artifact_id`；
   - **Check 2（SPF 未生效多因拆解条件证据）**：当 `ACTIVATION_RATIO` 检出 `off_total > 0` 时，必须包含 `EvidenceType.BAR_CHART`；
   - **Check 3（`AB_COMPARISON` 双臂覆盖与混杂体检硬断言）**：必须覆盖至少 2 个不同 `dataset_id`，且必须包含 `CONFOUNDER_CHECK`（或跨层 `JOINT_L1_L2_ANALYSIS`），严禁单臂交账；
   - **Check 4（领域因果图第 2 轮证伪完备性）**：当 `causal_evaluation.followup_plan.should_run_round2 == True` 且 `hypothesis_rounds < 2` 且 `plan_action != PlanAction.SUPPLEMENT_FACTS` 时，要求补跑第 2 轮定向耦合复扫；
   - **Check 5（预算与防死锁有界裁决）**：
     - 五维零缺失 → 返回 `GateOutcome(verdict="PASS", stop_reason="GOALS_VERIFIED")`；
     - 存在缺口且未触达 `BudgetConfig(max_steps=12, max_seconds=180, max_model_calls=16)`、`stalled_rounds < 2`、`gate_loopbacks < 2` → 返回 `GateOutcome(verdict="LOOPBACK_TO_PLANNER", stop_reason="GATE_LOOPBACK", missing_evidence=..., remediation_hint=...)`，发射 SSE `gate_loopback` 并回跳 `harness_planner` 自动补证；
     - 存在缺口但已触达预算或连续无进展上限 → 返回 `GateOutcome(verdict="BUDGET_FREEZE", stop_reason="BUDGET_EXHAUSTED" | "STALLED_FORCE_FREEZE")`，驱使 Node 5 输出 `FinalReport.output_mode = "PARTIAL_BUDGET"` 并持久化 `analysis_turns.status = "PARTIAL_BUDGET"`（真正激活死状态）。

---

#### 3.4.5 Node 5：`synthesize_and_verify`（全意图双层受控合成 + RF 频段/背景事实豁免 + 有界 `max_repairs=2` 自修复环）

1. **全意图统一受控 `{{claim:id}}` 双层合成（`src/srs_agent/agent/synthesizer.py` + `reporting/templates_by_intent.py`）**：
   - 将受控 `{{claim:id}}` LLM 合成从单一 `METRIC_COUPLING` 扩展至**全部诊断与观测意图**，一次推理同步产出：
     - **`chat_summary`（中栏对话流精简结论）**：3～5 条高信噪比要点、`<= 450` 字、零破折号、关键数值 100% `{{claim:id}}` 锚定；
     - **`report_markdown`（右栏阅读级详尽诊断报告）**：中文节序（`一、/ 二、`）、完整展开物理机理与 `M1 BackgroundMemory.domain_facts` 对照、`M2 hypothesis_ledger` 逐项确认/排除依据、`VerifiedClaim` 量化证据及可执行网优/源码排查建议（若涉及 `scale=null` 字段自动附挂 `CodeHandoffPayload`）。
   - **离线同构保底（`llm_client.is_live == False`）**：将原 `graph.py` 中的确定性报告模板拆入 `src/srs_agent/reporting/templates_by_intent.py`，并新增 `build_supplement_facts_refinement_template(...)`，在离线模式下同样读取 `M1 entity_profiles`（如 `1_101=4.9GHz, 2_302=2.6GHz`）与 `M2 hypothesis_ledger` 生成双层复核报告。

2. **`src/srs_agent/verifier.py` 精确升级：射频频段、前置实体标签与上下文绑定背景事实复合豁免**：
   - **为什么绝不能把用户背景事实中的裸数字塞进全局 `extra_exempt_numbers`**：若用户说“101小区天线挂高 30 米”，而将 `30.0` 放入全局数字豁免集，一旦大模型在报告中凭空捏造“SINR 改善 30 dB”或“生效占比 30%”就会漏检！
   - v6.2 采用 **严格边界正则 + 【数值 + 紧邻非统计量纲】上下文绑定复合豁免**：

```python
"""src/srs_agent/verifier.py — v6.2 新增射频频段、前置实体编号与上下文绑定背景事实豁免及自修复诊断。"""

from __future__ import annotations

import re
from typing import Any

# 1. 追加至 _EXEMPT_CONTEXT_PATTERNS 的两条严格边界无线协议/实体模式：
_RF_BAND_AND_PREFIX_ENTITY_PATTERNS: list[re.Pattern[str]] = [
    # (a) 射频载波频段、带宽与 3GPP NR/LTE 频段号：
    #     精确匹配 4.9G / 2.6G / 3.5G / 2.1G / 0.7G / 700M / 2600M / 4.9 GHz / 100 MHz / n41 / n78 / n79 / B3
    #     负向后行断言 (?<![A-Za-z0-9_.+\-]) 严防误吞带正负号的实测变化量（如 '+4.9' 或 '-2.6'）
    re.compile(
        r"(?<![A-Za-z0-9_.+\-])\d{1,4}(?:\.\d{1,3})?\s*(?:GHz|MHz)\b"
        r"|(?<![A-Za-z0-9_.+\-])(?:0\.[789]|[1-9](?:\.\d{1,2})?)\s*G(?![A-Za-z0-9_])"
        r"|(?<![A-Za-z0-9_.+\-])(?:700|800|850|900|1800|1900|2100|2300|2600|3500|4900)\s*M(?![A-Za-z0-9_])"
        r"|\b[nNbB](?:1|3|5|8|28|40|41|77|78|79|257|258|260|261)\b",
        re.IGNORECASE,
    ),
    # (b) 数字前置型中文无线实体标签（补齐原规则仅支持后置“小区 101”的盲区）：
    #     匹配 101小区 / 302小区 / 1_101小区 / 151帧 / 2端口 / 4流 / 64TR / 32TR
    re.compile(
        r"(?<![A-Za-z0-9_.+\-])(?:\d+_)?\d{1,6}\s*(?:号?小区|扇区|基站|站|载波|帧|子帧|时隙|符号|端口|流|层|天线|TR)(?![A-Za-z0-9_])",
        re.IGNORECASE,
    ),
]

# 2. 严禁通过用户背景事实豁免的实测统计量纲黑名单（凡带以下统计单位的数字必须 100% 源自 {{claim:id}}）
_STATISTICAL_CLAIM_UNITS_RE = re.compile(r"^\s*(?:%|pp|dBm|dB|bps/Hz|σ|倍)\b", re.IGNORECASE)


def build_contextual_domain_fact_patterns(domain_facts: list[dict[str, Any]]) -> list[re.Pattern[str]]:
    """从 ACTIVE BackgroundMemory.domain_facts 构建【数值+紧邻原词非统计量纲】上下文绑定豁免正则。
    示例：用户陈述 '101挂高30米' -> 仅豁免 '30米'，若模型编造 'SINR提升 30 dB' 或 '占比 30%' 仍 100% 拦截！
    """
    patterns: list[re.Pattern[str]] = []
    compound_re = re.compile(
        r"(?<![A-Za-z0-9_.+\-])(\d+(?:\.\d+)?)\s*(GHz|MHz|G|M|米|km|公里|W|瓦|度|°|TR|端口|小区|扇区)",
        re.IGNORECASE,
    )
    seen: set[tuple[str, str]] = set()
    for fact in domain_facts or []:
        if fact.get("status", "ACTIVE") != "ACTIVE":
            continue
        raw = f"{fact.get('raw_statement', '')} {fact.get('display_text', '')}"
        for m in compound_re.finditer(raw):
            num_s, unit_s = m.group(1), m.group(2)
            if _STATISTICAL_CLAIM_UNITS_RE.match(unit_s):
                continue
            key = (num_s, unit_s.lower())
            if key in seen:
                continue
            seen.add(key)
            escaped_num = re.escape(num_s)
            if unit_s.upper() in ("G", "GHZ"):
                unit_pat = r"(?:GHz|G)(?![A-Za-z0-9_])"
            elif unit_s.upper() in ("M", "MHZ"):
                unit_pat = r"(?:MHz|M)(?![A-Za-z0-9_])"
            else:
                unit_pat = re.escape(unit_s) + r"(?![A-Za-z0-9_])"
            patterns.append(re.compile(rf"(?<![A-Za-z0-9_.+\-]){escaped_num}\s*{unit_pat}", re.IGNORECASE))
    return patterns
```

3. **有界 `max_repairs = 2` 的 `Verify-Repair` 自修复闭环与独立双层保底**：
   - 在线 LLM 生成 `draft_report_template` 与 `draft_chat_summary_template` 后，`diagnose_template_against_claims(..., strict_placeholder_only=True, extra_context_patterns=fact_patterns)` 执行逐项扫描：
     - **一次通过**：立即渲染 `{{claim:id}}`、原子提交 `SessionWorkingMemory`（不变量 I5）与 `analysis_turns` / `turn_metrics`，发射 `report_ready` 终结轮次；
     - **检出违规且 `repair_attempts < 2`**：对未定义标签或残余裸数字（如模型手写 `领先 6 帧` 或 `19.88`）自动在 `claim_table` 中反查容差匹配的候选 `{{claim:cX}}`（若无匹配则提示删除未授权数字），封装为结构化 `VerifierDiagnostic` 写入状态、`repair_attempts += 1`、发射 SSE `verifier_repair`，通过条件边 `route_after_verify -> "repair_loop"` 自环回喂 LLM 做最小原地替换；
     - **满 2 次自修复仍存在违规**：执行**独立颗粒度降级保底**（例如 `draft_report_template` 已无违规仅 `draft_chat_summary_template` 超长，则保留 LLM 详尽报告仅将 `chat_summary` 回退至确定性模板；反之亦然），确保任何极端情况下最终落盘报告 **100% 零数值幻觉、零报错崩溃**。

---

## 第 4 章 Layer 4 轮次全生命周期、Sync/Async 双模 API、实时 SSE 协议与工作台交互

### 4.1 v6.1 六大轮次生命周期缺口闭环矩阵与状态转换图

对 `src/srs_agent/app/api_server.py`、`src/srs_agent/agent/graph.py` 与 `src/srs_agent/data/metadata_db.py` 的交叉走查显示，v6.1 在轮次状态持久化、取消一致性与流式推送上存在 6 项结构性缺口，v6.2 逐一闭环如下：

| 编号 | v6.1 现网缺口与真实代码位置 | 线上与测试隐患 | v6.2 闭环工程方案 |
| --- | --- | --- | --- |
| **L4-G1** | **`RUNNING` 状态从未落库**：`metadata_db.py:118` 声明了 `DEFAULT 'RUNNING'`，但 `graph.py` 仅在轮次结束或挂起时才首次调用 `save_turn`。 | 执行中请求 `GET /api/turns/{id}/events` 报 `404`；服务异常重启后无法像 `recover_stale_ingesting_datasets()`（`api_server.py:406`）那样自愈僵尸轮次。 | 分配 `analysis_id` 后**毫秒级前置写库 `status='RUNNING'`**；`create_app()` 启动时执行 `db.recover_stale_running_turns()` 将遗留 `RUNNING` 收敛为 `FAILED`（`error_code="STALE_SERVER_RESTART"`）。 |
| **L4-G2** | **中途取消 `CANCELLED` 未写库**：`api_server.py:934-949` 捕获 `OperationCancelledError` 后仅返回瞬态 JSON，未写入 `analysis_turns`（同时需兼容 `tests/test_real_data_e2e.py:1718` 直接调 Python `orchestrator.run_turn` 断言抛 `OperationCancelledError`）。 | 点击“停止”刷新页面后该轮记录彻底消失。 | 在编排门面 `except OperationCancelledError:` 中**先持久化 `status='CANCELLED'`**（含已产出 `partial_artifacts` 与 `stop_reason='USER_CANCELLED'`），**再向 Python 调用方原样重抛 `OperationCancelledError`**；HTTP/SSE 层捕获后平稳返回 `200 JSON` 或推送 `turn_error(CANCELLED)`，既闭环写库又 100% 兼容 `test_v32`！ |
| **L4-G3** | **`FAILED` 状态从未写库**：`api_server.py:941` 遇异常直接抛 `HTTPException(500)`，不写 `analysis_turns` 与 `turn_metrics`。 | 线上 SQL/上游异常无结构化归档，无法与 `/api/logs/turns/{id}` 联动排障。 | 捕获未预期异常，经 `mask_sensitive_text` 脱敏后持久化 `status='FAILED'`、`error_code`、`error_message` 及含友好恢复提示的 `FinalReport(chat_summary=...)`，同步记录 `turn_metrics(turn_status='FAILED')`。 |
| **L4-G4** | **`PARTIAL_BUDGET` 死状态**：`schemas.py:501` 与 `metadata_db.py:524` 已声明，但从不触发。 | 触达 `max_steps=12 / max_seconds=180` 或 `stalled_rounds>=2` 时与普通域外拒答混淆。 | `closure_gate` 返回 `BUDGET_FREEZE` 时，精确落盘 `FinalReport.output_mode='PARTIAL_BUDGET'` 与 `analysis_turns.status='PARTIAL_BUDGET'`，保留全部已核验 `VerifiedClaim` 并披露未完缺口。 |
| **L4-G5** | **`POST /api/turns/{id}/resume` 裸奔**：`api_server.py:964-974` 未注册 `CancellationToken`；`graph.py:456-469` 未注入历史记忆。 | HITL 恢复后的耗时 DuckDB 查询无法被中断，且丢失会话背景事实。 | `/resume` 统一接入 `TurnExecutionHub`：先校验 `mount_config_hash`，通过后绑定专属 `CancellationToken`、加载最新 `SessionWorkingMemory`、将 DB 行切回 `RUNNING` 并驱动 `Command(resume=...)`。 |
| **L4-G6** | **事后读库静态三帧伪 SSE**：`api_server.py:951-962` 仅查完结行吐出 `status / report / done`。 | 多步推理/门禁回环/自修复期间前端空白等待，图表无法提前渲染。 | 基于 256 帧有界环形缓冲 `TurnStreamBuffer` 桥接 LangGraph `stream(stream_mode=["updates", "custom"])` 实时推送 11 类事件；已完结轮次 SQLite 回放同时保留 `event: report` 帧以兼容 `tests/test_real_data_e2e.py:122`。 |

```mermaid
stateDiagram-v2
    [*] --> RUNNING : POST /api/sessions/{sid}/turns (前置写库 RUNNING)
    RUNNING --> WAITING_HITL : LangGraph interrupt() 挂起 (落盘检查点 + mount_config_hash)
    RUNNING --> COMPLETED : Verifier 零幻觉通过且 output_mode == CONCLUSIVE
    RUNNING --> COMPLETED_FACT_ONLY : OOS 物理边界拒答或 FACT_ONLY_NEED_EXPERT
    RUNNING --> PARTIAL_BUDGET : BUDGET_EXHAUSTED 或 STALLED_FORCE_FREEZE (保留已核验断言)
    RUNNING --> CANCELLED : POST /cancel-turn 触发 con.interrupt() (写库 CANCELLED)
    RUNNING --> FAILED : 运行时未预期异常脱敏落盘或启动自愈 recover_stale_running_turns()

    WAITING_HITL --> WAITING_HITL : POST /resume 检出 mount_config_hash 漂移 (返回 MOUNT_DRIFT_DETECTED)
    WAITING_HITL --> CANCELLED : POST /resume (user_choice == cancel)
    WAITING_HITL --> RUNNING : POST /resume 哈希一致 (绑定 CancellationToken + SessionWorkingMemory)
```

---

### 4.2 零破坏向后兼容的 Sync / Async 双模 API 与 `TurnExecutionHub` 设计

为保证现有全部 **43 个 pytest 用例**、**30 条 `evals/run_eval.py` 黄金集** 以及 CLI `srs-agent diagnose` **零代码修改 100% 通过**，v6.2 采用 **同一流式状态图内核、双模 HTTP 交付（缺省 `mode=sync`，工作台 SPA 显式传 `?mode=async`）**：

- **`mode=sync`（默认缺省模式）**：请求在线程池内同步消费 `TurnExecutionHub` 执行流直至终态，返回与 v6.1 字段 100% 兼容的 JSON 响应（扩展附带 `plan_action`、`plan_summary` 与 `memory_version`）。
- **`mode=async`（工作台实时流式模式）**：同步完成会话校验、同会话并发互斥保护（若该 `session_id` 已有活跃 `RUNNING` 轮次则返回 `HTTP 409 Conflict`）、前置写库 `status="RUNNING"`、注册 `CancellationToken` 与 `TurnStreamBuffer`，随即拉起后台守护线程运行 LangGraph `stream()`，在 **`< 15ms` 内返回 `HTTP 202 Accepted`**：
  ```json
  {
    "status": "RUNNING",
    "analysis_id": "ana_t4_49g26g",
    "session_id": "sess_ta_demo01",
    "events_url": "/api/turns/ana_t4_49g26g/events",
    "cancel_url": "/api/turns/ana_t4_49g26g/cancel"
  }
  ```
  前端随即建立 `EventSource("/api/turns/ana_t4_49g26g/events")`；依托 `TurnStreamBuffer` 从 `seq=1` 开始的有界重放与 `Last-Event-ID` / `?after_seq=` 断点续传，彻底消除 `POST 202` 返回与 `EventSource` 建连之间的竞态丢帧。

```python
"""src/srs_agent/app/turn_runner.py — 轮次双模执行中枢与有界 SSE 重放环形缓冲核心实现。"""

from __future__ import annotations

import collections
import threading
import time
from dataclasses import dataclass
from typing import Any

from srs_agent.cancel import CancellationToken
from srs_agent.schemas import safe_json_dumps


@dataclass(frozen=True)
class SSEFrame:
    seq: int
    event: str
    data: dict[str, Any]

    def encode(self) -> str:
        return f"id: {self.seq}\nevent: {self.event}\ndata: {safe_json_dumps(self.data)}\n\n"


class TurnStreamBuffer:
    """单轮次线程安全有界事件环形缓冲（容量 256 帧，TTL 15 分钟，支持断线续传与 0 丢帧追平）。"""

    def __init__(self, analysis_id: str, session_id: str, max_events: int = 256) -> None:
        self.analysis_id = analysis_id
        self.session_id = session_id
        self.created_mono = time.monotonic()
        self._cond = threading.Condition()
        self._frames: collections.deque[SSEFrame] = collections.deque(maxlen=max_events)
        self._next_seq = 1
        self._closed = False

    def publish(self, event: str, payload: dict[str, Any]) -> SSEFrame:
        with self._cond:
            frame = SSEFrame(seq=self._next_seq, event=event, data={"seq": self._next_seq, **payload})
            self._next_seq += 1
            self._frames.append(frame)
            if event == "done":
                self._closed = True
            self._cond.notify_all()
            return frame

    def close(self) -> None:
        with self._cond:
            self._closed = True
            self._cond.notify_all()

    def read_after(self, after_seq: int, timeout_s: float = 15.0) -> tuple[list[SSEFrame], bool]:
        """阻塞等待增量帧或超时发送 ': ping' 保活心跳；返回 (增量帧列表, 流是否已彻底结束)。"""
        with self._cond:
            ready = [f for f in self._frames if f.seq > after_seq]
            if not ready and not self._closed:
                self._cond.wait(timeout=timeout_s)
                ready = [f for f in self._frames if f.seq > after_seq]
            last_read = ready[-1].seq if ready else after_seq
            is_eof = self._closed and not any(f.seq > last_read for f in self._frames)
            return ready, is_eof


class TurnExecutionHub:
    """统一管理 sync/async 诊断轮次、HITL /resume、按会话或按轮次毫秒级取消及 SSE 缓冲生命周期。"""

    def __init__(self, orchestrator: Any, ttl_seconds: float = 900.0) -> None:
        self._orch = orchestrator
        self._ttl_s = ttl_seconds
        self._lock = threading.Lock()
        self._tokens_by_turn: dict[str, CancellationToken] = {}
        self._active_turn_by_session: dict[str, str] = {}
        self._buffers: dict[str, TurnStreamBuffer] = {}

    def register_turn(
        self,
        *,
        session_id: str,
        analysis_id: str,
        external_token: CancellationToken | None = None,
    ) -> tuple[CancellationToken, TurnStreamBuffer]:
        self._gc_expired_buffers()
        with self._lock:
            running_tid = self._active_turn_by_session.get(session_id)
            if running_tid and running_tid != analysis_id and running_tid in self._tokens_by_turn:
                raise RuntimeError(f"SESSION_TURN_BUSY:{running_tid}")
            tok = external_token or CancellationToken()
            buf = TurnStreamBuffer(analysis_id=analysis_id, session_id=session_id)
            self._tokens_by_turn[analysis_id] = tok
            self._active_turn_by_session[session_id] = analysis_id
            self._buffers[analysis_id] = buf
            return tok, buf

    def unregister_turn(self, *, session_id: str, analysis_id: str) -> None:
        with self._lock:
            self._tokens_by_turn.pop(analysis_id, None)
            if self._active_turn_by_session.get(session_id) == analysis_id:
                self._active_turn_by_session.pop(session_id, None)
            buf = self._buffers.get(analysis_id)
        if buf is not None:
            buf.close()

    def cancel_turn(self, analysis_id: str, reason: str = "用户已停止当前诊断分析") -> bool:
        with self._lock:
            tok = self._tokens_by_turn.get(analysis_id)
        return tok.cancel(reason) if tok is not None else False

    def cancel_session(self, session_id: str, reason: str = "用户已停止当前诊断分析") -> int:
        with self._lock:
            tid = self._active_turn_by_session.get(session_id)
            tok = self._tokens_by_turn.get(tid) if tid else None
        if tok is not None:
            tok.cancel(reason)
            return 1
        return 0

    def get_buffer(self, analysis_id: str) -> TurnStreamBuffer | None:
        with self._lock:
            return self._buffers.get(analysis_id)

    def _gc_expired_buffers(self) -> None:
        now = time.monotonic()
        with self._lock:
            expired = [
                tid
                for tid, b in self._buffers.items()
                if tid not in self._tokens_by_turn and (now - b.created_mono) > self._ttl_s
            ]
            for tid in expired:
                self._buffers.pop(tid, None)
```

---

### 4.3 11 类实时 SSE 事件协议完整规范（`GET /api/turns/{analysis_id}/events`）

- **响应头与心跳**：`Content-Type: text/event-stream; charset=utf-8`、`Cache-Control: no-cache`、`X-Accel-Buffering: no`；超过 `15s` 无新业务帧时自动发送 `: ping <utc_iso>\n\n` 保活。
- **已完成轮次 SQLite 兼容回放**：若请求的 `analysis_id` 已不在内存缓冲（或由 `mode=sync` 同步执行完毕），服务端读取 `rt.db.get_turn(analysis_id)` 按序回放 `status` → `report_ready` → `report`（确保 `tests/test_real_data_e2e.py:122` 的 `"event: report" in sse.text` 100% 通过） → `done`。
- **公共 JSON 信封字段**：所有事件均包含 `seq: int`、`timestamp: str`、`analysis_id: str`、`session_id: str`、`node: str`、`step_no: int`、`elapsed_ms: float`。

| 序号 | SSE `event` 名称 | 发射节点与触发时机 | 核心载荷字段（除公共信封外） | 前端响应动作 |
| --- | --- | --- | --- | --- |
| **1** | `memory_updated` | `interpret_and_update_plan`（M1 背景事实新增/更正时） | `upserted_facts: list[DomainFact]`, `superseded_fact_ids: list[str]`, `active_facts_digest: list[str]`, `ui_step_label: str` | 追加步骤轨迹并刷新顶部 `#contextPlanStrip` 背景事实栏 |
| **2** | `plan_updated` | `interpret_and_update_plan` / `execute_tools`（M2 焦点或步骤演进时） | `plan_id: str`, `plan_action: PlanAction`, `problem_statement: str`, `focus: FocusFrame`, `steps_progress: dict`, `hypothesis_counts: dict`, `ui_focus_summary: str` | 实时更新顶部 `#contextPlanStrip` 焦点摘要与计划进度 |
| **3** | `planner_decision` | `harness_planner`（输出本步调度模式时） | `decision_mode: Literal["REUSE_ONLY","DELTA_QUERY","DISPATCH_TOOLS","REQUEST_HITL","FINISH"]`, `reused_artifact_ids: list[str]`, `planned_calls: list[dict]`, `reasoning_brief: str`, `ui_step_label: str` | 在 `.turn-step-line` 展示“复用因果产物”或具体规划动作 |
| **4** | `tool_started` | `execute_tools`（前置变焦判重放行、调用原子工具前） | `call_id: str`, `tool_name: str`, `op: str`, `evidence_type: str`, `dataset_ids: list[str]`, `target_metrics: list[str]`, `scope_window: str`, `ui_step_label: str` | 高亮当前正在执行的计算/绘图步骤 |
| **5** | `artifact_ready` | `execute_tools`（四联冻结产物落盘或缓存命中后） | `artifact_id: str`, `tool_name: str`, `evidence_type: str`, `grain: str`, `coverage_status: str`, `cache_hit: bool`, `row_count: int`, `has_chart_spec: bool`, `brief_highlights: str`, `tool_latency_ms: float` | 若 `has_chart_spec == true`，**不等报告写完立即在右栏抢先渲染 ECharts 图表** |
| **6** | `gate_loopback` | `closure_gate`（检出必查证据缺失触发回环补证时） | `loop_round: int`, `max_gate_loops: int`, `missing_evidence: list[str]`, `rejection_reasons: list[str]`, `remediation_hint: str`, `remaining_step_budget: int`, `ui_step_label: str` | 以琥珀色语义态在步骤条展示门禁回环补证动作 |
| **7** | `verifier_repair` | `synthesize_and_verify`（拦截未授权裸数字触发自修复时） | `attempt: int`, `max_repairs: int`, `target_field: str`, `diagnostics: list[VerifierDiagnostic]`, `action: str`, `ui_step_label: str` | 以琥珀色语义态展示 `核验自修复 (1/2)` |
| **8** | `hitl_interrupt` | `harness_planner`（调用 `interrupt()` 挂起为 `WAITING_HITL` 时） | `status: "WAITING_HITL"`, `mount_config_hash: str`, `ambiguity_kind: str`, `hitl_prompt: str`, `options: list[dict]` | 在当前回答区渲染行内 `.turn-hitl-block` 澄清选项按钮 |
| **9** | `report_ready` | `synthesize_and_verify`（零幻觉核验通过并完成原子提交后） | `status: str`, `output_mode: str`, `stop_reason: str`, `intent: IntentParseResult`, `report: FinalReport`, `artifacts: list[ArtifactRef]`, `turn_metrics: dict`, `ui_step_label: str` | 中栏收敛展示 `report.chat_summary`，右栏同步完整 `report.rendered_markdown` |
| **10** | `turn_error` | `TurnExecutionHub`（用户取消、挂载漂移或未预期异常时） | `status: Literal["CANCELLED","FAILED","MOUNT_DRIFT_DETECTED"]`, `error_code: str`, `message: str`, `recoverable: bool`, `partial_artifact_ids: list[str]` | 温和渲染已取消或异常恢复引导，保留会话记忆 |
| **11** | `done` | `TurnExecutionHub`（任何流结束的最后必发信标） | `final_status: str`, `total_events: int` | 前端安全关闭 `EventSource`（防止浏览器误判为断网重连） |

**T4（`101是4.9G小区，302是2.6G小区`）典型 SSE 核心帧载荷示例（与第 2/3 章契约 100% 对齐）**：

```json
[
  {
    "seq": 1,
    "event": "memory_updated",
    "analysis_id": "ana_t4_49g26g",
    "session_id": "sess_ta_demo01",
    "node": "interpret_and_update_plan",
    "step_no": 1,
    "elapsed_ms": 182.4,
    "upserted_facts": [
      {
        "fact_id": "fact_101_band",
        "fact_key": "cell:1_101:band",
        "category": "ENTITY_PROFILE",
        "entity_type": "cell",
        "entity_id": "1_101",
        "attribute": "band",
        "value": "4.9GHz",
        "display_text": "101=4.9GHz",
        "status": "ACTIVE",
        "source": "USER_DIALOG"
      },
      {
        "fact_id": "fact_302_band",
        "fact_key": "cell:2_302:band",
        "category": "ENTITY_PROFILE",
        "entity_type": "cell",
        "entity_id": "2_302",
        "attribute": "band",
        "value": "2.6GHz",
        "display_text": "302=2.6GHz",
        "status": "ACTIVE",
        "source": "USER_DIALOG"
      }
    ],
    "superseded_fact_ids": [],
    "active_facts_digest": ["101=4.9GHz", "302=2.6GHz"],
    "ui_step_label": "更新背景知识 (101=4.9GHz, 302=2.6GHz)"
  },
  {
    "seq": 2,
    "event": "plan_updated",
    "analysis_id": "ana_t4_49g26g",
    "session_id": "sess_ta_demo01",
    "node": "interpret_and_update_plan",
    "step_no": 1,
    "elapsed_ms": 195.0,
    "plan_id": "plan_ta_01",
    "plan_action": "SUPPLEMENT_FACTS",
    "problem_statement": "结合 1_101 (4.9GHz) 与 2_302 (2.6GHz) 双频传播损耗特性，复核 SFN 151 处 1_101 taValue 18->74 单边突变的链路预算门限坍塌根因",
    "focus": {
      "stage": "HYPOTHESIS_REFINEMENT",
      "primary_intent": "METRIC_COUPLING",
      "target_metrics": ["taValue"],
      "co_focus_metrics": ["usrRsrp", "preSinr", "cheReliaRho", "srsUeNiDb"],
      "target_cells": ["1_101", "2_302"],
      "wall_time_range": ["01:34:41", "01:35:06"],
      "slot_range": null,
      "event_anchor": {"cell_key": "1_101", "wall_time": "01:34:56.000", "sfn": 151, "value_before": 18, "value_after": 74}
    },
    "steps_progress": {"completed": 4, "total": 4, "current_title": "融合 4.9GHz/2.6GHz 频段路损物理先验重评假设账本"},
    "hypothesis_counts": {"CONFIRMED": 1, "PLAUSIBLE": 1, "FALSIFIED": 3, "OPEN": 0},
    "ui_focus_summary": "taValue · 01:34:41~01:35:06 · SFN 151 · 假设精炼"
  },
  {
    "seq": 3,
    "event": "planner_decision",
    "analysis_id": "ana_t4_49g26g",
    "session_id": "sess_ta_demo01",
    "node": "harness_planner",
    "step_no": 2,
    "elapsed_ms": 218.6,
    "decision_mode": "REUSE_ONLY",
    "reused_artifact_ids": ["art_t3_coup", "art_t3_chart"],
    "planned_calls": [],
    "reasoning_brief": "命中同作用域 SFN 151 耦合与因果图产物，直接零重算进入双频物理合成",
    "ui_step_label": "零重算复用 SFN 151 因果产物 (2 项)"
  }
]
```

---

### 4.4 新增会话工作记忆与调查计划 REST API 契约（`src/srs_agent/app/api_server.py`）

在 `api_server.py` 的 `Sessions & Mounts` 与 `Turns` 路由组之间新增 3 个 REST 端点，赋予工程师对 Agent 工作记忆与调查焦点的完整透明检视与人工干预权：

1. **`GET /api/sessions/{session_id}/memory`** — 获取会话四层工作记忆快照：
   - 直接返回 `SessionWorkingMemory` JSON（顶层含 `session_id`、`memory_version`、`mount_config_hash`、`last_valid_turn_id`、`subject_assertion`、`background`、`active_plan`、`archived_plans`）。
2. **`PATCH /api/sessions/{session_id}/memory/facts`** — 手动增/改/撤回背景事实：
   ```python
   class FactMutationItem(BaseModel):
       op: Literal["upsert", "edit", "retract"]
       fact_id: str | None = None
       raw_text: str = ""                  # 支持紧凑输入如 "101=4.9G" 或自然语言 "101与302共站同覆盖"
       fact_key: str | None = None
       entity_type: Literal["cell", "ue", "site", "dataset", "metric", "session"] = "cell"
       entity_id: str | None = None
       attribute: str | None = None
       value: str | None = None
       category: FactCategory = FactCategory.ENTITY_PROFILE


   class MemoryFactsPatchRequest(BaseModel):
       mutations: list[FactMutationItem] = Field(..., min_length=1, max_length=20)
   ```
   - **语义与不变量**：`raw_text` 未传显式三元组时自动走 `extract_deterministic_domain_facts` 对齐 `cell_key`；修改既有事实时严格执行 `status="SUPERSEDED", superseded_by=new_fact_id`；`op="retract"` 标记 `status="RETRACTED"`；同步回写 `sessions.subject_assertion` 并记录 `logs/feedback.jsonl`（`event="memory_facts_patched", actor="HUMAN_UI"`）；**严禁触碰或清空 `active_plan.focus`**；若当前会话有 `RUNNING` 轮次则返回 `HTTP 409`。
3. **`POST /api/sessions/{session_id}/plan/reset`** — 显式重置焦点范围或切换归档计划：
   ```python
   class PlanResetRequest(BaseModel):
       action: Literal["reset_focus", "new_plan", "switch_plan"] = "reset_focus"
       target_plan_id: str | None = None
   ```
   - `reset_focus`（工作台“重置焦点”按钮触发）：**100% 保留 `M1 background.domain_facts`**，仅将 `active_plan.focus` 的 `wall_time_range / slot_range / rb_range / event_anchor` 清空为 `None` 并置 `focus.stage = InvestigationStage.OBSERVE`；
   - `new_plan`：将当前活跃计划归档至 `archived_plans`（`PAUSED`），开启空白主线，保留 `M1` 背景事实；
   - `switch_plan`：将当前计划归档为 `PAUSED`，按 `target_plan_id` 从 `archived_plans` 原地唤醒历史计划。

---

### 4.5 工作台工作记忆与流式交互设计（严格遵循 `gemini-frontend-design` 规范）

现有工作台（`src/srs_agent/app/static/index.html` 与 `styles.css`）采用 **Architectural Marine-Ink + Signal Cyan（深海墨蓝底色 + 矿物灰表面 + 信号青强调色）** 的三栏 1px 发丝线布局，并已支持中栏精简 `chat_summary` 与右栏详尽 `rendered_markdown` 双层阅读体验。v6.2 新增 UI 严格遵守五项反杂乱纪律：

1. **零嵌套卡片牢笼（Zero Nested Card Cages）**：不在 `.chat-col` 内套浮动圆角盒子；新增的 **`#contextPlanStrip`（上下文与计划条）** 采用与 `.pane-hd` 完全同构的通栏 `1px solid var(--divider)` 发丝线横带，无焦点且无背景事实时自动 `hidden` 零干扰。
2. **零装饰性微章与零按钮墙（Zero Non-Interactive Badges / Zero Button Walls）**：焦点信息（指标、时间窗、`SFN 151`、阶段）采用纯文本加中圆点 `·` 排版，**绝不给非交互文字套胶囊框**；边框仅赋予真正可点击修改/移除的背景事实交互控件 `.cps-fact-ctl` 与归档计划 `<select>`；操作统一使用轻量 `button.link-action`。
3. **严格二字体与 `>= 13px` 三号字阶**：全量复用 `--font-sans`（开启 `tabular-nums`）与 `--font-mono`，首屏最小字号锁定 `var(--text-sm)`（`13px / 0.8125rem`），零 `11px / 12px` 微字。
4. **零虚假遥测与零破折号文案**：SSE 流式步骤条 `.turn-step-line` 使用实义动词短语与单向 `→` 串联（当前步信号青 `var(--accent)`，门禁回环/核验自修复琥珀色 `var(--status-warn)`）；前端生成文案零破折号。
5. **显式过渡动效卫生**：仅对 `background-color / color / border-color` 声明过渡，**零 `transition: all`**，完整继承 `@media (prefers-reduced-motion: reduce)`。

#### 4.5.1 `#contextPlanStrip` 精确 DOM 结构（插入 `index.html` `.chat-col > .pane-hd` 下方）

```html
      <!-- 会话工作记忆与活跃调查计划通栏发丝线条（无焦点且无背景事实时自动隐藏） -->
      <div class="context-plan-strip" id="contextPlanStrip" hidden aria-label="当前调查焦点与已记录背景">
        <div class="cps-row" id="cpsFocusRow">
          <div class="cps-focus-text">
            <span class="cps-label">焦点:</span>
            <span class="cps-focus-val" id="cpsFocusSummary">全局范围</span>
          </div>
          <div class="cps-actions">
            <select id="cpsPlanSelect" class="cps-plan-select" hidden onchange="switchArchivedPlan(this.value)" aria-label="切换会话调查计划"></select>
            <button type="button" class="link-action" id="cpsStepsToggleBtn" hidden onclick="togglePlanDrawer()" aria-expanded="false">计划 0/0 ▾</button>
            <button type="button" class="link-action" id="cpsResetFocusBtn" hidden onclick="resetSessionFocus()" title="清空局部时间窗与事件锚点，保留已记录背景事实">重置焦点</button>
          </div>
        </div>

        <div class="cps-row" id="cpsFactsRow">
          <div class="cps-facts-wrap">
            <span class="cps-label">已记录背景:</span>
            <div class="cps-facts-list" id="cpsFactsList"></div>
            <form class="cps-fact-form" id="cpsFactForm" hidden onsubmit="submitInlineFact(event)">
              <input id="cpsFactInput" type="text" placeholder="如 101=4.9G 或 101与302共站" aria-label="输入背景知识" />
              <button type="submit" class="link-action">保存</button>
              <button type="button" class="link-action" style="color:var(--text-muted);" onclick="closeInlineFactForm()">取消</button>
            </form>
          </div>
          <button type="button" class="link-action" id="cpsAddFactBtn" onclick="openInlineFactForm()">+ 补充</button>
        </div>

        <div class="cps-drawer" id="cpsPlanDrawer" hidden></div>
      </div>
```

#### 4.5.2 前端记忆渲染与 11 事件 SSE 流消费核心逻辑（与 `SessionWorkingMemory` 契约 100% 对齐）

```javascript
let activeEventSource = null;
let activeStreamingTurnId = null;
let sessionMemoryState = null;

async function loadSessionMemory(sid) {
  if (!sid) return;
  try {
    sessionMemoryState = await api(`/api/sessions/${encodeURIComponent(sid)}/memory`);
    renderContextPlanStrip(sessionMemoryState);
  } catch (_) {}
}

function renderContextPlanStrip(mem) {
  const strip = document.getElementById("contextPlanStrip");
  if (!strip || !mem) return;
  const facts = (mem.background?.domain_facts || []).filter(f => f.status === "ACTIVE");
  const plan = mem.active_plan;
  const focus = plan?.focus || {};
  const hasScopedFocus = Boolean(
    (focus.target_metrics && focus.target_metrics.length) ||
    focus.wall_time_range ||
    focus.slot_range ||
    focus.event_anchor
  );

  if (!facts.length && !hasScopedFocus && !(mem.archived_plans || []).length) {
    strip.hidden = true;
    return;
  }
  strip.hidden = false;

  const parts = [];
  if (focus.target_metrics?.length) parts.push(focus.target_metrics.slice(0, 3).join("/"));
  if (focus.wall_time_range && (focus.wall_time_range[0] || focus.wall_time_range[1])) {
    parts.push(`${focus.wall_time_range[0] || "起点"}~${focus.wall_time_range[1] || "终点"}`);
  } else if (focus.slot_range) {
    parts.push(`slot ${focus.slot_range[0]}~${focus.slot_range[1]}`);
  }
  if (focus.event_anchor?.sfn != null) parts.push(`SFN ${focus.event_anchor.sfn}`);
  const stageMap = {
    OBSERVE: "全局观测",
    LOCALIZE: "异常定位",
    CAUSAL_DEEP_DIVE: "因果深挖",
    HYPOTHESIS_REFINEMENT: "假设精炼"
  };
  if (focus.stage && stageMap[focus.stage]) parts.push(stageMap[focus.stage]);
  document.getElementById("cpsFocusSummary").textContent = parts.join(" · ") || "全局范围";
  document.getElementById("cpsResetFocusBtn").hidden = !(focus.wall_time_range || focus.slot_range || focus.event_anchor);

  const listEl = document.getElementById("cpsFactsList");
  listEl.innerHTML = facts.length
    ? facts.map(f => {
        const label = f.display_text || f.raw_statement || `${f.fact_key}=${f.value}`;
        const safeId = escapeHtml(f.fact_id);
        return `<span class="cps-fact-ctl">` +
          `<button type="button" class="cps-fact-edit-btn" onclick="startEditFact('${safeId}')" title="点击修改该背景知识">${escapeHtml(label)}</button>` +
          `<button type="button" class="cps-fact-del-btn" onclick="retractMemoryFact('${safeId}')" title="撤回该背景知识" aria-label="撤回">×</button>` +
          `</span>`;
      }).join("")
    : '<span style="color:var(--text-muted);">暂未声明特定频段或组网背景</span>';
}

function consumeTurnSSE(analysisId, entryBundle) {
  return new Promise((resolve) => {
    const steps = [];
    const pushStep = (label, kind = "normal") => {
      if (!label || (steps.length && steps[steps.length - 1].label === label)) return;
      steps.push({ label, kind });
      entryBundle.renderSteps(steps);
    };

    const es = new EventSource(`/api/turns/${encodeURIComponent(analysisId)}/events`);
    activeEventSource = es;

    es.addEventListener("memory_updated", (e) => {
      const d = JSON.parse(e.data);
      pushStep(d.ui_step_label || "更新背景知识");
      loadSessionMemory(activeSessionId);
    });
    es.addEventListener("plan_updated", (e) => {
      const d = JSON.parse(e.data);
      if (d.ui_focus_summary) document.getElementById("cpsFocusSummary").textContent = d.ui_focus_summary;
      document.getElementById("contextPlanStrip").hidden = false;
    });
    es.addEventListener("planner_decision", (e) => {
      const d = JSON.parse(e.data);
      pushStep(d.ui_step_label || "规划诊断步骤");
    });
    es.addEventListener("tool_started", (e) => {
      const d = JSON.parse(e.data);
      pushStep(d.ui_step_label || `执行 ${d.tool_name}`);
    });
    es.addEventListener("artifact_ready", (e) => {
      const d = JSON.parse(e.data);
      if (d.has_chart_spec && d.artifact_id) {
        const myChartSeq = ++chartLoadSeq;
        renderChartArtifact(d.artifact_id, turnLoadSeq, myChartSeq);
      }
    });
    es.addEventListener("gate_loopback", (e) => {
      const d = JSON.parse(e.data);
      pushStep(d.ui_step_label || "门禁回环补证", "repair");
    });
    es.addEventListener("verifier_repair", (e) => {
      const d = JSON.parse(e.data);
      pushStep(d.ui_step_label || `核验自修复 (${d.attempt}/${d.max_repairs})`, "repair");
    });
    es.addEventListener("hitl_interrupt", (e) => {
      entryBundle.renderHitl(JSON.parse(e.data));
    });
    es.addEventListener("report_ready", (e) => {
      const d = JSON.parse(e.data);
      pushStep(d.ui_step_label || "零幻觉核验通过");
    });
    es.addEventListener("turn_error", (e) => {
      const d = JSON.parse(e.data);
      renderStreamingTurnError(entryBundle, d.message || d.status, d.status === "CANCELLED");
    });
    const finalizeStream = async () => {
      es.close();
      activeEventSource = null;
      activeStreamingTurnId = null;
      setStreamingUiBusy(false);
      await Promise.all([loadTurns(), loadSessionMemory(activeSessionId)]);
      resolve();
    };
    es.addEventListener("done", finalizeStream);
    es.onerror = finalizeStream;
  });
}
```

#### 4.5.3 `src/srs_agent/app/static/styles.css` 增量样式规约（严格 `>= 13px` 与显式过渡）

```css
.context-plan-strip {
  padding: 8px 16px;
  background: var(--bg-canvas);
  border-bottom: 1px solid var(--divider);
  display: flex;
  flex-direction: column;
  gap: 6px;
  flex-shrink: 0;
  font-size: var(--text-sm); /* 13px (0.8125rem), zero <13px micro-text */
}

.cps-row {
  display: flex;
  align-items: center;
  justify-content: space-between;
  gap: 10px;
  flex-wrap: wrap;
}

.cps-fact-ctl {
  display: inline-flex;
  align-items: center;
  gap: 4px;
  padding: 1px 7px;
  border-radius: 5px;
  border: 1px solid var(--divider-strong);
  background: var(--bg-surface);
  color: var(--text-secondary);
  font-size: var(--text-sm);
  font-variant-numeric: tabular-nums;
  transition: border-color var(--t-fast) var(--ease-out), color var(--t-fast) var(--ease-out), background-color var(--t-fast) var(--ease-out);
}

.turn-step-line {
  display: flex;
  align-items: center;
  flex-wrap: wrap;
  gap: 4px 6px;
  font-size: var(--text-sm);
  color: var(--text-muted);
  font-variant-numeric: tabular-nums;
}

.turn-step-node.is-current { color: var(--accent); font-weight: 600; }
.turn-step-node.is-repair  { color: var(--status-warn); font-weight: 600; }

.turn-hitl-block {
  padding: 10px 14px;
  border-left: 2.5px solid var(--status-warn);
  background: var(--bg-subtle);
  display: flex;
  flex-direction: column;
  gap: 8px;
}
```

---

## 第 5 章 全链路可观测性、多轮轨迹评测体系、四批次落盘路线图与 AI Agent 能力矩阵

### 5.1 全链路可观测性升级：`turn_metrics` 口径、`contextvars` Token 计量与 `agent_trace.jsonl`

1. **`turn_metrics` 完整 schema（与第 2.5.2 节 `_migrate_v62_columns` 100% 对齐）**：

| 列名 | 类型与默认值 | 来龙去脉 | 采集口径与可观测价值 |
| --- | --- | --- | --- |
| `analysis_id` | `TEXT PRIMARY KEY` | 既有 | 关联 `analysis_turns.analysis_id` |
| `session_id` | `TEXT NOT NULL` | 既有 | 会话聚合主键 |
| `primary_intent` | `TEXT` | 既有 | 最终生效的 `PrimaryIntent` |
| `plan_id` | `TEXT DEFAULT ''` | **v6.2 新增** | 归属的 `InvestigationPlan.plan_id` |
| `plan_action` | `TEXT DEFAULT ''` | **v6.2 新增** | 5 类 `PlanAction` 枚举值 |
| `total_steps` | `INTEGER DEFAULT 0` | 既有 | 本轮实际执行的原子工具调用步数（`REUSE_ONLY` 轮次为 `0`） |
| `reused_artifact_cnt` | `INTEGER DEFAULT 0` | **v6.2 新增** | 跨轮直接从 `ArtifactIndex` 零重算复用的产物数量 |
| `cache_hits` | `INTEGER DEFAULT 0` | **v6.2 修复** | 真实累加 `ToolRuntime._cache` 进程内查询指纹命中数（终结硬编码 `0`） |
| `gate_rejections` | `INTEGER DEFAULT 0` | 既有兼容 | 等于 `gate_loopbacks`，保持 `/api/logs/summary` 向后兼容 |
| `gate_loopbacks` | `INTEGER DEFAULT 0` | **v6.2 新增** | `closure_gate` 触发 `LOOPBACK_TO_PLANNER` 的回环补证轮数 |
| `verifier_repairs` | `INTEGER DEFAULT 0` | **v6.2 新增** | `synthesize_and_verify` 触发 `verifier.py` 自修复重试次数（`0..2`） |
| `llm_calls` | `INTEGER DEFAULT 0` | **v6.2 新增** | 本轮实际发起的 `InternalLLMClient.chat_json` 调用次数（离线模式为 `0`） |
| `llm_tokens_in` | `INTEGER DEFAULT 0` | **v6.2 新增** | 本轮累计 Prompt Tokens（源自 `usage.prompt_tokens`） |
| `llm_tokens_out` | `INTEGER DEFAULT 0` | **v6.2 新增** | 本轮累计 Completion Tokens（源自 `usage.completion_tokens`） |
| `turn_status` | `TEXT DEFAULT 'COMPLETED'` | **v6.2 新增** | `COMPLETED / COMPLETED_FACT_ONLY / PARTIAL_BUDGET / WAITING_HITL / CANCELLED / FAILED` |
| `output_mode` | `TEXT DEFAULT ''` | 既有 | `CONCLUSIVE / FACT_ONLY_NEED_EXPERT / PARTIAL_BUDGET` |
| `latency_ms` | `REAL DEFAULT 0.0` | 既有 | 端到端墙钟耗时（毫秒） |

2. **兼容既有 Mock LLM 测试桩的无侵入 Token 采集机制**：
   - 既有单测中存在多个仅实现 `chat_json(system_prompt, user_prompt) -> dict` 的轻量 Mock 类（如 `tests/test_real_data_e2e.py` 的 `_MisbehavingLLM`、`tests/test_v61_all_fixes.py` 的 `_BadChatSummaryGoodReportLLM`）。
   - 因此 **严禁更改 `chat_json` 的返回值签名**！在 `src/srs_agent/logging_ctx.py` 中新增基于 `contextvars` 的轮次级计量器 `record_llm_usage(prompt_tokens, completion_tokens)`，由 `src/srs_agent/llm/client.py`（`InternalLLMClient.chat_json` 读取响应 `body.get("usage")`）在内部自动上报，100% 兼容全部 Mock 测试桩。
3. **`logs/agent_trace.jsonl` 标准化脱敏轨迹事件谱系**：
   继续通过 `StructuredLogger.emit("agent_trace", ...)` 执行序列化前递归脱敏（`mask_sensitive_obj`），标准化输出 `input_interpreted`、`planner_decided`、`semantic_dedup_evaluated`、`closure_gate_evaluated`、`verifier_checked`、`verifier_repair_triggered`、`mount_drift_blocked` 与 `turn_completed / turn_cancelled / turn_failed`。

---

### 5.2 多轮轨迹与智能体闭环评测套件（`evals/multi_turn_golden.jsonl` + `evals/run_multiturn_eval.py`）

在 100% 保持既有 **30 条单轮十类意图黄金集（`evals/golden_dataset.jsonl` + `evals/run_eval.py`）** 绿灯门禁的基础上，新增 **6 大多轮与闭环故障注入黄金轨迹（共 18 个轮次步）**：

| 场景 ID | 场景名称与测试目标 | 逐轮输入序列 | CI 确定性硬断言（Hard Assertions） |
| --- | --- | --- | --- |
| **`MT01`** | **T1→T4 双频（4.9G/2.6G）物理背景补充与防退化** *(本次核心实测痛点回归)* | **T1**: `"这个用户的ta变化怎么样"`<br>**T2**: `"01:34:54～01:34:56内是否存在一个小区的ta突变，另外一个小区没有的现象，是怎么变化的"`<br>**T3**: `"Sfn 151这次突变有什么关联指标一起变化了吗能说明什么问题"`<br>**T4**: `"101是4.9G小区，302是2.6G小区"` | **T1** `INIT_OR_SWITCH_PLAN / OBSERVE` → **T2** `NARROW_SCOPE / LOCALIZE` 检出 `1_101` `SFN 151` `18->74` → **T3** `DEEPEN_INVESTIGATION / CAUSAL_DEEP_DIVE` 锁定 `("01:34:41", "01:35:06")` 且 `H1 CONFIRMED` → **T4** `plan_action == "SUPPLEMENT_FACTS"`, `focus.stage == "HYPOTHESIS_REFINEMENT"`，**焦点保持硬断言**：`focus.event_anchor.sfn == 151` 且 `focus.wall_time_range == ("01:34:41", "01:35:06")`（严禁退化为全时段 `METRIC_OBSERVE`！）；`M1` 含 `cell:1_101:band=4.9GHz` 与 `cell:2_302:band=2.6GHz`；`reused_artifact_cnt >= 1`；`chat_summary` 与 `rendered_markdown` 融合 `4.9G/2.6G` 路损解释且 `verifier.py` **0 误杀、0 幻觉**。 |
| **`MT02`** | **T5 正交话题切换归档 + T6 自动重激活与事实链式纠偏** | *(接续 MT01 T4)*<br>**T5**: `"先看下整份数据的SPF特性生效比例和未生效原因"`<br>**T6**: `"回到刚才SFN 151那个TA突变，更正一下302是2.1G小区，重新评估下结论"` | **T5**: `plan_action == "INIT_OR_SWITCH_PLAN"`，原 `plan_ta_01` 迁入 `archived_plans(PAUSED)`，新计划 `primary_intent == "FEATURE_AUDIT"` 且 `wall_time_range is None`；`M1` 频段事实跨计划保留。<br>**T6**: 自动从 `archived_plans` 唤醒 `plan_ta_01`（恢复 `SFN 151` 焦点与 `artifact_index`），旧事实 `2.6GHz` 置 `status="SUPERSEDED", superseded_by=new_id`，新事实 `2.1GHz` 置 `ACTIVE`，结论更新为 `2.1G` 且无 `2.6G` 残留断言。 |
| **`MT03`** | **Closure Gate 缺混杂因子自动回环补证（Self-Loop）** | 双数据集 A/B 挂载，注入首轮故意漏调 `check_confounders` 的受控规划桩：<br>**T1**: `"对比A组和B组两个版本的usrRsrp与srsUeNiDb性能差异"` | 首轮 `closure_gate` 返回 `LOOPBACK_TO_PLANNER(missing_evidence=["confounder_check"])` → `harness_planner` 自动补调 `compute_stats(op="check_confounders")` → `turn_metrics.gate_loopbacks == 1`，最终产物齐备 `COMPLETED`。 |
| **`MT04`** | **Verifier 裸数字幻觉拦截与有界自修复（Self-Repair）** | 注入首轮合成夹带未核验裸数字 `"平均RSRP恶化 19.88 dB"` 的受控合成桩：<br>**T1**: `"分析101小区SFN 151附近taValue与usrRsrp的联动关系"` | 首轮被 `verifier.py` 捕获 `'19.88'` → 触发自修复 `turn_metrics.verifier_repairs == 1` → 定稿 `'19.88'` **0 残留**；子用例验证连续 2 次违规时无缝回退确定性双层模板，保证 `numeric_hallucination_rate == 0.0`。 |
| **`MT05`** | **LangGraph HITL `interrupt/resume` 挂载漂移门禁与记忆保持** | 单集挂载，先声明 `"测试终端是车载拉网CPE"` 再问 `"对比两份数据的NI差异"` 触发 `WAITING_HITL` | 分支 A（挂起期间新增挂载 B 组）：`/resume` 返回 `MOUNT_DRIFT_DETECTED` 拦截；分支 B（仅改数据集展示别名，哈希不变）：`/resume` 绑定 `CancellationToken` 与 `SessionWorkingMemory` 顺利完成且 `车载拉网CPE` 事实不丢失。 |
| **`MT06`** | **显式全局重置（`RESET_SCOPE`）与 M1 背景事实解耦** | **T1**: `"101与302共站同扇区，看下01:34:54~01:34:56的taValue突变"`<br>**T2**: `"回到全时段看下整份数据的usrRsrp整体分布"` | **T2**: `plan_action == "RESET_SCOPE"`，`wall_time_range` 清空为 `None` 扫描全量样本，但 `M1` 中的 `101与302共站同扇区` 事实 **100% 保持 `ACTIVE`**。 |

**五大定量评测指标与 CI 准入硬门禁（`evals/run_multiturn_eval.py`）**：

1. **焦点保持率（`FocusRetentionRate`）**：在所有 `DEEPEN_INVESTIGATION` 与 `SUPPLEMENT_FACTS` 轮次中，`focus.wall_time_range` 与 `focus.event_anchor` 精确保持的比率 —— **CI 硬门禁：`== 1.00`（100%）**。
2. **背景事实有效利用率（`FactUtilizationRate`）**：背景陈述既准确持久化至 `M1`（含 `superseded_by` 纠偏正确），又实质反映在归因报告中的比率 —— **CI 硬门禁：离线 `== 1.00`，在线 LLM `>= 0.95`**。
3. **跨轮产物复用命中率（`ArtifactReuseHitRate`）**：可复用轮次中 `turn_metrics.reused_artifact_cnt >= expected_min` 的比率 —— **CI 硬门禁：离线 `== 1.00`，在线 LLM `>= 0.90`**。
4. **门禁回环自愈率 & 核验自修复收敛率**：在 `MT03` 与 `MT04` 故障注入下的自愈收敛比率 —— **CI 硬门禁：`== 1.00`**。
5. **数值幻觉泄漏率（`NumericHallucinationRate`）**：评测器在编排器外部独立二次调用 `verify_claims_against_artifacts` + `render_and_verify_direct_answer` 对抗复核 `chat_summary` 与 `rendered_markdown` —— **CI 红线硬门禁：`== 0.0%`（任何 `> 0` 直接 `SystemExit(1)`）**。

---

### 5.3 四批次（Batch A ~ Batch D）零回归实施路线图与全文件变更清单

#### 5.3.1 `pyproject.toml` 依赖升级（`6.1.0` → `6.2.0`）

将原置于可选 `llm` 组的 `langgraph>=0.2.0` 提升为核心依赖，并引入轻量 `langgraph-checkpoint-sqlite>=2.0.0`（保留第 3.3 节 `MemorySaver` 离线沙箱优雅降级机制）：

```toml
[project]
name = "srs-agent"
version = "6.2.0"
description = "5G NR SRS 基带智能诊断 Agent (BesaMasterV6)"
readme = "README.md"
requires-python = ">=3.11"
dependencies = [
    "duckdb>=1.2.0",
    "fastapi>=0.115.0",
    "jinja2>=3.1.0",
    "langgraph>=0.2.0",
    "langgraph-checkpoint-sqlite>=2.0.0",
    "pydantic>=2.7.0",
    "python-multipart>=0.0.9",
    "pyyaml>=6.0.1",
    "uvicorn>=0.30.0",
]
```

#### 5.3.2 四批次渐进交付拓扑与每批独立绿灯门禁

```mermaid
flowchart LR
    BA["Batch A: 4层工作记忆契约与SQLite持久化 (schemas + memory + metadata_db)"] --> BB["Batch B: LangGraph 5节点环图 + Harness + 离线同构规划 (state + redlines + offline_planner + harness_nodes)"]
    BB --> BC["Batch C: RF频段/事实豁免核验器 + <=2轮自修复环 + T1->T4闭环 (verifier + synthesizer + templates_by_intent)"]
    BC --> BD["Batch D: 双模异步SSE中枢 + 工作台记忆条UI + 多轮轨迹评测 (turn_runner + api_server + SPA + run_multiturn_eval)"]
```

- **每批次合入准出红线（Per-Batch DoD）**：每个 Batch 独立提交前必须同时通过 `srs-agent validate`、`pytest -q`（**全部 43 个既有测试 + 本批新增单测 100% 绿灯**）以及 `python evals/run_eval.py`（30/30 单轮黄金集 100% 通过）。
- **Batch A（记忆与持久化底座）**：合入 `schemas.py` 第 2.3 节模型、新建 `agent/memory.py`、升级 `config.py` 与 `data/metadata_db.py`（`session_facts`、`investigation_plans`、`_migrate_v62_columns`、`list_valid_turns`、`recover_stale_running_turns`），交付 `tests/test_v62_memory_and_plan.py`。
- **Batch B（LangGraph 环图与 Harness 内核）**：升级 `pyproject.toml`、新建 `agent/{state.py,redlines.py,input_interpreter.py,offline_planner.py,context_assembler.py,harness_nodes.py}`、升级 `agent/gate.py` 与 `tools/registry.py`、将 `agent/intent_router.py` 与 `agent/graph.py` 平滑切换为兼容门面，交付 `tests/test_v62_langgraph_harness.py`。
- **Batch C（射频豁免核验器与双层自修复合成）**：升级 `verifier.py`（RF 频段/前置小区号/上下文绑定事实复合豁免 + `diagnose_template_against_claims`）、升级 `llm/client.py` 与 `logging_ctx.py` Token 计数、拆出 `reporting/templates_by_intent.py` 并新建 `agent/synthesizer.py`（全意图双层受控合成 + `max_repairs=2` 自修复环），交付 `tests/test_v62_t1_t4_and_verifier_repair.py`。
- **Batch D（双模异步 SSE、工作台记忆条与多轮评测套件）**：新建 `app/turn_runner.py`、升级 `app/api_server.py`（`?mode=sync|async`、11 类事件 SSE、3 个记忆 REST API）与 `app/cli.py`（`eval-multiturn`）、升级 `app/static/{index.html,styles.css}`（`#contextPlanStrip` + `.turn-step-line` + `.turn-hitl-block`，通过 `node --check` 与 CSS 静态规范扫描）、新建 `evals/{multi_turn_golden.jsonl,run_multiturn_eval.py}` 与 `tests/test_v62_sse_and_workbench.py`。

#### 5.3.3 全仓库文件级新建 / 修改 / 兼容瘦身 / 冻结免改全景对照表

| 仓库文件路径 | 变更类型 | 所属批次 | 核心变更职责说明 |
| --- | --- | --- | --- |
| `pyproject.toml` | **修改** | Batch B | 版本升至 `6.2.0`；将 `langgraph>=0.2.0` 与 `langgraph-checkpoint-sqlite>=2.0.0` 纳入核心依赖 |
| `src/srs_agent/config.py` | **修改** | Batch A | 保留 `sqlite_path`（`srs_agent.sqlite`），新增只读属性 `checkpoint_sqlite_path`（`langgraph_checkpoints.sqlite`） |
| `src/srs_agent/schemas.py` | **修改** | Batch A | 新增第 2.3 节 4 层工作记忆、`PlanAction`、`InvestigationStage`、`InputInterpretationResult` 等 Pydantic v2 契约 |
| `src/srs_agent/data/metadata_db.py` | **修改** | Batch A | 新增 `session_facts` 与 `investigation_plans` 表、幂等 `_migrate_v62_columns`、`list_valid_turns()`、`recover_stale_running_turns()` 及记忆读写事务 |
| `src/srs_agent/agent/memory.py` | **新建** | Batch A | 纯 Python 确定性归约器 `apply_interpretation_to_memory`、`superseded_by` 纠错链、I1～I5 防退化不变量守卫、M3 归档与自动重激活 |
| `src/srs_agent/agent/state.py` | **新建** | Batch B | `AgentGraphState`、`PlannedToolCall`、`PlannerDecision`、`GateOutcome`、`VerifierDiagnostic` 及保 `tool_call_id` 折叠 Reducers |
| `src/srs_agent/agent/redlines.py` | **新建** | Batch B | RL-1～RL-6 前置/后置确定性安全红线（框选直通、控制提取、超域 OOS、时钟算术、A/B 基数防误判、单调焦点锁） |
| `src/srs_agent/agent/input_interpreter.py` | **新建** | Batch B | 在线 LLM 结构化语义输入解释器（单次 JSON 联合产出 `facts_to_upsert` + `plan_action` + `FocusDelta`） |
| `src/srs_agent/agent/offline_planner.py` | **新建** | Batch B | `llm_client.is_live == False` 时的计划感知确定性规划与频段/拓扑事实抽取器（保障离线 T1→T6 同构零退化） |
| `src/srs_agent/agent/context_assembler.py` | **新建** | Batch B | 四段式 Token 预算化（1.2k~2.2k）上下文装配器（置顶记忆头 + `ArtifactIndex` + 按需单剧本/因果图披露 + 折叠轨迹） |
| `src/srs_agent/agent/harness_nodes.py` | **新建** | Batch B | LangGraph 5 节点核心函数与条件边路由函数实现（含 `get_stream_writer()` 细粒度事件发射） |
| `src/srs_agent/agent/gate.py` | **修改** | Batch B | 保留 `GateDecision / evaluate_closure_gate` 兼容导出；激活前置 `window_slots` 变焦判重并新增三态环路 `evaluate_cyclic_closure_gate` |
| `src/srs_agent/tools/registry.py` | **轻量增强** | Batch B | `ToolRuntime` 新增 `check_or_get_cached()` 真实累计 RAM `query_fingerprint` 命中次数 |
| `src/srs_agent/agent/intent_router.py` | **兼容瘦身** | Batch B | 内部委托 `redlines.py` + `input_interpreter.py` / `offline_planner.py`，保留 `parse_intent_two_stage()` 兼容既有单测 |
| `src/srs_agent/reporting/templates_by_intent.py` | **拆出新建** | Batch C | 抽离原 `graph.py` 确定性报告模板，新增 `build_supplement_facts_refinement_template` 支撑离线与兜底双层输出 |
| `src/srs_agent/agent/synthesizer.py` | **新建** | Batch C | 全意图受控 `{{claim:id}}` 双层 LLM 合成（融合 `M1` 物理背景与 `M2` 假设账本）+ `max_repairs=2` 自修复环 |
| `src/srs_agent/agent/graph.py` | **重构瘦身** | Batch B/C | 装配五节点 `StateGraph` + `SqliteSaver` + `resume_hitl_turn_safely`，保留 `SRSOrchestrator` 与 `fold_old_tool_messages` 100% 向后兼容门面 |
| `src/srs_agent/verifier.py` | **修改** | Batch C | 新增 `_RF_BAND_AND_PREFIX_ENTITY_PATTERNS`、`build_contextual_domain_fact_patterns`（封堵统计单位伪造）及 `diagnose_template_against_claims` |
| `src/srs_agent/llm/client.py` | **修改** | Batch C | `InternalLLMClient.chat_json` 内部通过 `contextvars` 无侵入上报 `usage` Token 消耗 |
| `src/srs_agent/logging_ctx.py` | **修改** | Batch C | 新增轮次级 LLM 调用与 Token `contextvars` 累加器 |
| `src/srs_agent/app/turn_runner.py` | **新建** | Batch D | `TurnExecutionHub` + `TurnStreamBuffer`：统一管理全状态落库、DuckDB 强取消与 256 帧有界重放 SSE 缓冲 |
| `src/srs_agent/app/api_server.py` | **修改** | Batch D | 启动调用 `recover_stale_running_turns()`；升级 `/turns`、`/resume` 双模与 11 事件 `/events`；新增 `/memory`、`/memory/facts`、`/plan/reset` |
| `src/srs_agent/app/cli.py` | **修改** | Batch D | 新增 `srs-agent eval-multiturn` CLI 命令 |
| `src/srs_agent/app/static/{index.html,styles.css}` | **修改** | Batch D | 新增通栏发丝线 `#contextPlanStrip`、流式 `.turn-step-line`、`artifact_ready` ECharts 抢先渲染与 `.turn-hitl-block` |
| `evals/{multi_turn_golden.jsonl,run_multiturn_eval.py}` | **新建** | Batch D | 6 大多轮与闭环故障注入轨迹数据集及 5 项量化 CI 硬门禁运行器 |
| `tests/test_v62_*.py` *(4 个测试文件)* | **新建** | Batch A~D | 分批次交付单元、状态图环路、T1→T4 频段融合及异步 SSE 端到端回归测试 |
| `src/srs_agent/data/{etl_srs.py,etl_l2_537.py,duckdb_session.py,waveform.py,joint_l1_l2.py,...}`、`src/srs_agent/tools/{inspect_schema.py,compute_stats.py,analyze_series.py,render_chart.py,drilldown_and_sql.py,search_knowledge.py,joint_analysis.py}`、`safe_sql.py`、`cancel.py`、`knowledge_assets/**` | **100% 冻结免改** | — | Layer 1 极速 ETL 与内存 DuckDB、Layer 2 `6+1` 原子工具、SQL 安全沙箱、C++ 取消原语与全部知识 YAML/MD 零改动保留 |

---

### 5.4 面向无线/基带专家转型 AI Agent 系统工程师的核心能力映射矩阵

对于从 **5G 无线/基带算法与系统研发** 迈向 **高级 AI Agent 系统工程师（Senior AI Agent / LLM Systems Engineer）** 的工程作品集与架构设计纵深展示，BesaMaster v6.2 构建了具有极高区分度的五维技术壁垒：

| AI Agent 核心工程能力域 | BesaMaster v6.2 对应架构载体 | 解决的真实高难度工程问题（核心作品集叙事锚点） | 对标工业界前沿范式 |
| --- | --- | --- | --- |
| **1. 上下文工程与分层持久化记忆**<br>*(Context Engineering & Layered Memory)* | 4 层 `SessionWorkingMemory`（M1 实体键控 `superseded_by` + M2 单调 `FocusFrame/HypothesisLedger` + M3 归档重激活）+ 4 段式 `ContextAssembler` + 保 `tool_call_id` 折叠 | 终结多轮对话“全量历史拼接 Token 爆炸”与“正则补丁导致 T4 补充 `101=4.9G` 丢失 `SFN 151` 焦点退化回全局统计”的双重顽疾；从根源避免开源推理引擎 `tool_call_id` 失配 `HTTP 400`。 | Claude Code / Manus 持久化 Todo Plan + Pinned Working Memory + Progressive Disclosure |
| **2. 有状态环图编排与异步流式运行时**<br>*(Stateful Cyclic Graph & Streaming Runtime)* | LangGraph 5 节点有状态环图 + 双 SQLite 物理隔离（`srs_agent.sqlite` vs `langgraph_checkpoints.sqlite`）+ 原生 `interrupt()/Command(resume=...)` + `mount_config_hash` 乐观锁 + `TurnExecutionHub` 256 帧重放 SSE | 将线性脚本升级为支持动态重规划、门禁回环补证、人工澄清防配置漂移与 `<50ms` DuckDB 原生 `con.interrupt()` 强中断的生产级有状态运行时，且保持 43 个同步测试 100% 零破坏兼容。 | LangGraph Production Checkpointing + 乐观并发控制（OCC）+ 断点续传响应式 SSE |
| **3. 工具沙箱、语义判重与算力治理**<br>*(Tool Harness & Compute Governance)* | `6+1` 正交 DuckDB 原子工具 + `safe_sql.py` 禁外部访问沙箱 + 前置变焦感知 `SemanticDedupGuard`（`<0.5x/>2.0x` 放行）+ `ArtifactIndex` 三档跨轮零重算复用 | 在 4,186 列超宽基带 CSV 上杜绝大模型写脏 SQL 扫崩内存、同窗口死循环重试与多轮追问重复扫盘，将 T4 背景事实补充轮次的数据库 I/O 降至 `0 ms`。 | Cursor / OpenAI Tool Harness + 语义查询指纹缓存与有界预算治理 |
| **4. 神经符号真值核验与受控自修复**<br>*(Neuro-Symbolic Oracle & Self-Repair)* | `claimable_metrics` 预展开目录 + `{{claim:id}}` 符号化回填 + `verifier.py` 射频频段/上下文绑定事实复合豁免 + `max_repairs=2` `Verify-Repair` 闭环 + 确定性双层模板安全底板 | 破解工业级诊断“既要大模型融合 `4.9G vs 2.6G` 无线传播物理灵活推演，又要求统计数字 `0.0%` 幻觉且严防借背景数字伪造统计指标”的核心悖论。 | Neuro-Symbolic Grounding + Verification-Guided Generation (Generate-Verify-Repair) |
| **5. 轨迹级故障注入评测与脱敏可观测性**<br>*(Trajectory Evals & Sanitized Telemetry)* | 30 例单轮黄金集 + 6 大多轮/故障注入轨迹集（`run_multiturn_eval.py`）+ `contextvars` 无侵入 Token 计量 + 前置递归脱敏 `StructuredLogger` | 建立不依赖主观肉眼审查的 CI 确定性质量门禁（量化考核焦点保持率、产物复用率、门禁自愈率与 `0.0%` 幻觉红线），支撑模型与 Prompt 持续演进零回退。 | Agent Trajectory Evals + Fault-Injection Oracles + Production Telemetry |
