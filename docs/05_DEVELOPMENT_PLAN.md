# 05. 5G NR SRS 基带智能诊断 Agent 分阶段分批开发计划书

版本基线：v6.1（严格对齐 `00`～`04` 架构设计分册与已落地的跨层契约代码）  
规划原则：**确定性底座先行、垂直切片增量交付、契约锁死并行开发、每批次可独立验收演示**  
建议周期：全量 5 大阶段（含前置准备 Batch 0 + 11 个正式开发批次），按 **3～4 人精干团队** 估算约 **11～13 周** 完成全部单源闭环与 L2 537 跨层扩展（其中 **第 4 周末** 交付一线可用的无 LLM 极速分析 CLI，**第 9 周末** 交付完整 Web 可视化智能诊断工作台）。

---

## 1. 总体推进策略与团队泳道编制

### 1.1 为什么采用“先无 LLM 底座、后编排交互、再源码自进化”的分批路线？

1. **隔离排障复杂度**：无线基带数据存在多小区 `SFN 1023↔0` 交错、流控短行、稀疏 256 通道数组、变带宽功率谱密度阶跃等物理复杂性。必须在 **Stage 1（零 LLM）** 先将 ETL 与 6 个原子计算/绘图原语在黄金样本集上 100% 算准，避免过早引入大模型导致“SQL 口径错误”与“模型推理幻觉”混杂难辨。
2. **契约先行解锁多人并行**：跨层数据契约（`src/srs_agent/schemas.py`）、静态门禁（`src/srs_agent/knowledge/validator.py`）、SQL 沙箱（`src/srs_agent/safe_sql.py`）、防幻觉核验器（`src/srs_agent/verifier.py`）与脱敏日志（`src/srs_agent/logging_ctx.py`）已在 Batch 0 冻结，数据组、工具算法组、Agent 编排组与前端组可对照 Pydantic 模型并行推进、Mock 联调。
3. **每阶段产出真实业务价值**：不搞“前两个月看不见东西”的大爆炸式集成，每个阶段结束均向无线维护专家交付可跑现网 `NR_SRS.*.csv` 的可用形态。

### 1.2 推荐精干团队编制（4 条并行泳道）

| 泳道编号 | 角色职责 | 建议人力 | 主要负责代码目录与资产 |
| --- | --- | --- | --- |
| **Track A（数据与后端底座）** | DuckDB 向量化 ETL、SQLite 三表状态机、`:memory:` 安全视图、FastAPI 接口与并发治理 | 1.0 人 | `src/srs_agent/data/`、`src/srs_agent/app/`、`safe_sql.py` |
| **Track B（无线算法与工具链）** | 6 个显式 `op` 原子工具、6 维波形特征、`sounding_round` 轮发去重、`ChartSpec` 构建与 FTS5 检索 | 1.0 人 | `src/srs_agent/tools/`、`src/srs_agent/knowledge/`、`reporting/chart_spec.py` |
| **Track C（Agent 编排与评测）** | 内网 LLM 适配、两阶段意图路由、LangGraph 主图、`Closure Gate`、`verifier` 与 Golden Set 评测 | 1.0 人 | `src/srs_agent/llm/`、`src/srs_agent/agent/`、`verifier.py`、`evals/` |
| **Track D（前端与无线领域运营）** | Vite + ECharts 5 轻量 SPA 工作台（0.5 人）+ 无线维护专家审核黄金样本、Playbook 与 Code Agent 补丁（0.5 人） | 1.0 人 | `frontend/`、`knowledge_assets/`、`docs/04` 源码协同 |

---

## 2. 分阶段分批次全景依赖拓扑图

```mermaid
flowchart LR
    B0["Batch 0 (0.5w)\n工程脚手架 + 契约冻结\n+ 5套黄金样本集"]

    subgraph S1["Stage 1: 零LLM数据底座与原子工具 (3.5w)"]
        B11["Batch 1.1 (1.5w)\n极速无损ETL + 分小区radio_slot\n+ ETL预补齐 + SQLite三表"]
        B12["Batch 1.2 (1.5w)\n内存DuckDB视图 + 计算工具(1/2/3/5)\n+ SQL沙箱 + claimable_metrics"]
        B13["Batch 1.3 (1.5w · 与1.2并行)\nECharts5 ChartSpec(工具4)\n+ Hybrid知识检索(工具6) + CLI"]
        B11 --> B12
        B11 --> B13
    end

    subgraph S2["Stage 2: LangGraph编排与零幻觉报告 (3w)"]
        B21["Batch 2.1 (1w)\n内网LLM容错客户端\n+ 两阶段10类意图路由器"]
        B22["Batch 2.2 (1.5w)\nLangGraph三节点 + 消息折叠\n+ 8剧本挂载 + Closure Gate"]
        B23["Batch 2.3 (1w · 与2.2后半并行)\n冻结态合成 + {{claim:id}}核验\n+ Jinja2报告 + Trace日志链"]
        B21 --> B22 --> B23
    end

    subgraph S3["Stage 3: FastAPI + ECharts5 工作台 (2w)"]
        B31["Batch 3.1 (1w)\nFastAPI服务 + SSE流 + /resume漂移校验\n+ 免LLM直连 /api/drilldown"]
        B32["Batch 3.2 (1.5w · 与3.1并行)\nVite + ECharts5 SPA前端\n(三序列散点/符号热力/框选联动)"]
        B31 --> B32
    end

    subgraph S4["Stage 4: Code Agent协同与Eval体系 (1.5w)"]
        B41["Batch 4.1 (1w)\n探针榜驱动Code Agent补齐量纲\n+ CodeHandoff + 经验固化台"]
        B42["Batch 4.2 (1w · 与4.1并行)\n30条Golden Set自动化Eval\n+ 内网模型选型与耗时基线"]
    end

    subgraph S5["Stage 5: 多源扩展接入 L2 537 (1.5w)"]
        B51["Batch 5.1 (1w)\nl2_537字典(区分调度Rank与能力流)\n+ L2 ETL + DuckDB ASOF JOIN"]
        B52["Batch 5.2 (0.5w)\nL1xL2跨层诊断Playbook\n+ 11文件多源黄金算例验收"]
        B51 --> B52
    end

    B0 --> B11
    B0 --> B21
    B12 --> B22
    B13 --> B22
    B13 --> B32
    B23 --> B31
    B32 --> B41
    B23 --> B42
    B41 --> B51
    B42 --> B52
```

> [!TIP]
> **跨阶段并行提速点**：**Batch 2.1**（内网 LLM 客户端与意图路由 Prompt 调优）仅依赖 `schemas.py` 与 `intent_matrix.yaml`，可在 **Stage 1 进行期间由 Track C 同步启动**；**Batch 3.2**（前端 ECharts 5 画布组件）在 **Batch 1.3** 冻结 `ChartSpec JSON` 样例后即可由 Track D 提前开发，将总工期从串行 15 周压缩至 **11～12 周**。

---

## 3. 各阶段与批次（Stage & Batch）详细实施规格

### 前置阶段：工程基线与黄金测试集准备

#### Batch 0：脚手架初始化、契约门禁入 CI 与 5 套黄金样本集构建（约 0.5 周）
* **开发目标**：建立全团队统一的 Windows/Linux 开发环境、Git 提交门禁与真实物理基准数据。
* **核心任务清单**：
  1. **[工程配置]** 建立 `pyproject.toml`（锁定 `duckdb>=1.2`、`pydantic>=2.7`、`fastapi`、`uvicorn`、`langgraph`、`pyyaml`、`jinja2`、`pytest`）、`.env.example` 与 `src/srs_agent/config.py`。
  2. **[契约入库与 CI 门禁]** 合入已验证通过的 `schemas.py`、`logging_ctx.py`、`safe_sql.py`、`verifier.py`、`knowledge/validator.py` 及 `knowledge_assets/` 全套初始字典与 8 份 Playbook；配置 Git CI 每次提交必跑 `validator.py` 与 `pytest`。
  3. **[无线基准样本集准备（Track D 无线专家主导）]** 固化 5 套脱敏测试集放入内网共享测试盘：
     * `BM-01`：单小区 64T64R 干净宽表（验证 `isRsrp[0..63]` 有效、`[64..255]` 裁剪与吞吐基准）；
     * `BM-02`：异常注入样本（含空行、尾部截断短行、未闭合引号脏行、GBK 中文备注、`taValue=32767`）；
     * `BM-03`：同文件双小区 `SFN 1023 ↔ 0` 交错 + `>60s` 静默缺口 + ABAB 动态开关翻转样本；
     * `BM-04`：非同期路测 SPF 关（Arm A）vs 开（Arm B）对照数据集（含 `freqUserRbNum` 带宽跳变与 `partial` 流控窗口）；
     * `BM-05`：含 5G TDD Special Slot 大气波导符号级干扰（`symIdx=10→13` 递减）与单天线 `resourceId=2` 窄带干扰样本。
* **批次准出门禁（DoD）**：全员本地拉起环境执行 `pytest` 100% 全绿；5 套基准数据完成人工标注真值（Ground Truth）。

---

### 第一阶段（Stage 1）：零 LLM 极速数据底座与确定性原子工具（约 3.5 周）

> [!IMPORTANT]
> **Stage 1 核心铁律**：本阶段**一行大模型代码都不接**。所有统计口径、流控去尾、分小区回卷、稀疏数组裁剪与图表渲染全部用确定性单测对标 `BM-01 ~ BM-05` 人工真值，误差必须为 `0`。

#### Batch 1.1：极速无损 ETL 引擎与 SQLite M:N 元数据底座（约 1.5 周｜Track A）
* **前置依赖**：Batch 0
* **核心交付模块**（对齐 `01_DATA_ETL_AND_STORAGE.md`）：
  1. `data/input_resolver.py`：兼容本地文件/目录与 `//server/share` UNC 路径，实现 UNC 单次本地暂存、8 位路径哈希 `file_id` 防同名覆盖与 SHA-256 / 轻量指纹幂等去重。
  2. `data/header_norm.py`：从 `prototypes/etl_benchmark.py` 迁移生产化，实现首行 + 前 4MB/尾 256KB 高字节（`>=0x80`）联合 GBK/UTF-8 编码探测、动态 TLV 分段与小写判重。
  3. `data/time_align.py`：按 `cell_key (logicCellId_l2PhyCellInst)` 分区 + 半周期迟滞展开 `radio_slot`（支持 `scs_khz` 参数化）、秒级 `uwTime` 长缺口歧义自动切 `domain_id`、切分 `segment_id`，并执行带护栏（`compFlag=0`、≤60s、ABAB 翻转自动禁用）的 `BRACKET_EQUAL` 小区参数预补齐。
  4. `data/etl_srs.py`：`quote=''` 零行号偏移读取、Pass 1 单趟融合（扫空 + 未映射列 `DOUBLE/BIGINT` 推断）、Pass 2A（主表含 8 大系统坐标与 `*_is_filled` 列）+ Pass 2B（稀疏长数组附表自动裁除全空尾列）、`ProcessPoolExecutor` 多进程并发与主进程统一写 SQLite（`datasets / source_files / sessions / session_datasets / etl_audit_logs`）及 `logs/etl.jsonl`。
* **验收硬指标（DoD）**：
  * 34 文件（6.4 GB，~4,000 列）3~4 进程并发入库总墙钟 `< 5 分钟`，单 Worker `4GB` 零 OOM；
  * `BM-02 / BM-03` 单测全过：`file_row_id` 零偏移、`first_bad_idx - 1` 准确去尾且损坏行断块、双小区 `1023↔0` 交错零 `+20480` 误跳、GBK 识别率 100%。

#### Batch 1.2：`:memory:` DuckDB 安全视图与核心计算/溯源工具（Tools 1, 2, 3, 5）（约 1.5 周｜Track A + Track B）
* **前置依赖**：Batch 1.1
* **核心交付模块**（对齐 `02_TOOLCHAIN_AND_ANALYSIS.md`）：
  1. `data/duckdb_session.py`：进程内 `(dataset_id, parquet_hash) -> unified_schema` 缓存 + 稀疏哨兵列 `CASE WHEN` 动态构建 `:memory:` `TEMP VIEW`（`v_l1_srs_valid`、`v_l1_srs_raw`、`v_audit_rows`），建视图耗时 `< 15 ms`，实现 Windows 零文件锁与多会话 `exclude_values` 100% 隔离。
  2. `data/metrics.py` & `data/waveform.py`：封装线性功率均值 + `P50` + `P95-P50` 脉冲毛刺度、6 维正交波形特征、`sounding_round` 轮发去重算法、豁免总开关的 `ab_eligible_cohort` 切片及差值预计算。
  3. 4 个核心计算与溯源原子工具：
     * `tools/inspect_schema.py`（产出 `schema_overview`）；
     * `tools/compute_stats.py`（严格实现 `ComputeStatsOp` 7 个显式分支，含 `freqUserRbNum / ktcIdx / srsPeriod / compFlag` 全维混杂体检与三档 `activation_ratio`）；
     * `tools/analyze_series.py`（实现 `profile / changepoint[剥离已知带宽切换] / coupling`）；
     * `tools/drilldown_and_sql.py`（实现 `explain_result` 按 `rxAntNum` 清洗展开稀疏长数组，以及集成 `safe_sql.py` `SET enable_external_access = false;` + `15s con.interrupt()` 的 `run_safe_sql`）。
  4. `tools/registry.py`：四联产物落盘、自动抽取扁平 `claimable_metrics`、锚定 `dataset_id` 的 `query_fingerprint` 缓存与 `logs/tool_exec.jsonl` 探针写入（捕获高频 `UNMAPPED_FIELD` 与 `SUSPECTED_SENTINEL`）。
* **验收硬指标（DoD）**：
  * 所有产物 100% 通过 `safe_json_dumps(..., allow_nan=False)`；
  * `BM-04` 上 Arm A（关 SPF）通过 `ab_eligible_cohort` 正常召回同质样本；`BM-05` 上 `rank_subgroups` 将 `resourceId=2` 窄带异常排在 Top-1；
  * 越权 SQL（`read_text / parquet_scan / 多语句`）100% 抛 `UnsafeSqlError`；`explain_result` 单点回查 `< 100 ms`。

#### Batch 1.3（与 Batch 1.2 并行）：ECharts 5 `ChartSpec` 绘图工具、Hybrid 检索与 CLI 交付（Tools 4, 6）（约 1.5 周｜Track B + Track D）
* **前置依赖**：Batch 1.1
* **核心交付模块**：
  1. `tools/render_chart.py` & `reporting/chart_spec.py`：实现 `cdf / scatter / heatmap / pie / bar` 5 类 `ChartSpec` 构建——散点图强制拆分为 `normal(large:true) / extreme / sentinel_top` 三序列、绘制 `bwpId` 与 `freqUserRbNum` 切换线并在 `≤2s` 视口叠加 `symIdx/14` 亚时隙偏移；热力图支持 4 资源分面与 `symIdx×RB` 大气波导视图；饼图在非互斥或 `≥3` 数据集时自动降级为 `BAR_CHART` 并同步三档粒度分母。
  2. `reporting/chart_html.py`：内嵌 ECharts 5 离线脚本模板，将任意 `ChartSpec JSON` 一键打包为单文件离线交互 HTML（~400 KB）。
  3. `knowledge/catalog.py`、`knowledge/store.py` & `tools/search_knowledge.py`：构建 SQLite FTS5 + 轻量向量混合索引，按小写 `source_types` 过滤并对 `VERIFIED` 字段施加 5~10× 提权。
  4. `app/cli.py`（Phase 1 子集）：交付 `srs-agent ingest`、`srs-agent stats`、`srs-agent chart`、`srs-agent explain` 命令行工具。
* **Stage 1 里程碑可演示成果**：无线维护专家在 Windows 终端敲两行命令，即可完成路测目录极速入库并打开交互式离线 HTML 图表定位 TDD 大气波导符号递减干扰与 SPF 未生效多因构成。

---

### 第二阶段（Stage 2）：LangGraph 智能编排闭环与零幻觉报告引擎（约 3 周）

#### Batch 2.1：内网 LLM 客户端容错适配与两阶段十类意图路由器（约 1 周｜Track C，可在 Stage 1 后半段提前启动）
* **前置依赖**：Batch 0
* **核心交付模块**（对齐 `03_AGENT_ORCHESTRATION_AND_EVAL.md` 第 2 节）：
  1. `llm/client.py`：适配公司内部 OpenAI 兼容 API，封装结构化输出解析、原生 Tool Calling 失败自动回退 JSON-mode 重试、指数退避与 Token/耗时埋点。
  2. `agent/intent_router.py`：实现 Stage 1 确定性规则（会话改名/角色指派/哨兵剔除识别、前端框选 `slot_range` 直达 `MICRO_DRILLDOWN`、有效启用数据集基数前置门禁）+ Stage 2 LLM 输出 `IntentParseResult`，实现 `alias_in_session -> display_name -> role_arm` 指代消歧及复合问句拆解。
* **验收硬指标（DoD）**：准备 50 条真实无线工程师口语化问法测试集，10 类主意图分类准确率 `≥ 95%`；单份数据问 A/B 或 3 份数据未指明配对时 100% 产出 `ambiguity_reason` 触发 `WAITING_HITL`。

#### Batch 2.2：LangGraph 三节点主图、保结构消息折叠与纯 Python `Closure Gate`（约 1.5 周｜Track C）
* **前置依赖**：Batch 1.2 + Batch 1.3 + Batch 2.1
* **核心交付模块**（对齐 `03` 分册第 1, 3 节）：
  1. `knowledge/playbook.py`：解析 `knowledge_assets/playbooks/*.yaml` 8 个标准剧本，动态生成 `GoalItem` 账本及条件触发规则。
  2. `agent/graph.py`：构建 `plan_and_scope` → `analyze_loop` → `synthesize_and_render` 单向状态机，挂载 `SqliteSaver` 检查点；实现**保 `AIMessage/ToolMessage` `tool_call_id` 配对结构的旧轮 `.content` 折叠**（防内网 vLLM/SGLang 报 `400` 错误）；实现双层语义指纹判重（拦截 `0.5x~2.0x` 微调换窗与等价 SQL 重写，放行跨量级变焦下钻）；实现多轮追问 `InheritedSessionContext` 继承与 `FAILED/CANCELLED` 自动跳过。
  3. `agent/gate.py`：纯 Python 0 Token 消耗的 5 项闭环门禁（Goal 全覆盖、`artifact_id` 真实绑定、Playbook 必查与已触发条件 `EvidenceType` 齐备、`AB_COMPARISON` 跨双 `dataset_id` 硬断言、`OBSERVE` 达标主动收口与 180s 超预算冻结）。
* **验收硬指标（DoD）**：Mock 模型故意漏查 `confounder_check` 或单臂假装 A/B 交账时，`Closure Gate` 100% 驳回并指引补齐；`OBSERVE` 模式查齐证据后 0 多余空转步数。

#### Batch 2.3（与 Batch 2.2 后半段并行）：冻结态报告合成、`{{claim:id}}` 零误杀核验与全链路日志串联（约 1 周｜Track C + Track B）
* **前置依赖**：Batch 2.2
* **核心交付模块**（对齐 `03` 分册第 5, 6.1 节）：
  1. `agent/synthesizer.py`：`is_frozen=True` 无工具绑定合成节点，将支撑产物的扁平 `claimable_metrics` 清单注入 Prompt，引导模型点选真实 `metric_path` 并用 `{{claim:c1}}` 撰写诊断摘要。
  2. 集成 `verifier.py` + `reporting/renderer.py`：执行 JSONPath 数值/符号/单位/`partial` 覆盖核验、`{{claim:id}}` 回填与无线实体豁免扫描（失败最多自修复 2 次，仍失败降级 `FACT_ONLY_NEED_EXPERT`），最终经 Jinja2 渲染标准诊断报告并升级 `srs-agent diagnose` CLI。
  3. 打通 `logs/agent_trace.jsonl` 与 SQLite `turn_metrics` 落盘。
* **Stage 2 里程碑可演示成果**：通过命令行自然语言提问（含多轮追问与复合指令），系统全自动完成 8 类标准剧本排查并输出带源码级证据链编号与交互图表的零幻觉诊断报告。

---

### 第三阶段（Stage 3）：FastAPI + ECharts 5 开发者交互工作台（约 2 周）

#### Batch 3.1：FastAPI 服务、SSE 流式推送、`/resume` 漂移防护与免 LLM `/api/drilldown`（约 1 周｜Track A）
* **前置依赖**：Batch 2.3
* **核心交付模块**（对齐 `03` 分册第 4, 6.2 节）：
  1. `app/api_server.py`：
     * 数据集与会话 M:N 管理 REST API（支持实时重命名 `display_name / session_name / alias_in_session`、切换 `role_arm` 与 `enabled`）；
     * `POST /api/sessions/{sid}/turns` + `GET /api/turns/{tid}/events`（SSE 实时推送意图徽章、工具节点进度、新 `ArtifactRef` 与 `WAITING_HITL` 选项卡片）；
     * `POST /api/turns/{tid}/resume`：承接 HITL 按钮点击或前端 ECharts `brush` 框选区间 `[start_slot, end_slot)` 恢复 LangGraph 检查点，**入口强制核对 `compute_mount_config_hash(mounts)`**，拦截挂起期间的参算数据集配置漂移；
     * `GET /api/drilldown`：**绕过 LLM 直连 `:memory:` DuckDB**，毫秒级响应散点单点宽表/长数组溯源、热力格整型 `(slot_range, rb_range)` 回查与饼图 `OFF` 按任意字段 `GROUP BY` 懒加载；
     * `GET /api/logs/summary` & `/api/logs/turns/{tid}` + `logs/feedback.jsonl` 交互埋点与 14 天/2GB 快照自动滚动清理。
* **验收硬指标（DoD）**：并发双浏览器会话各自挂载不同数据集与 `exclude_values` 零串扰；挂起态改别名无缝恢复，挂起态增删参算数据集 100% 触发漂移保护提示；`/api/drilldown` P95 响应 `< 100 ms`。

#### Batch 3.2（与 Batch 3.1 并行联调）：Vite + ECharts 5 轻量 SPA 前端与一键 `srs-agent serve` 打包（约 1.5 周｜Track D）
* **前置依赖**：Batch 1.3（`ChartSpec` 冻结）+ Batch 3.1（API 联调）
* **核心交付模块**（将 `prototypes/srs_*.html` 4 个原型升级为真实 SPA）：
  1. `frontend/` 核心视图组件：
     * **三栏诊断工作台**：左栏会话搜索/标签/置顶 + 多数据集 M:N 挂载与别名/角色热切换器；中栏 SSE 流式对话、继承上下文提示条与 HITL 决策卡片；右栏 **ECharts 5 同源画布**（完整支持三序列 `large:true` 散点、`symIdx×RB` 与 4 资源分面热力、三档粒度分母同步环形/条形图、原生 `brush` 框选一键发起局部深挖、离线 HTML 导出）+ SQL 视图预览 + 冻结报告预览；
     * **管理与运营子页**：「数据与极速 ETL 入库台」「字段字典与 HUMAN 哨兵配置台」「日志瀑布流与高频未映射字段/疑似哨兵效能看板」。
  2. 构建产物 `dist/` 静态内嵌至 `src/srs_agent/app/static/`，扩展 `srs-agent serve` 一键拉起服务。
* **Stage 3 里程碑可演示成果**：交付一线无线维护团队试用的完整本地 Web 工作台（Windows 免装 Node.js，单命令启动），实现“自然语言诊断 + 图上肉眼框选异常回传 Agent + 毫秒级点选回查原始 CSV 行号”的人机协同闭环。

---

### 第四阶段（Stage 4）：Code Agent 源码协同、经验自进化与自动化 Eval 体系（约 1.5 周）

#### Batch 4.1：Code Agent 离线/在线协同工具链与一键经验固化审核台（约 1 周｜Track B + Track D）
* **前置依赖**：Batch 3.2
* **核心交付模块**（对齐 `04_CODE_AGENT_COLLAB_AND_CASE.md`）：
  1. `agent/code_handoff.py`：在物理预期违背、高残余未生效（如 `residual_off_anomaly > 5%`）或遇 `scale=null` 无法定量换算时，自动生成携带 `repro_filter_sql` 与可疑字段清单的标准 `CodeHandoffPayload`。
  2. `knowledge/crystallizer.py` + 工作台「经验固化审核台」页：
     * 一键从 `logs/tool_exec.jsonl` 导出“Top-N 高频 `UNMAPPED_FIELD` 与 `SUSPECTED_SENTINEL` 源码核查任务包”供 Code Agent 离线解析基带 C/C++ 代码；
     * 补丁准入引擎：强制拦截任何覆盖 `source=HUMAN` 的修改，自动运行 `validator.py` 静态校验，人工审核点击通过后写入 `knowledge_assets/` 并增量刷新 SQLite FTS5 索引；
     * **首批源码补齐实战**：按 `04` 分册 SOP 完成 `taValue`、`srsMaxTmDelay`、`kFactor` 的精确 `scale / unit / sentinels` 及首批 Top-20 高频字段源码校准。
* **验收硬指标（DoD）**：模拟 Code Agent 提交试图覆盖 `source=HUMAN` 哨兵或拼错 `c` 开头字段名的非法补丁，准入引擎 100% 拦截；合法补丁审核入库后无需重启服务即时生效。

#### Batch 4.2（与 Batch 4.1 并行）：30 条 Golden Set 自动化 Eval 套件与内网模型调优基线（约 1 周｜Track C）
* **前置依赖**：Batch 2.3
* **核心交付模块**（对齐 `03` 分册第 6.3 节）：
  1. `evals/golden_dataset.jsonl`：基于 `BM-01 ~ BM-05` 构造 30 条标准评测集（10 类意图 × 每类 2 条正例 + 1 条门禁/边界反例）。
  2. `evals/assertions.py`、`evals/judge.py` & `evals/run_eval.py`：自动化考核确定性硬指标（意图分类准确率、双臂门禁拦截率、SQL 沙箱拦截率、`claimable_metrics` 数值零幻觉率、三值分母守恒率、`Closure Gate` 早停拦截率、`a2 vs b2` 子群召回率）+ 轨迹步数/耗时/Token 成本 + LLM-as-a-Judge 评分，输出版本对比雷达报表。
* **Stage 4 里程碑可演示成果**：形成“现网使用 → 探针日志暴露盲区 → Code Agent 查基带源码补字典/规则 → Eval 套件防退化回归”的自进化飞轮，达到正式生产推广标准。

---

### 第五阶段（Stage 5）：多源零重构扩展——接入 L2 537 调度跟踪（约 1.5 周）

#### Batch 5.1：`l2_537/v1.yaml` 字段字典、L2 分源 ETL 与 DuckDB `ASOF JOIN` 跨源视图（约 1 周｜Track A + Track B）
* **前置依赖**：Batch 4.1
* **核心交付模块**（对齐 `01` 分册第 5.3 节）：
  1. `knowledge_assets/field_catalog/l2_537/v1.yaml`：建立 L2 537 调度跟踪权威字典（显式标注 L2 实际调度流数 `Rank`、上下行 MCS、RB 分配、HARQ DTX/NACK、TA Command 下发记录，与 L1 SRS `ueLayerNum` 终端能力流数严格区分）。
  2. `data/etl_l2_537.py`：复用统一 8 大系统坐标列（`slotNo` 直接对齐 `radio_slot`）落盘 `{file_id}_{stem}_l2_537.parquet`。
  3. `duckdb_session.py` 扩展：新增 `v_l2_537_valid` 及带强制源前缀（`l1_srs__*`、`l2_537__*`）的跨源关联视图 `v_segment_window`，利用 DuckDB 原生 `ASOF JOIN` 将每次 L2 调度关联至其前序最近一次有效 L1 SRS 测量。

#### Batch 5.2：L1×L2 跨层诊断 Playbook 挂载与多源黄金算例验收（约 0.5 周｜Track C + Track D）
* **前置依赖**：Batch 5.1 + Batch 4.2
* **核心交付模块**：
  1. **零工具代码修改验证**：不改动 Layer 2 任何工具 Python 函数签名，仅新增 `knowledge_assets/playbooks/cross_layer_l1_l2.yaml` 并在 `intent_matrix.yaml` 挂载跨层联诊规则（覆盖“SRS 信道好但 L2 实际调度流数低于终端能力流数”“L2 MAC CE TA 调整与 L1 SRS `taValue` 阶跃印证”等核心场景）。
  2. 扩充 11 文件多源黄金评测集，100% 跑通跨源回归测试。

---

## 4. 关键工程风险矩阵与前置缓解预案

| 风险等级 | 核心风险点 | 触发表现 | 已内置的架构与开发期缓解预案 |
| --- | --- | --- | --- |
| **高** | **内网模型 Tool Calling 不稳定或长轨迹迷失** | 参数填错类型、漏传操作分支、5 步后猜错早期产物 JSONPath | ① 仅暴露 6 个扁平入参工具且强制必填 `op/chart_type` 枚举；② `llm/client.py` 内置 JSON-mode 自动降级重试；③ 冻结态显式注入 `claimable_metrics` 清单供模型“选择题式”选径并用 `{{claim:id}}` 回填 |
| **高** | **Windows 一线办公机内存受限（8~16GB）与文件锁冲突** | 开启 TLV2/3 长数组时 4GB OOM；查完数据删改报 `PermissionError` | ① ETL 拆解 Pass 1 单趟融合 + Pass 2A（主表）/ Pass 2B（稀疏长数组）内存解耦；② 彻底禁用磁盘 `.duckdb` 业务视图，每次查询用 `:memory:` `TEMP VIEW` 读不可变 Parquet；③ 日志采用进程内单锁写入 + Worker 结果主进程汇总 |
| **中** | **基带不同版本 TLV 列漂移与未登记哨兵污染均值** | 新版本多出 200 列、未登记字段含 `65535` 拉爆统计均值 | ① 零硬编码动态表头 + Pass 1 未映射活跃列自动数值类型推断；② 工具层对命中 `32767/-32768/65535/255` 的未登记列自动告警 `SUSPECTED_SENTINEL` 并写入 `tool_exec.jsonl` 探针榜，驱动 Batch 4.1 Code Agent 快速回补 |
| **中** | **无线专家精力有限，难以一次性标完 4,000 列字典** | 项目前期卡在人工梳理字典无法启动开发 | **渐进式知识运营**：Stage 1~3 仅依赖当前已核验的 ~30 个核心 `VERIFIED` 字段即可完整跑通 10 类意图；其余 3,900+ 列先按自动数值推断无损入库，上线后完全按 `tool_exec.jsonl` 真实查询频次 Top-N 交由 Code Agent 逐批源码抽取、专家每次仅需花 10 分钟审核 YAML Diff |

---

## 5. 研发过程质量红线（每个 Batch 合入必检清单）

1. **契约静态校验零容忍**：任何修改 `schemas.py`、`field_catalog`、`playbooks` 或 `features/*.md` 的 MR/PR，CI 必须首先跑通 `python -m srs_agent.knowledge.validator knowledge_assets`。
2. **JSON 与安全边界零裸奔**：全仓代码静态扫描禁止裸调用 `json.dumps`（统一走 `safe_json_dumps`）；所有接收外部/模型 SQL 的入口必须经过 `safe_sql.run_sandboxed_sql`（确保 `enable_external_access = false`）。
3. **双轨评测防退化**：自 Stage 2 Batch 2.3 起，任何调整系统 Prompt、意图路由阈值或 `Closure Gate` 规则的改动，必须在黄金样本子集上验证**数字幻觉率保持 `0%`、历史已通过用例零退化**后方可合入主干。
