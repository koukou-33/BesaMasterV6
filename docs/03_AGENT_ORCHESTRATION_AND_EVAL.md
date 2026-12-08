# 03. Agent 编排、意图矩阵、会话与日志治理、工作台与评测详细设计

版本基线：v6.1（Layer 3 & 4 独立子域详设：全套 8 个标准 Playbook 闭合 + 保留消息结构的 `.content` 折叠 + `claimable_metrics` 点选与 `{{claim:id}}` 零误杀防幻觉核验 + 序列化前递归脱敏日志 + HITL `/resume` 挂载漂移门禁）  
适用范围：`src/srs_agent/agent/`、`src/srs_agent/verifier.py`、`src/srs_agent/logging_ctx.py`、`knowledge_assets/playbooks/`、`evals/`  
核心交付界面：调度 Layer 2 的 **6 个正交原子工具**，输出经 `verifier.py` 核验的 **`FinalReport` + ECharts 5 同源图表 + 四类合法 JSONL 日志与效能看板 + `FastAPI + SPA` 工作台**

## 1. LangGraph 三节点单向主图与双轨闭环

```mermaid
flowchart TD
    START([START]) --> PLAN["1. plan_and_scope\n两阶段意图矩阵路由 + 别名消歧 + 记录 mount_config_hash → Goal Ledger"]
    PLAN -->|"前置门禁未过（如 A/B <2 份或 >=3 份未指定配对）"| HITL
    PLAN --> AGENT["2. analyze_loop：LLM 决策节点\n（保持 AIMessage/ToolMessage 配对结构，仅折叠旧轮 .content 文本）"]

    AGENT -->|"组合调用 Layer 2 6 个正交原子工具"| EXEC["执行工具 → 落盘四联 Artifact(含扁平 claimable_metrics) → 状态写 ArtifactRef"]
    EXEC --> AGENT

    AGENT -->|"口径/对象歧义"| HITL["LangGraph interrupt()\nSSE 推送选项至工作台，持久化检查点"]
    HITL -->|"校验 mount_config_hash 未漂移后经 /resume 恢复"| AGENT

    AGENT -->|"调用 finish_analysis"| GATE{"确定性 Closure Gate\n（纯 Python 规则引擎，0 LLM 消耗）"}
    GATE -->|"驳回：缺 Playbook 声明的 EvidenceType 或双臂断言未过"| AGENT
    GATE -->|"放行：全部闭环 / 触达边界 / 探索结束 / 超预算"| FREEZE["冻结证据包（is_frozen = True）"]

    FREEZE --> SYNTH["3. synthesize_and_render\n注入 claimable_metrics 目录供选径 → {{claim:id}} 回填与实体豁免核验 → Jinja2 渲染"]
    SYNTH --> END([END])
```

## 2. 正交四维十类意图设计矩阵与全套 8 剧本闭合

机器可读路由矩阵见 `knowledge_assets/playbooks/intent_matrix.yaml`，其引用的 **8 个标准诊断剧本已 100% 实体化并纳入 `validator.py` CI 存在性校验**：

| 意图编码 (`primary_intent`) | 绑定 Playbook 文件 | 默认 `DrillLevel` | 必查 `EvidenceType` 与主图 | 边界与降级行为 |
| --- | --- | --- | --- | --- |
| **`1. DATA_AUDIT`** | `playbooks/data_audit.yaml` (`data_audit_v1`) | `cell` | `schema_overview` + `stats_summary`（可选 `pie_chart`） | 提示确认高频疑似哨兵 |
| **`2. METRIC_OBSERVE`** | `playbooks/metric_observe.yaml` (`metric_observe_v1`) | `segment` | `stats_summary` + `series_profile` + `scatter_chart` | 达标即 Proactive Stop 主动收口 |
| **`3. ANOMALY_DIAGNOSE`** | `playbooks/changepoint_diagnose.yaml` (`changepoint_diagnose_v1`) | `segment` | `changepoint_scan` + `subgroup_rank` + `scatter_chart`（条件触发 `symIdx×RB` `heatmap_chart`） | 无表内诱因或违背物理预期 → `CodeHandoffPayload` |
| **`4. AB_COMPARISON`** | `playbooks/ab_comparison.yaml` (`ab_comparison_v1`) | `cell` | `schema_overview` + `group_comparison` + `confounder_check`（含 `freqUserRbNum`）+ `cdf_chart` | `<2` 或 `≥3` 未配对强制 `WAITING_HITL` |
| **`5. MULTI_BENCHMARK`** | `playbooks/batch_benchmark.yaml` (`batch_benchmark_v1`) | `cell` | `stats_summary` + `activation_ratio`（含 `sounding_round`）+ **`bar_chart`** | 禁画多饼图；`partial` 集比率置 `NULL` |
| **`6. FEATURE_AUDIT`** | `playbooks/feature_audit.yaml` (`feature_audit_v1`) | `sounding_round` | `knowledge_retrieval` + `activation_ratio` + `pie_chart`（非互斥 `OFF` 触发 `bar_chart`） | 高残余异常 → `CodeHandoffPayload` |
| **`7. METRIC_COUPLING`** | `playbooks/metric_coupling.yaml` (`metric_coupling_v1`) | `resource` | `knowledge_retrieval` + `metric_coupling` + `stats_summary` + `scatter_chart` | `scale=null` 禁臆造换算 → `CodeHandoffPayload` |
| **`8. MICRO_DRILLDOWN`** | `playbooks/micro_drilldown.yaml` (`micro_drilldown_v1`) | `record` | `evidence_drilldown`（按 `rxAntNum` 展开有效稀疏长数组；框选可选 `heatmap_chart`） | 优先 `/api/drilldown` 直查免 LLM |
| **`9. SESSION_CONTROL`** | *确定性控制原语（`null`）* | `cell` | 更新 `session_datasets` / `exclude_values` 并重算 `mount_config_hash` | 复合问句执行后自动串联主剧本 |
| **`10. EXPLORATORY_OR_OOS`** | *受控探索轨道（≤5步，`null`）* | `cell` | 仅交付核验事实表与图表；超域（L3 信令/硬件告警）直接诚实拒答 | 强制 `FACT_ONLY_NEED_EXPERT` |

## 3. 上下文折叠纪律与零误杀防幻觉核验（`src/srs_agent/verifier.py`）

### 3.1 保结构的 `ToolMessage.content` 折叠（防 OpenAI 兼容接口 `400` 报错）

在 `analyze_loop` 多步以及并发 Tool Calling 中，折叠早期轮次历史时**严禁删除或合并 `AIMessage(tool_calls=[...])` 与对应 `tool_call_id` 的 `ToolMessage` 对象**（否则内网 vLLM/SGLang 接口会因 `tool_call_id` 失配直接返回 `HTTP 400`），仅将早于最近 2 轮的 `ToolMessage.content` 字符串原地替换为单行摘要 `[已落盘 artifact_id=..., evidence_type=..., highlights=...]`。

### 3.2 `claimable_metrics` 选径 + `{{claim:id}}` 模板回填 + 无线实体豁免核验

针对“历史消息折叠后模型盲猜 JSONPath 失败”以及“正文出现 `小区 101 / 1T4R / RB 96-143` 被全数字白名单误杀降级”两大落地痛点，v6.1 采用三层精准核验机制：

1. **提供可选径清单而非盲猜 JSONPath**：进入冻结态 `synthesize_and_render` 时，系统读取所有支撑产物的 `ToolArtifact.claimable_metrics`（含工具层已预计算好的 `delta_db / delta_pp`），将扁平的 `(artifact_id, metric_path) -> value unit (label)` 清单注入合成 Prompt，模型直接从真实路径中点选构造 `VerifiedClaim`。
2. **主推 `{{claim:c1}}` 占位符确定性回填**：模型在 `direct_answer_template` 中撰写诊断叙述时，统计指标统一引用 `{{claim:c1}}` 标签（例如：`"小区 101 开启 SPF 后 P95 底噪变化 {{claim:c1}}，轮发去重生效占比为 {{claim:c2}}"`），由 `verifier.py` 校验 `VerifiedClaim`（核对数值、正负号、单位及 **`partial` 覆盖严禁报精确比率**）后确定性回填文本，做到 **0 重试、100% 精确**。
3. **无线实体与协议常量豁免扫描兜底**：对正文中未用标签包裹的残余文本，`render_and_verify_direct_answer()` 自动豁免无线实体编号与固定协议代号（`小区 101`、`resourceId=2`、`RB 96~143`、`1T4R/2T4R/64T64R`、`3D/4D`、`30 kHz`、时间戳 `10:05:12`、标准哨兵常量 `32767/-32768/65535`），并对小数与百分比（`0.816 ↔ 81.6%`）做四舍五入容差等价核验，仅拦截真正凭空编造的统计数字。

## 4. 会话挂载漂移防护与结构化前置脱敏日志

### 4.1 HITL `/resume` 挂载配置漂移校验（`mount_config_hash`）

用户在工作台侧边栏随时可勾选/取消 `session_datasets.enabled` 或调整 `role_arm`。当某个处于 `WAITING_HITL` 挂起态的轮次调用 `POST /api/turns/{tid}/resume` 时，后端必须比对当前会话最新的 `compute_mount_config_hash(mounts)` 与检查点 `AnalysisContext.mount_config_hash`：
* 若仅修改了展示名称（`session_name / display_name / alias_in_session`），哈希不变，**无缝恢复且图例即时生效新名称**；
* 若参算数据集增减或 `role_arm` 改变，哈希变化，接口明确提示“参算数据集配置已变更，已为您基于新挂载配置开启新轮次”，杜绝检查点状态分裂。

### 4.2 序列化前递归脱敏与 Windows 并发安全写入（`src/srs_agent/logging_ctx.py`）

* **根治正则破坏 JSON 转义引号 Bug**：`StructuredLogger.emit` 在调用 `safe_json_dumps` **之前**，先通过 `mask_sensitive_obj` 递归检查所有字典键名（命中 `api_key / password / token / secret / authorization` 直接掩码为 `"***MASKED***"`）并对字符串值执行凭据掩码，从根源上保证含转义引号 `\"` 或超 `4 KB` 截断的日志行 **100% 是可被 `json.loads` 解析的合法 JSON**。
* **并发写安全**：FastAPI 进程内通过全局线程锁 `_WRITE_LOCK` 串行追加写 `.jsonl`；多进程 ETL Worker 仅向主进程返回 `FileBenchmarkResult` 对象，由主进程统一落盘 `logs/etl.jsonl` 与 SQLite，彻底规避 Windows 多进程抢占同一日志文件的 `PermissionError`。

## 5. Layer 3 & 4 独立验收门禁

| 验收项 | 强制断言 |
| --- | --- |
| **剧本完整性与意图路由** | `validator.py` 校验 `intent_matrix.yaml` 与 8 个 Playbook 100% 合法无悬空；复合问句准确先落盘控制动作再执行主剧本 |
| **防幻觉零误杀与零张冠李戴** | 含 `小区 101 / resourceId=2 / RB 96-143 / 1T4R / 3D / 81.6%` 的合规正文一次通过核验零误杀；篡改正负号、`partial` 强报百分比或夹带未核验统计值 100% 被 `verifier.py` 拦截 |
| **HITL 漂移防护与改名零断链** | 挂起态改别名后 `/resume` 100% 正常恢复；挂起态卸载数据集或改 `role_arm` 后 `/resume` 100% 检出 `mount_config_hash` 变化并安全引导开新轮 |
| **结构化日志 100% 合法脱敏** | Payload 含 `token="abc\"def"`、SMB 密码 URL 或 `> 4 KB` 超长报文时，落盘的 JSONL 每一行均 `json.loads` 解析通过且敏感凭据 0 泄漏 |
