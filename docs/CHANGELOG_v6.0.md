# SRS Agent 设计与示例成果包修订记录（v5.8 → v6.0）

## 一、v6.0 新增核心架构能力（响应三项专项需求）

1. **可配置多数据集与会话管理（M:N 三表解耦）**
   - 将原 `experiments + sessions + runs` 升级为 `datasets`（全局资产）+ `sessions`（问题会话）+ `session_datasets`（M:N 挂载表）；
   - 支持单会话自由挂载 0～N 个数据集、随时勾选 `enabled` 控制参算范围、随时重命名 `session_name / display_name / alias_in_session` 与配置独立 `role_arm`；
   - 底层 Parquet、缓存指纹与报告溯源永久锚定不可变 `dataset_id`，重命名零断链。
2. **全链路结构化日志与效能反哺体系**
   - 引入 `contextvars` 统一关联头（`trace_id / session_id / turn_id / dataset_ids / node_name / step_no`）；
   - 建立四类结构化日志：`logs/etl.jsonl`（数据质量与耗时）、`logs/agent_trace.jsonl`（意图/LLM/Gate/语义判重/核验）、`logs/tool_exec.jsonl`（慢 SQL/缓存/疑似哨兵/高频待映射字段探针）、`logs/feedback.jsonl`（HITL/框选/人工纠偏），配合敏感信息脱敏、14 天/2GB 调试快照滚动清理与工作台「日志与效能看板」。
3. **正交四维十类意图设计矩阵**
   - 按「主意图 × 分析深度 × 数据集基数 × 起点粒度」四维解构，沉淀 `knowledge_assets/playbooks/intent_matrix.yaml`（涵盖 `DATA_AUDIT`、`METRIC_OBSERVE`、`ANOMALY_DIAGNOSE`、`AB_COMPARISON`、`MULTI_BENCHMARK`、`FEATURE_AUDIT`、`METRIC_COUPLING`、`MICRO_DRILLDOWN`、`SESSION_CONTROL`、`EXPLORATORY_OR_OOS`）；
   - 采用“确定性规则 + LLM 结构化分类”两阶段混合路由，并以“前置控制动作 + 主剧本 + 附加子目标”优雅承接复合问句。

## 二、全面落地的前序评审 P0/P1 架构与代码修复

1. **跨层契约拉齐**：`src/srs_agent/schemas.py` 新增全局 `EvidenceType` 与 `PrimaryIntent` 枚举；`compute_stats` / `analyze_series` 增设必填 `op`；新增 CI 静态契约校验器 `src/srs_agent/knowledge/validator.py`。
2. **数据底座与 `prototypes/etl_benchmark.py` 五大 Bug 修复**：
   - 查询统一切换为每次按需创建的 `:memory:` DuckDB `TEMP VIEW`，彻底消除 Windows 文件锁与多 Session 竞态；
   - 流控截断逻辑精准修正为 **`first_bad_idx - 1`** 保守规则（同时处理块尾与块中段缺 `crnti`）；
   - 修复空行导致的行号偏移、改用内存临时表 `LEFT JOIN` 替代 `IN (...)` 拼接、增加 `file_id` 短哈希前缀防多目录同名覆盖、改由 `v1.yaml` 驱动类型转换 + Pass 1 自动数值推断、透传探测编码至 DuckDB、对齐 `ignore_errors=true + store_rejects=true`、拆解 Pass 2A/2B 降低 4GB OOM 风险，并内置 `etl.jsonl` 结构化日志输出。
3. **知识资产一致性修正（`knowledge_assets/`）**：
   - `_concepts.yaml` 增补 `TERMINAL_CAPABILITY`、`SERVING_STATE`，对齐 `dataset_id` 与含 `l2PhyCellInst` 的 `segment_id`，补充上行功控与历史滤波滞后物理注释；
   - `l1_srs/v1.yaml` 修正 `preSinrUeCurr -> SINR`、`userLevelRsrp -> SIGNAL_POWER`、`tlv2_slot` 命名、统一 `notes` 键名、升级 `rxAntNum` 为 `VERIFIED + never_drop`；
   - `features/spf.md` 统一小写 `l1_srs`、显式映射 `instBfSinrGain[0]`、为 `expected_effects` 补齐 `codeUsrSpfFlag = 1` 与 DTX 隔离、新增反向异常核验与残余桶筛选阶段归因。
4. **前端选型与 4 个 HTML 原型全面升级（`prototypes/`）**：
   - 文档正式由 Plotly WebGL + Streamlit 升级为 **ECharts 5 + `ChartSpec JSON` + `FastAPI + 轻量 SPA`**；
   - 修复 `srs_pie_demo.html`（`codeUsrSpfFlag = 0`、`preSinr > spfPreSinrThd`、切换 `record/segment` 父子分母同步）、`srs_scatter_demo.html`（列级独立哨兵通道、`bwpId` 切换参考线、修复重复 `mousemove` 与画布外 `mouseup` 锁死）、`srs_heatmap_demo.html`（整型 `--slot-range / --rb-range` 回查并透传 `partial`），并将 `srs_workbench_demo.html` 升级至 v6.0（多数据集可配置命名/别名/启用开关、可编辑会话名、证据画布 `pie` 页签、意图矩阵识别徽章、日志与效能看板页）。
