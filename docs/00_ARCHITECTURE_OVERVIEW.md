# 00. 5G NR SRS 基带智能诊断 Agent 总体架构与跨层契约

版本基线：v6.1（M:N 多数据集会话管理 + 分小区迟滞 `radio_slot` + 最大规格稀疏长数组 + `sounding_round/sym_rb` 无线维测粒度 + `BAR_CHART/ChartSpec` 闭合契约 + `SET enable_external_access=false` SQL 沙箱 + `claimable_metrics/{{claim:id}}` 零误杀防幻觉 + Code Agent 协同指南）  
文档定位：全局总纲与跨模块接口契约（供全体开发者对齐边界，各子域细节见 `01`～`05` 分册）  
适用环境：Windows + 公司内部 OpenAI 兼容模型 API + 本地轻量化存储（DuckDB + Parquet + SQLite）

## 1. 文档分册与并行开发分工

为支持多人并行开发与独立演进，本系统详设拆分为 6 份职责正交的文档（统一存于仓库 `docs/` 目录）：

| 文档 | 管辖层级 | 对外暴露的唯一稳定界面 | 独立验收重点 |
| --- | --- | --- | --- |
| **`00_ARCHITECTURE_OVERVIEW.md`**（本文） | 全局总纲 | 全局 `EvidenceType`、统一 `DrillLevel/DataLevel`、M:N 会话/数据集契约、`ChartSpec`、`CodeHandoffPayload` 与 JSON 安全边界 | 跨层接口一致性、CI 静态契约门禁 100% 全绿 |
| **`01_DATA_ETL_AND_STORAGE.md`** | Layer 1：数据底座与极速 ETL | 不可变 `file_id` 前缀分源 Parquet（含 8 大系统坐标与预补齐列）+ `:memory:` DuckDB 临时安全视图 + SQLite 三表元数据 + `logs/etl.jsonl` | `quote=''` 行号 1:1 零偏移、非 ASCII 正文 GBK 探测、分小区迟滞 `radio_slot`、最大规格稀疏数组裁剪、Windows 零锁 |
| **`02_TOOLCHAIN_AND_ANALYSIS.md`** | Layer 2：领域工具链与算法 | 扁平参数 + 显式 `op/chart_type` 6 工具 + 含 `claimable_metrics` 的 `ToolArtifact` + `ChartSpec JSON` + 受控 SQL 沙箱 | `EvidenceType` 1:1 映射、`freqUserRbNum` 混杂剥离、`sounding_round` 轮发去重、`symIdx×RB` 大气波导指纹、SQL 锁死外部文件访问 |
| **`03_AGENT_ORCHESTRATION_AND_EVAL.md`** | Layer 3 & 4：Agent 编排、日志效能、工作台与评测 | LangGraph 状态机、10 类意图与全套 8 剧本、`{{claim:id}}` 零误杀核验、结构化前置脱敏日志、`FastAPI + SPA` 与 Eval 套件 | 意图分类与门禁拦截率、`claimable_metrics` 选径零幻觉率、`/resume` 挂载漂移检测、JSONL 100% 语法合法 |
| **`04_CODE_AGENT_COLLAB_AND_CASE.md`** | 跨层协同：基带源码精细化 | 离线定点量纲（`scale/unit`）与哨兵抽取 SOP、在线 `CodeHandoffPayload` 协议、提示词模板与两个端到端实战案例 | `source=HUMAN` 零覆盖、源码 `code_ref` 可追溯、窄带/限幅隐藏条件固化闭环 |
| **`05_DEVELOPMENT_PLAN.md`** | 工程执行：分阶段分批研发计划 | 4 条并行泳道编制、5 大阶段 × 12 批次（Batch 0～5.2）依赖拓扑、每批次模块交付清单、DoD 准出门禁与风险缓解预案 | 第 4 周交付零 LLM CLI MVP、第 9 周交付 Web 智能工作台、全周期质量零退化 |

## 2. 核心业务场景与演进策略

首版聚焦单源 `NR_SRS.*.csv`（单文件最大 200 MB、实测约 3,907～4,186 列 TLV 宽表）快速落地，同时在数据模型、时间轴与表头命名空间上**原生预留多源（L2 537 调度跟踪、信令、小区统计）零重构扩展位**，并与 **Code Agent** 建立离线字典补齐和在线源码定界双轨协同（详见 `04` 分册）：

1. **单会话多数据集自由管理与非同期 A/B 对比**：单个诊断会话可挂载 0～N 个可自定义命名的数据集，零拷贝复用底层 Parquet，按会话级别名与 `role_arm`（A/B/SINGLE/BATCH）自动完成背景混杂体检（含 `freqUserRbNum` 变带宽功率谱密度阶跃、`bwpId`、`ktcIdx`、`compFlag=0` 服务态与 RSRP 分桶）与豁免总开关的同质物理切片对比（`ab_eligible_cohort`）。
2. **连续测试数据中的突变检测、符号级干扰定界与波形对比**：基于分小区展开的 `radio_slot`（细粒度叠加 `symIdx/14` 亚时隙偏移）与 `data_level` 分线扫描突变，支持 `symIdx × RB` 热力图秒级捕获 **5G TDD 大气波导 / 远端交叉时隙干扰（Remote CLI）符号递减指纹**，输出适配 ECharts 5 `large: true` 多序列分离的 `ChartSpec JSON`。
3. **多份数据中的指标非零占比 / 生效比例与批量基准分析**：并列统计**条目级（`record`）、轮发去重级（`sounding_round`，消除 1T4R 4 行 vs 2T4R 2 行权重放大偏差）与连接段级（`segment`）**占比，严格区分三值逻辑中的显式 `FALSE` 与缺失 `UNKNOWN`，非互斥或批量对比自动输出 `BAR_CHART`。
4. **单份数据内多指标联动与预期校验**：结合时滞、分段相关性、第三指标三角验证与第一性原理标尺判断预期；对 `scale: null` 待源码补齐字段或违背物理预期的异常自动封装 `CodeHandoffPayload` 交接 Code Agent。

## 3. 四层系统架构与工程目录

```mermaid
flowchart TB
    subgraph L4["Layer 4: 交互、观测与评测层（见 03/04 分册）"]
        CLI["CLI 入口（ingest / diagnose / explain / serve / eval）"]
        UI["FastAPI + 轻量 SPA 工作台（多数据集管理 / ECharts 5 同源渲染 / 框选直连 / 日志效能看板）"]
        CODE["Code Agent 协同轨道（04 分册：离线定点 scale/哨兵补齐 + 在线隐藏分支定界）"]
        OBS["四类前置脱敏结构化日志 + Eval 评测体系（Golden Set / 确定性断言 / LLM-as-a-Judge）"]
    end

    subgraph L3["Layer 3: LangGraph 编排与闭环引擎（见 03 分册）"]
        PLAN["1. plan_and_scope（两阶段意图矩阵路由 + mount_config_hash + Goal Ledger）"]
        LOOP["2. analyze_loop 子图（工具调度 / 仅折叠 ToolMessage.content / HITL interrupt / 纯 Python Closure Gate）"]
        SYNTH["3. synthesize_and_render（证据冻结 / claimable_metrics 点选 + {{claim:id}} 零误杀核验 / Jinja2 渲染）"]
        PLAN --> LOOP --> SYNTH
    end

    subgraph L2["Layer 2: 6 个最小正交原子工具（与诊断方法论解耦，见 02 分册）"]
        T_CALC["计算与时序原语（inspect_schema / compute_stats[显式op] / analyze_series[显式op]）"]
        T_VIEW["呈现与安全溯源原语（render_chart[5类ChartType] / drilldown_and_sql[禁外部访问沙箱] / search_knowledge）"]
    end

    subgraph L1["Layer 1: 极速数据底座（见 01 分册）"]
        ETL["非ASCII编码探测 + quote='' 零偏移预扫 + 单趟Pass1 + 分小区迟滞radio_slot + ETL预补齐"]
        DB["file_id 前缀分源 Parquet(主表+稀疏长数组) + :memory: DuckDB TEMP VIEW + SQLite 三表元数据"]
        ETL --> DB
    end

    L4 --> L3
    LOOP --> L2
    L2 --> L1
    UI -.->|"GET /api/drilldown 直连内存 DuckDB"| L1
    L1 -.->|"logs/etl.jsonl"| OBS
    L2 -.->|"logs/tool_exec.jsonl"| OBS
    L3 -.->|"logs/agent_trace.jsonl"| OBS
    UI -.->|"logs/feedback.jsonl"| OBS
    SYNTH -.->|"CodeHandoffPayload"| CODE
    CODE -.->|"带 code_ref 的 YAML/MD 补丁 (经 validator.py)"| L2
```

### 工程目录结构

```text
srs-agent/
├── pyproject.toml                       # 依赖锁定（uv / poetry）
├── .env.example                         # 公司内部模型 API、预算、日志开关与 Windows 路径配置
├── docs/                                # 模块化设计说明书（00 ~ 04 + CHANGELOG_v6.0 / v6.1）
├── knowledge_assets/                    # 权威知识源（Git 管理，受 CI validator.py 100% 强校验）
│   ├── field_catalog/                   # 按小写 source_type 命名空间隔离的字段字典
│   │   ├── _concepts.yaml               # 8 个系统坐标、物理角色本体与第一性原理因果图（v2.1）
│   │   ├── l1_srs/v1.yaml               # L1 SRS 字段语义、终端能力流数、稀疏长数组 dtype 与哨兵规则（v3.1）
│   │   └── l2_537/v1.yaml               # 预留：Phase 5 接入 L2 537（实际调度流数 Rank 等）
│   ├── playbooks/                       # 声明式诊断剧本与意图矩阵（全套 8 个标准剧本 + intent_matrix.yaml）
│   │   ├── intent_matrix.yaml           # 正交四维十类意图路由矩阵
│   │   ├── data_audit.yaml              # 1. 数据体检剧本
│   │   ├── metric_observe.yaml          # 2. 趋势与分布观测剧本
│   │   ├── changepoint_diagnose.yaml    # 3. 突变定位与时频/符号下钻剧本
│   │   ├── ab_comparison.yaml           # 4. 非同期 A/B 对比剧本
│   │   ├── batch_benchmark.yaml         # 5. 多数据集批量横向基准剧本
│   │   ├── feature_audit.yaml           # 6. 特性三值生效与规格审计剧本
│   │   ├── metric_coupling.yaml         # 7. 多指标联动与物理预期校验剧本
│   │   └── micro_drilldown.yaml         # 8. 单点溯源与框选精细核查剧本
│   ├── features/                        # 特性规则（如 spf.md v3.1：含 ab_eligible_cohort 与 3x3 异常象限）
│   └── cases/                           # 人工与 Code Agent 固化的图文案例包
├── frontend/                            # 轻量 SPA 源码（Vite + ECharts 5 + 离线播放器）
├── src/srs_agent/
│   ├── schemas.py                       # 全局枚举 + DrillLevel/DataLevel + ClaimableMetric + ChartSpec + CodeHandoffPayload
│   ├── logging_ctx.py                   # contextvars 关联头 + 序列化前递归键值脱敏 + 线程安全 JSONL 写入
│   ├── safe_sql.py                      # 只读 AST/视图白名单 + DuckDB enable_external_access=false + 超时硬中断
│   ├── verifier.py                      # claimable_metrics/JSONPath 核验 + {{claim:id}} 回填 + 无线实体豁免扫描
│   ├── knowledge/validator.py           # CI 静态契约门禁（修复 c 前缀漏检、全工具 op 映射与剧本存在性校验）
│   └── ...                              # data / tools / agent / reporting / app 模块
├── prototypes/                          # 可直接运行的 v6.1 ETL 基准脚本与 4 个交互界面演示原型
└── tests/                               # 跨层契约、ETL 边界、SQL 沙箱、核验器与日志脱敏自动化单测
```

## 4. 全局枚举与核心跨层数据契约（`src/srs_agent/schemas.py`）

各模块间严禁私自透传未校验的裸字典或数据库游标，统一通过 `src/srs_agent/schemas.py` 中的 Pydantic v2 模型交接：

* **`EvidenceType`（19 项全局唯一证据枚举）**：新增 `BAR_CHART = "bar_chart"`，与 `ComputeStatsOp`（7 项）、`AnalyzeSeriesOp`（3 项）、`ChartType`（`cdf / scatter / heatmap / pie / bar` 5 项）严格 1:1 映射，彻底闭合非互斥原因拆解与多数据集排行条形图的返回契约。
* **统一双层粒度枚举（消灭四处枚举分裂）**：
  * **`DrillLevel`**（分析与呈现聚合粒度）：`cell / segment / sounding_round / resource / freq_rb / sym_rb / window / record`；
  * **`DataLevel`**（字段字典物理层级）：`cell / ue / resource / stream / antenna / beam / rb / pdp / record / unknown`。
* **`DatasetAsset` & `AnalysisContext`**：`DatasetAsset` 显式携带 `scs_khz: Literal[15, 30, 60, 120] = 30`；`AnalysisContext` 自动计算 `mount_config_hash`，在 HITL `/resume` 恢复时拦截侧边栏数据集勾选或 `role_arm` 漂移。
* **`ToolArtifact.claimable_metrics` & `VerifiedClaim.claim_id`**：工具产物预计算差值并输出扁平可引用指标目录 `claimable_metrics`，配合 `{{claim:c1}}` 模板回填与无线实体豁免核验器（`src/srs_agent/verifier.py`），兼顾 100% 数值零幻觉与 0 实体编号误杀。
* **`ChartSpec`（ECharts 5 同源规约）**：适配 ECharts 5 `large: true` 模式下单序列不支持混排不同 `symbol` 的限制，显式将 `normal`（`●`）、`extreme`（`◇`）、`sentinel_top`（顶层独立通道 `✕`）拆分为独立 `ChartSeriesSpec`，并内置 `bwpId` 与 `freqUserRbNum` 切换 `mark_lines` 及 `symIdx` 亚时隙偏移开关。

## 5. 分阶段实施路线图与跨模块交付门禁

| 阶段 | 负责分册 | 核心交付物 | 跨模块交付门禁 |
| --- | --- | --- | --- |
| **Phase 1：数据底座与核心工具（无 LLM）** | `01` + `02` | v6.1 极速 ETL（`quote=''` 零偏移 + 非 ASCII 编码探测 + 分小区迟滞 `radio_slot` + ETL 预补齐 + 稀疏数组清洗）、`:memory:` DuckDB 视图、6 原子工具、`safe_sql.py`、`ChartSpec` | 34 文件（6.4 GB）并发入库 < 5 分钟；多小区 `1023↔0` 交错零误跳；GBK 正文零误判；`read_text('.env')` 100% 拦截；CI `validator.py` 全绿 |
| **Phase 2：意图路由、LangGraph 闭环与日志体系** | `03` | 两阶段意图路由、全套 8 剧本挂载、仅折叠 `.content` 的消息管理、前置脱敏 `logging_ctx.py`、`Closure Gate`、`claimable_metrics` + `{{claim:id}}` 核验 | 跑通 10 类意图核心用例；含转义引号的敏感日志 100% 合法 JSON；`小区 101 / 1T4R / RB 96-143` 零误杀降级 |
| **Phase 3：混合检索、自进化与 FastAPI 工作台** | `02` + `03` | `VERIFIED` 提权 Hybrid RAG、HITL `mount_config_hash` 校验恢复、`FastAPI + SPA`（多数据集配置 + ECharts 5 三序列散点/符号级热力/分母同步饼图 + 效能看板） | 重命名会话/数据集零断链；修改挂载后 `/resume` 准确提示漂移；单命令 `srs-agent serve` 零 Node 依赖运行 |
| **Phase 4：Code Agent 源码协同与 Eval 评测** | `03` + `04` | 30 条 `golden_dataset.jsonl`、探针榜驱动 Code Agent 离线补齐 `taValue/srsMaxTmDelay` `scale` 与在线 `CodeHandoffPayload` 闭环 | 产出量化评测基线；`source=HUMAN` 规则零覆盖；源码补丁 100% 通过 `validator.py` |
| **Phase 5：多源扩展（接入 L2 537）** | `01` + `02` | `l2_537/v1.yaml`（严格区分 L2 实际调度流数 Rank 与 L1 SRS 终端能力流数 `ueLayerNum`）、`ASOF JOIN` | 零重构接入双源且表头/语义零冲突；100% 通过多源黄金算例 |
