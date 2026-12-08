# 02. 极简正交工具链与图形呈现详细设计

版本基线：v6.1（Layer 2 独立子域详设：全工具 `op/chart_type` 与 19 项 `EvidenceType` 1:1 对齐 + `sounding_round` 轮发去重与 `sym_rb` 大气波导指纹粒度 + `freqUserRbNum` 变带宽混杂剥离 + `SET enable_external_access=false` SQL 沙箱 + ECharts 5 `large:true` 三序列分离 `ChartSpec`）  
适用范围：`src/srs_agent/tools/`、`src/srs_agent/safe_sql.py`、`src/srs_agent/knowledge/`、`reporting/chart_spec.py`  
核心交付界面：消费 Layer 1 的 `:memory:` DuckDB 临时安全视图，向上层编排层提供 **6 个与诊断方法论解耦的最小正交原子工具 + 含扁平 `claimable_metrics` 与预计算差值的 `ToolArtifact` + `ChartSpec JSON`**

## 1. 设计原则：工具与诊断方法论彻底分离 + 底层无线数学铁律

1. **只做客观原语，不写死诊断套路**：Layer 2 仅负责客观统计、时序数学、声明式图形规约、受控沙箱溯源与知识检索；业务排查套路全部由 `knowledge_assets/playbooks/*.yaml` 声明。
2. **底层无线数学口径强保证**：
   * **抗单脉冲绑架并列指标**：对 RSRP/NI 等功率指标，同时输出线性功率均值（`10*log10(mean(10^(x/10)))`）、**稳态中位数 `P50`** 与**脉冲毛刺度 `burst_spread_db = P95 - P50`**，防止单个 `+20 dB` 突发干扰点绑架整窗线性均值；
   * **预计算差值与扁平 `claimable_metrics`**：所有对比原语由 Python/DuckDB 直接算好 `delta_abs / delta_db / delta_pp` 并登记入 `ToolArtifact.claimable_metrics`，**严禁留给 LLM 心算加减法或盲猜 JSONPath**；
   * **三值逻辑、同质切片与分母守恒**：严格区分 `FALSE` 与 `UNKNOWN`；A/B 特性增益对比默认采用豁免总开关的物理同质切片（如 `spf.md` 的 `ab_eligible_cohort`）；`partial` 覆盖精确比率一律置 `NULL`。

## 2. 六个最小正交原子工具契约

| 工具名 | 唯一客观职责 | 核心扁平入参 | 产出的 `EvidenceType`（1:1 严格对齐） |
| --- | --- | --- | --- |
| **1. `inspect_schema`** | 盘点当前会话启用数据集、小区实例与时钟域 `domain_id`、短行/损坏行/流控审计、ETL 预补齐比例、活跃主表列及稀疏长数组实际有效通道数（如 `rxAntNum=64`） | `dataset_ids`, `keyword_filter`, `include_dropped_null_cols` | `schema_overview` |
| **2. `compute_stats`** | **通用统计与对比计算器（必填 `ComputeStatsOp`）**：<br>• `summary`：线性均值、算术均值、分位数（P05~P99）、脉冲毛刺度（`P95-P50`）与哨兵计数<br>• `compare_groups`：两组（A vs B）指标及预计算差值（支持 `cohort_rule_id` 如 `ab_eligible_cohort`）<br>• `check_confounders`：**全维无线混杂体检**（样本量、NI 基线、**`freqUserRbNum` 带宽分布、`bwpId`、`ktcIdx` 梳齿、`srsPeriod`、`compFlag=0` 服务态占比、`ueLayerNum/selLayerNum` 终端形态**、流控覆盖与时间跨度）<br>• `stratify_compare`：按 `(freqUserRbNum, RSRP 分桶)` 等联合分层对比，剥离窄带跳频功率谱密度抬升假象<br>• `rank_subgroups`：跨粒度 6 维效应量排名（召回 `a2 vs b2`、单天线或特定符号异常）<br>• `activation_ratio`：**三层粒度（`record` / `sounding_round` / `segment`）**三值占比、非互斥 `OFF` 拆解与 `3×3` 三值异常象限<br>• `window_series`：按左闭右开 `radio_slot` 窗口聚合序列 | `op`, `dataset_ids`, `metrics`, `drill_level`, `group_by`, `stratify_by`, `filter_a`, `filter_b`, `window_slots`, `flag_field`, `feature_rule_id` | `stats_summary` / `group_comparison` / `confounder_check` / `stratified_comparison` / `subgroup_rank` / `activation_ratio` / `window_series` |
| **3. `analyze_series`** | **通用时序与联动数学引擎（必填 `AnalyzeSeriesOp`）**：<br>• `profile`：按 `data_level` 分线提取 6 维波形特征<br>• `changepoint`：在同 `(cell_key, domain_id)` 内扫描变点（自动标注已知 `bwpId` 与 `freqUserRbNum` 带宽切换边界防误报）<br>• `coupling`：同轴计算突变时滞 `Δt_onset`、互相关与分段 Spearman 秩相关 | `op`, `dataset_id`, `metrics`, `drill_level`, `scope_filter`, `segment_mode`, `window_slots` | `series_profile` / `changepoint_scan` / `metric_coupling` |
| **4. `render_chart`** | **通用声明式绘图原语（必填 `ChartType`，产出 `ChartSpec JSON` + 按需离线 HTML）**：支持 `cdf / scatter / heatmap / pie / bar`；当 `pie` 遇到非互斥多条件（Σ > 100%）或 `≥3` 数据集横向对比时自动降级并产出 `bar_chart` | `chart_type`, `dataset_ids`, `x`, `y`, `z`, `color_by`, `facet_by`, `agg_func`, `breakdown_by`, `drill_level`, `scope_filter`, `highlight_ranges` | `cdf_chart` / `scatter_chart` / `heatmap_chart` / `pie_chart` / `bar_chart` |
| **5. `drilldown_and_sql`** | **毫秒级溯源回查 + 纵深锁死只读 SQL 沙箱（`src/srs_agent/safe_sql.py`）**：① `explain_result`：回查宽表行、`source_file:file_row_id` 及按 `rxAntNum` 去空清洗后的稀疏长数组；② `run_safe_sql`：静态拦截外部表函数（`read_text/read_csv/parquet_scan/getenv`）+ 仅允许白名单视图 + **`SET enable_external_access = false;`** + 独立守护线程 `15s` `con.interrupt()` | `artifact_id / record_id / slot_range / rb_range` 或 `sql, purpose` | `evidence_drilldown` / `sql_exploration` |
| **6. `search_knowledge`** | **分源 `VERIFIED` 提权 Hybrid RAG**：SQLite FTS5 + 向量检索字段字典、第一性原理、Playbook、特性规则与案例（`VERIFIED` 5～10× 提权） | `query`, `asset_types`, `source_types`, `include_unmapped`, `top_k` | `knowledge_retrieval` |

## 3. 六大标准分析粒度（`DrillLevel`）与轮发去重 / 符号级指纹

| `DrillLevel` | 分组/聚合核心键 | 无线维护定位视角 |
| --- | --- | --- |
| **`cell`**（L1 小区实例级） | `cell_key`（`logicCellId_l2PhyCellInst`） | 宏观定界单小区/单物理实例问题还是全站共性 |
| **`segment`**（L2 用户连接段级） | `segment_id` | 区分全小区普发还是个别边缘/异常终端拉偏 |
| **`sounding_round`**（L2.5 轮发去重级） | `(segment_id, round_seq)` | **消除 1T4R vs 2T4R 资源行数权重偏差**：在单 `segment_id` 内，按 `resourceId <= LAG(resourceId)` 回卷（或间隔超过单次轮发窗）将同一轮信道探测的 1/2/4 条资源记录聚为 1 轮：`ALL(flag=1)→ON`、`ALL(flag=0)→OFF`、跨资源不一致标 `CROSS_RESOURCE_CONFLICT` |
| **`resource`**（L3 轮发资源级） | `(segment_id, resourceId)` | 区分全天线恶化还是 1T4R 中某根终端发射天线/单轮发资源独立劣化或 DTX |
| **`freq_rb`**（L4 频域位置级） | `(freqUserRbStart, freqUserRbNum)` | 暴露窄带外干扰、特定跳频子带碰撞或变带宽功率谱密度阶跃 |
| **`sym_rb`**（L4.5 OFDM 符号×RB 级） | `(symIdx, rb_bin)` 或 `(slot_in_frame, symIdx)` | **秒级定界 5G TDD 大气波导 / 远端交叉时隙干扰（Remote CLI）**：捕获 Special Slot 内前序 SRS 符号（如 `symIdx=10/11`）高底噪、后序符号（`symIdx=12/13`）单调衰减的铁证指纹 |

## 4. ECharts 5 + `ChartSpec JSON` 呈现规范与真实引擎护栏

`ChartSpec` 模型（定义于 `src/srs_agent/schemas.py`）作为工作台 SPA 与单文件离线 HTML 的唯一共享契约，强制落实以下工程细节：

1. **适配 ECharts 5 `large: true` 的三序列分离散点图（`scatter`）**：
   * **工程铁律**：ECharts 5 开启 `large: true` 高性能 Canvas 模式后，**同一 `series` 内不支持按数据点混排不同 `symbol` 与样式**；因此 `render_chart` 必须在后端将每个指标拆分为 3 个独立 `ChartSeriesSpec`：
     1. `channel_role="normal"`（`symbol="circle", large=true`）：承载 10 万～30 万常规散点；
     2. `channel_role="extreme"`（`symbol="diamond", large=false`）：承载少量物理极端值点（`is_extreme_value=true`）；
     3. `channel_role="sentinel_top"`（绑定顶层 24px 独立矮 `grid`，`symbol="path_cross"`）：按列级独立承载 `32767/-32768` 等测不到哨兵点，绝不隐藏同行其他正常指标。
   * **双配置切换参考线 + 亚时隙符号偏移**：同时自动绘制 `bwpId` 切换线与 **`freqUserRbNum` 带宽跳变线**；当 `dataZoom` 缩放跨度 `≤ 2s` 时，横坐标自动叠加 `radio_slot + symIdx / 14.0` 亚时隙偏移，彻底解决同 Special Slot 内多符号 SRS（如 `symIdx=12, 13`）散点重叠无法点选的问题。
2. **多视角 2D 时频/符号热力图（`heatmap`）**：
   * 支持 `facet_by=resourceId` 4 联图、`slot_in_frame × RB` 以及新增的 **`symIdx(0..13) × RB` 符号级干扰指纹视图**；
   * 聚合切换默认并列 `P50`（稳态底噪）、`P95 - P50`（脉冲毛刺度）与 `linear_mean`，无数据格严格传 `null` 留空，框选回查透传整型 `slot_range / rb_range / sym_indices` 与 `partial` 覆盖标记。
3. **三值守恒环形图与自动条形降级（`pie` ↔ `bar`）**：
   * 主环仅用于互斥守恒（Σ = 100%）构成，切换 `record / sounding_round / segment` 三档粒度时主环与 `OFF` 子面板分母强制同步；
   * 非互斥多条件拆解（Σ > 100%）或 `≥3` 份数据集横向对比自动产出 `ChartType.BAR`（`EvidenceType.BAR_CHART`）。

## 5. Layer 2 独立验收门禁

| 验收项 | 强制断言 |
| --- | --- |
| **契约与预计算完整性** | 全部工具 `op / chart_type` 与 19 项 `EvidenceType` 1:1 映射；对比产物 100% 包含预计算差值与扁平 `claimable_metrics` |
| **SQL 沙箱零逃逸** | `SELECT * FROM read_text('.env')`、多语句 `;`、未授权表名均被 `validate_readonly_sql` 与 `enable_external_access=false` 双重拦截；死循环慢 SQL 在 15s 内被 `con.interrupt()` 终止 |
| **无线专业口径** | SPF A/B 增益对比使用豁免 `c1` 的 `ab_eligible_cohort`，关开关组 Arm A 正常召回同质样本；`activation_ratio` 准确输出 `sounding_round` 去重口径；`symIdx × RB` 热力图准确暴露符号递减干扰 |
| **ECharts 5 `large:true` 兼容** | 20 万点散点按 `normal / extreme / sentinel_top` 三序列分离无样式丢失、无单列哨兵连坐隐藏；`≤ 2s` 视口下同 Slot 双符号（`symIdx=12,13`）清晰分离可独立点选 |
