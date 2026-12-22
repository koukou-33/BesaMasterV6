# L2 537 + L1 SRS 基于 AMBR 拉齐的 5 步联合对照分析固化流程

本文档记录已固化至系统内核（`data/joint_l1_l2.py` + `tools/joint_analysis.py` + `playbooks/cross_layer_l1_l2.yaml`，同步挂载于在线原语 `run_stat_tool(op="domain_workflow", workflow="joint_l1_l2")`）的 **L2 537 调度跟踪与 L1 SRS 测量跟踪联合分析标准工艺**（已对齐 **V-72 / V-73** 实现）。

---

## 前提条件与时间对齐原则

- 实验室或外场对比测试中，同一用户的 **`ambr`** 在单次测试及 A/B 对比测试之间保持恒定不变。
- 单次测试内，一个 `ambr` 可能因重接入、小区切换等原因对应多个 **`crnti`**（及各自的活跃时间段）。
- **SFN-1024 连续解绕与 `ts_epoch_ms` 跨层 `ASOF LEFT JOIN`**：
  - `etl_l2_537.py` 对 L2 537 的 `radio_slot` 跨 SFN-1024 周期连续解绕；
  - `duckdb_session.py` 中的跨层视图 `v_segment_window` 在 L1 与 L2 均具备墙钟时间列时按 **`ts_epoch_ms` 执行 `ASOF LEFT JOIN`**（5,000 ms 容差与 L1 观测窗边界守卫防陈旧误配；任一层缺墙钟列时回退 `radio_slot`），并同步投影全量核心 L1/L2 指标（含 `postSinrPerUe[1..3]`、`instBfSinrGain[1..3]`、`bfgain_stream_spread_db`、`role_arm`、`ambr`），支持 `15 / 30 / 60 / 120 kHz` 子载波间隔 `scs_khz` 动态参数化。
- **Decision 2（跨层严格交集裁剪 vs 单层全时段视图）**：
  - 当执行跨层 L1+L2 联合对比时，引擎通过 `compute_l1_l2_overlap_window` 将 L2 与 L1 统计严格裁剪至 **`L1 ∩ L2` 重叠时间窗**（`overlap_cropped=True`，同时确保仅出现在 L2 侧的 AMBR 其 KPI 与时序图口径一致）；
  - 独立查看单层视图（纯 L1 SRS 或纯 L2 537 独立查询）时，始终保持完整时间范围不裁切。
- **覆盖率与流控真实透传**：当底层 `v_audit_rows > 0`（存在流控截断或行损坏记录）时，联合分析产物真实传播 `coverage_status="partial"`。

---

## 固化 5 步分析工艺与计算公式

### 步骤 1：确认 AMBR ↔ CRNTI 映射与活跃时间段（`extract_ambr_crnti_mapping`）
- 数据源：`v_l2_537_valid`（537 跟踪）
- 输出：按自然数值顺序（`_natural_ambr_sort_key`）排列的每个 `ambr` 对应的有序 `crnti` 列表、每个 `crnti` 的 `[start_tti, end_tti]`、`[start_time, end_time]`、总行数与有效 DRB 行数，并检测跨 AMBR 复用的 `shared_crntis_across_ambrs`（供步骤 4 按时间段防串户过滤）。

### 步骤 2：计算每用户 L2 537 核心调度指标（`compute_l2_537_user_kpis` · Decision 1A 双口径 + `per_crnti`）
- **Decision 1A 双口径设计**（按 `ambr` 聚合，并同步输出细粒度 `per_crnti` 拆分消除同 AMBR 多 UE 混叠盲区）：
  1. **有效 DRB 口径（保留传统口径：`schErrCode == 0x0` 兼容 `0x0 / 0x00 / 0` 且 `schType == DRB`）**：
     - **谱效**（`spectral_efficiency`）：$\text{Spectral Efficiency} = \dfrac{\sum \text{tb0TbByteLength}}{\sum \text{allocRbNum}}$（单位：`Byte/RB`）
     - **权值占比**：SRS 权占比（`srs_weight_ratio_pct`）、PMI 权占比（`pmi_weight_ratio_pct`）、开环权占比（`openloop_weight_ratio_pct`）
     - **SU / MU 占比**：`su_ratio_pct` / `mu_ratio_pct`，以及均值 `mean_suRank`、`mean_schRank`、`mean_cw0SuMcs`、`mean_tb0SchMcs`
  2. **全量 DRB 口径（`schType == DRB`，不过滤 `schErrCode`，完整捕获误码与调度失败）**：
     - **误码与错误率**：`all_drb_rows`、`bler_pct`（BLER %）、`harq_nack_ratio_pct`（HARQ NACK 占比 %）、`sch_err_ratio_pct`（调度错误码占比 %）
     - **全量 DRB 调度均值**：`all_drb_total_tb_bytes`、`all_drb_total_alloc_rb`、`all_drb_spectral_efficiency`、`all_drb_mean_suRank`、`all_drb_mean_schRank`、`all_drb_mean_cw0SuMcs`、`all_drb_mean_tb0SchMcs`
  3. **Rank 剪刀差与 `per_crnti` 诊断**：
     - 同步计算 `mean_rank_gap = suRank - schRank`（及全量口径 `all_drb_mean_rank_gap`）与剪刀差告警标记 `rank_scissors_flag`，在 `per_ambr[ambr]["per_crnti"][crnti]` 与顶层 `per_crnti` 双出口暴露，精准定位单 UE 推荐流数与实际调度流数背离或局部高 BLER。

### 步骤 3：绘制每 AMBR 的 L2 537 双时序图（`extract_l2_537_user_series`）
- 筛选 `schErrCode == 0x0` 且 `schType == DRB`，基于 **`ts_epoch_ms`** 保留亚秒级时序精度并采用 **`(first, min, max, last)` 四元组保极值降采样**（按 `tti` / 时间升序，前端统一展示 UTC 墙钟 + 模 1024 SFN/Slot）：
  1. **图 1（Rank 时序图）**：纵轴 `suRank`、`schRank`
  2. **图 2（MCS 时序图）**：纵轴 `cw0SuMcs`、`tb0SchMcs`

### 步骤 4：按 AMBR 关联其全部 CRNTI 统计 L1 SRS 并出图（`compute_l1_srs_user_summary_and_series`）
- 在 `v_l1_srs_valid` 中关联该 `ambr` 对应的全部 `crnti`（存在复用时自动叠加时间窗过滤），保留 `ts_epoch_ms` 亚秒时间戳与四元组保极值降采样，并按 `(cell_key, crnti)` 独立扫描 **`bwpId` 切换点** 与 **`bwpReConfigFlag == 1`** 事件，在以下每张图上绘制带标签的**竖虚线**：
  - **4.1 汇总指标（射频功率严格采用线性功率均值）**：
    - 特性生效比例（默认 `codeUsrSpfFlag`，可自定义 `feature_flag_field`，遵循 DTX 剔除与流控覆盖口径）；
    - **线性功率均值**：`linear_mean_usrRsrp`（dBm）、`linear_mean_srsUeNiDb`（dBm）、`linear_mean_portFreqRsrpUser_[0..3]`（dBm）（同步保留 `mean_*` 兼容键映射至线性功率均值，杜绝对 dBm 算术平均）；
    - `mean_preSinr`（dB）、归一化 `mean_cheReliaRho_[0..3]_norm`、`mean_instBfSinrGain_[0..3]`（dB）、BWP 切换/重配次数。
  - **4.2 信道可靠性图**：`cheReliaRho[0..1]`（4 流及以上数据自动扩展至 `cheReliaRho[0..3]`）+ 特性标志位（独立右 Y 轴阶梯叠加）+ BWP 竖虚线。
    > **口径说明**：`v_l1_srs_valid` 已按 `l1_srs/v1.yaml` 的 `scale` 自动将 `cheReliaRho` 归一化至 `[0, 1]` 物理量程，**严禁再手工 `/ 32767`**；图表与报告标签已统一为 `cheReliaRho[0]` / `ρ[0]`（移除历史 `ρ[0]/32767` 旧标注）。
  - **4.3 赋形增益图**：`instBfSinrGain[0..1]`（4 流及以上数据自动扩展至 `instBfSinrGain[0..3]`）+ 特性标志位（右轴叠加）+ BWP 竖虚线。
  - **4.4 分端口 RSRP 图**：`portFreqRsrpUser[0..3]` + 特性标志位（右轴叠加）+ BWP 竖虚线。

### 步骤 5：同 AMBR 跨 A/B 两组拉齐细化对比（`compare_joint_ambr_ab`）
- 按自然序自动匹配两组共有 `common_ambrs = A ∩ B`（严禁跨不同 AMBR 强行拉齐，单独披露仅单侧存在的 AMBR）；
- 为每个共有 AMBR 输出：
  - **L2 537 + L1 SRS 全维度 A vs B 差值与相对变化表**（涵盖有效 DRB + 全量 DRB 双口径、Rank 剪刀差、4 流 `[0..3]` 赋形增益/相干性、基于 `linear_mean_usrRsrp` / `linear_mean_srsUeNiDb` / `mean_preSinr` 的无线环境拉齐核查，以及带显式物理单位 `Byte/RB` / `%` / `pp` / `dBm` / `dB` 的核验 Claim）；
  - **5 组上下分面拉齐时序对比图**（上方子图为 Arm A、下方子图为 Arm B，全量保留 BWP 竖虚线与特性标志位右轴叠加）；
  - **第 6 张图：同指标跨组变化对比柱状图（`ab_metric_change`，`build_joint_group_metric_compare_chart_spec`）**，上栏汇总全指标 A→B 变化幅度，下栏并列对比比例类（%）与调度/增益实测值。

---

## 工作台图表切换体验（Decision 3A）

当单轮对话同时产出 AMBR 联合套图与自定义分析图（如 `emit_chart` / 探针图 / `waveform_suite`）时，Web 工作台图表面板顶部自动激活 **`[联合图 (AMBR) | 自定义分析图 (N)]` 双源切换器**（`#chartSourceSwitcher`），支持流式 SSE 过程中与成稿后无损切换，同时由规范共享渲染器 `src/srs_agent/app/static/echarts_shared.js` 保证工作台与离线 `export-html` 100% 渲染一致。

---

## 三种调用入口

### 1. 自然语言工作台对话（自动触发 `domain_workflow(workflow="joint_l1_l2")` 或显式 `--shortcut joint_5step`）
在会话中挂载含 L1 SRS + L2 537 的 1 份或 2 份数据集后直接提问：
- 单份：`请基于 537 和 SRS 做 AMBR 联合分析，统计谱效、BLER、权值占比、SU/MU 占比并画图`
- A/B 对照：`拉齐相同 AMBR 对比两组数据的 537 谱效、权值占比、Rank 剪刀差和 SRS 特性收益`
- 若对话传入无法下推至联合工作流的自定义 `where_sql` 谓词，引擎将显式返回 `[WHERE_NOT_PUSHED_DOWN]` 警示与 `unpushed_where_predicates` 清单，提示改用 `run_sql` / 探针做子集切片。

### 2. HTTP API
- 直接导入（支持配置单个或多个**文件夹路径**递归扫描；按文件名前缀确定性分流：`NR_SRS*` 走 L1 SRS 管道，`Dest_T537*` 走 L2 537 流式管道，未命中明确前缀时回退表头探测）：`POST /api/datasets/import-jobs`
- 非阻塞挂载 L2 537（推荐，支持实时进度轮询、一键取消与 `15/30/60/120 kHz` `scs_khz` 参数）：`POST /api/datasets/{dataset_id}/attach-l2-jobs` `{"input_paths": ["/path/to/Dest_T537_dir"], "scs_khz": 30}`（兼容同步 `POST /api/datasets/{dataset_id}/attach-l2` 及 16MB 分片直写 `POST /api/datasets/upload-sessions` 传 `target_dataset_id`）
- 执行 5 步联合分析：`POST /api/joint-analysis` `{"dataset_ids": ["ds_a", "ds_b"], "feature_flag_field": "codeUsrSpfFlag"}`

### 3. CLI 命令
```bash
srs-agent attach-l2 --dataset ds_a /path/to/537_a.csv
srs-agent attach-l2 --dataset ds_b /path/to/537_b.csv
srs-agent joint-analyze --dataset ds_a ds_b --feature-flag codeUsrSpfFlag
```

