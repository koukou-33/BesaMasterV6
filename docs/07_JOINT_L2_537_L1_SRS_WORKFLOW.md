# L2 537 + L1 SRS 基于 AMBR 拉齐的 5 步联合对照分析固化流程

本文档记录已固化至系统内核（`data/joint_l1_l2.py` + `tools/joint_analysis.py` + `playbooks/cross_layer_l1_l2.yaml`）的 **L2 537 调度跟踪与 L1 SRS 测量跟踪联合分析标准工艺**。

---

## 前提条件
- 实验室或外场对比测试中，同一用户的 **`ambr`** 在单次测试及 A/B 对比测试之间保持恒定不变。
- 单次测试内，一个 `ambr` 可能因重接入、小区切换等原因对应多个 **`crnti`**（及各自的活跃时间段）。

---

## 固化 5 步分析工艺与计算公式

### 步骤 1：确认 AMBR ↔ CRNTI 映射与活跃时间段（`extract_ambr_crnti_mapping`）
- 数据源：`v_l2_537_valid`（537 跟踪）
- 输出：每个 `ambr` 对应的有序 `crnti` 列表、每个 `crnti` 的 `[start_tti, end_tti]`、`[start_time, end_time]`、总行数与有效 DRB 行数，并检测跨 AMBR 复用的 `shared_crntis_across_ambrs`（供步骤 4 按时间段防串户过滤）。

### 步骤 2：计算每用户 L2 537 核心调度指标（`compute_l2_537_user_kpis`）
- 严格筛选条件：`schErrCode == 0x0`（兼容 `0x0 / 0x00 / 0`）且 `schType == DRB`
- 固化公式（按 `ambr` 聚合）：
  - **谱效**：$\text{Spectral Efficiency} = \dfrac{\sum \text{tb0TbByteLength}}{\sum \text{allocRbNum}}$（单位：`Byte/RB`）
  - **SRS 权占比**：$\dfrac{\text{CNT}(\text{weightTypeDlsch} == \text{SRS})}{\text{CNT}(\text{weightTypeDlsch})}$
  - **PMI 权占比**：$\dfrac{\text{CNT}(\text{weightTypeDlsch} == \text{PMI})}{\text{CNT}(\text{weightTypeDlsch})}$
  - **开环权占比**：$\dfrac{\text{CNT}(\text{weightTypeDlsch} == \text{OPENLOOP})}{\text{CNT}(\text{weightTypeDlsch})}$
  - **SU 占比**：$\dfrac{\text{CNT}(\text{suOrMuFlag} == \text{SU})}{\text{CNT}(\text{suOrMuFlag})}$（同步输出 MU 占比与均值 `suRank` / `schRank` / `cw0SuMcs` / `tb0SchMcs`）

### 步骤 3：绘制每 AMBR 的 L2 537 双时序图（`extract_l2_537_user_series`）
- 严格筛选 `schErrCode == 0x0` 且 `schType == DRB`，按 **`tti` 升序**排列，横轴统一格式化为 **`HH:MM:SS`**：
  1. **图 1（Rank 时序图）**：纵轴 `suRank`、`schRank`
  2. **图 2（MCS 时序图）**：纵轴 `cw0SuMcs`、`tb0SchMcs`

### 步骤 4：按 AMBR 关联其全部 CRNTI 统计 L1 SRS 并出图（`compute_l1_srs_user_summary_and_series`）
- 在 `v_l1_srs_valid` 中关联该 `ambr` 对应的全部 `crnti`（存在复用时自动叠加时间窗过滤），并自动扫描所有 **`bwpId` 切换点** 与 **`bwpReConfigFlag == 1`** 事件，在以下每张图上绘制带标签的**竖虚线**：
  - **4.1 汇总指标**：特性生效比例（默认 `codeUsrSpfFlag`，可自定义 `feature_flag_field`，遵循 DTX 剔除与流控覆盖口径）、均值 `usrRsrp`、均值 `preSinr`、均值 `srsUeNiDb`、BWP 切换/重配次数
  - **4.2 信道可靠性图**：`cheReliaRho[0] / 32767`、`cheReliaRho[1] / 32767` + 特性标志位（独立右 Y 轴阶梯叠加）+ BWP 竖虚线
  - **4.3 赋形增益图**：`instBfSinrGain[0]`、`instBfSinrGain[1]` + 特性标志位（右轴叠加）+ BWP 竖虚线
  - **4.4 分端口 RSRP 图**：`portFreqRsrpUser[0]`、`portFreqRsrpUser[1]`、`portFreqRsrpUser[2]`、`portFreqRsrpUser[3]` + 特性标志位（右轴叠加）+ BWP 竖虚线

### 步骤 5：同 AMBR 跨 A/B 两组拉齐细化对比（`compare_joint_ambr_ab`）
- 自动匹配两组共有 `common_ambrs = A ∩ B`（严禁跨不同 AMBR 强行拉齐，单独披露仅单侧存在的 AMBR）；
- 为每个共有 AMBR 输出：
  - **L2 537 + L1 SRS 全维度 A vs B 差值与相对变化表**（含无线环境拉齐核查与 L1→L2 收益归因链）；
  - **5 组上下分面拉齐对比图**（上方子图为 Arm A、下方子图为 Arm B，全量保留 BWP 竖虚线与特性标志位右轴叠加）。

---

## 三种调用入口

### 1. 自然语言工作台对话（自动触发 `cross_layer_l1_l2_v1`）
在会话中挂载含 L1 SRS + L2 537 的 1 份或 2 份数据集后直接提问：
- 单份：`请基于 537 和 SRS 做 AMBR 联合分析，统计谱效、权值占比、SU/MU 占比并画图`
- A/B 对照：`拉齐相同 AMBR 对比两组数据的 537 谱效、权值占比和 SRS 特性收益`

### 2. HTTP API
- 直接导入（支持配置单个或多个**文件夹路径**递归扫描；按文件名前缀确定性分流：`NR_SRS*` 走 L1 SRS 管道，`Dest_T537*` 走 L2 537 流式管道，未命中明确前缀时回退表头探测）：`POST /api/datasets/import-jobs`
- 非阻塞挂载 L2 537（推荐，支持实时进度轮询与一键取消）：`POST /api/datasets/{dataset_id}/attach-l2-jobs` `{"input_paths": ["/path/to/Dest_T537_dir"], "scs_khz": 30}`（兼容同步 `POST /api/datasets/{dataset_id}/attach-l2` 及 16MB 分片直写 `POST /api/datasets/upload-sessions` 传 `target_dataset_id`）
- 执行 5 步联合分析：`POST /api/joint-analysis` `{"dataset_ids": ["ds_a", "ds_b"], "feature_flag_field": "codeUsrSpfFlag"}`

### 3. CLI 命令
```bash
srs-agent attach-l2 --dataset ds_a /path/to/537_a.csv
srs-agent attach-l2 --dataset ds_b /path/to/537_b.csv
srs-agent joint-analyze --dataset ds_a ds_b --feature-flag codeUsrSpfFlag
```
