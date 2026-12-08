---
schema_version: feature_spec_v3_1
feature_id: SPF
source_type: l1_srs
revision: 4
title: SPF 预期生效、模型类型与增益分析规格
flag_field: codeUsrSpfFlag
enabled_value: 1
disabled_value: 0
dtx_exclusion_default:
  field: resourceDtxStatus
  exclude_when_ne: 0
  report_excluded_ratio: true
screening_fields:
  - spfFreqEnFlag
  - spfFreqCdtEnFlag
cell_continuity_fill_fields:
  - srsSpfSwitch
  - spfPreSinrThd
  - spfPreSinr3D4DThd
cell_continuity_fill_guardrails:
  execution_stage: ETL_PRECOMPUTED_WITH_FILL_FLAG
  same_keys: [dataset_id, logicCellId, l2PhyCellInst, domain_id]
  max_gap_seconds: 60
  exclude_comp_non_serving: true
  disable_on_abab_dynamic_toggle: true

conditions:
  - condition_id: c1
    role: NECESSARY
    label: 小区 SPF 开关打开 (srsSpfSwitch=1)
    fail_label: 小区 SPF 开关关闭 (srsSpfSwitch=0)
    expression: {op: eq, field: srsSpfSwitch, value: 1}
  - condition_id: c2
    role: NECESSARY
    label: SPF 模型已激活 (isAiranActInd=1)
    fail_label: 模型未激活 (isAiranActInd=0)
    expression: {op: eq, field: isAiranActInd, value: 1}
  - condition_id: c3
    role: NECESSARY
    label: 历史频分 preSinr <= spfPreSinrThd
    fail_label: 历史 preSinr > spfPreSinrThd（信道好于门限，无需开启）
    expression: {op: le, field: preSinr, value_field: spfPreSinrThd}
  - condition_id: c4
    role: NECESSARY
    label: 码分用户形态开关满足 (codeUsrSpfSw=1)
    fail_label: 码分用户形态开关未满足 (codeUsrSpfSw=0)
    expression: {op: eq, field: codeUsrSpfSw, value: 1}
  - condition_id: c5
    role: NECESSARY
    label: 瞬时 preSinrUeCurr <= spfPreSinrThd
    fail_label: 瞬时 preSinrUeCurr > spfPreSinrThd（瞬时信道好于门限）
    expression: {op: le, field: preSinrUeCurr, value_field: spfPreSinrThd}

activation_logic:
  three_valued_logic: true
  op: and
  args:
    - {op: eq, field: c1, value: true}
    - {op: eq, field: c2, value: true}
    - {op: eq, field: c3, value: true}
    - {op: eq, field: c4, value: true}
    - {op: eq, field: c5, value: true}

# [v6.1 修复] A/B 对比同质“应生效”物理切片：豁免总开关 c1 及受开关连带置 0 的状态位，防止关开关基线组 Arm A 筛出 0 样本
ab_eligible_cohort:
  threshold_fallback_from_arm_b: true
  note: 若关开关基线组 Arm A 的 spfPreSinrThd 为 NULL 或 0，自动借用同小区对照组 Arm B 的有效门限中位数做同质信道切片对齐
  expression:
    op: and
    args:
      - {op: eq, field: ueLayerNum, value: 4}
      - op: or
        args:
          - {op: eq, field: selLayerNum, value: 1}
          - {op: eq, field: selLayerNum, value: 2}
      - {op: eq, field: compFlag, value: 0}
      - {op: eq, field: resourceDtxStatus, value: 0}
      - {op: le, field: preSinr, value_field: spfPreSinrThd}
      - {op: le, field: preSinrUeCurr, value_field: spfPreSinrThd}

# [v6.1 修复] 严格区分 FALSE 与 UNKNOWN 的三值异常象限（3x3 完备语义，杜绝将未补齐小区参数行误判为误生效 Bug）
anomaly_quadrants:
  - quadrant_id: residual_off_anomaly
    label: 5 条件全满足(TRUE)但 codeUsrSpfFlag=0（残余未生效待查）
    expected_state: "TRUE"
    actual_flag: 0
    is_anomaly: true
  - quadrant_id: unexpected_on_anomaly
    label: 至少 1 项必要条件明确不满足(FALSE，严禁含 UNKNOWN)但 codeUsrSpfFlag=1（异常误生效/补齐漂移待查）
    expected_state: "FALSE"
    actual_flag: 1
    is_anomaly: true
  - quadrant_id: unfilled_context_on
    label: 条件无显式冲突但含未补齐缺失列(UNKNOWN)且 codeUsrSpfFlag=1（正常生效但缺上下文列，单列披露不报故障）
    expected_state: "UNKNOWN"
    actual_flag: 1
    is_anomaly: false

sub_state_rules:
  - state_field: spfModelType
    valid_only_when: {op: eq, field: codeUsrSpfFlag, value: 1}
    requires_non_null: [spfPreSinrThd, spfPreSinr3D4DThd, preSinrUeCurr]
    mapping:
      - state: 3D
        actual_value: 0
        expected_expression:
          op: and
          args:
            - {op: le, field: preSinrUeCurr, value_field: spfPreSinrThd}
            - {op: gt, field: preSinrUeCurr, value_field: spfPreSinr3D4DThd}
      - state: 4D
        actual_value: 1
        expected_expression:
          op: le
          field: preSinrUeCurr
          value_field: spfPreSinr3D4DThd

verification_rules:
  - rule_id: terminal_shape_mismatch
    cohort: condition_c4_failed
    quantifier: ANY
    inference_boundary: CO_OCCURRENCE_ONLY
    expression:
      op: not
      args:
        - op: and
          args:
            - {op: eq, field: ueLayerNum, value: 4}
            - op: or
              args:
                - {op: eq, field: selLayerNum, value: 1}
                - {op: eq, field: selLayerNum, value: 2}
    note: codeUsrSpfSw=0 可能因终端非 1T4R/2T4R（L1 SRS 中 ueLayerNum=4 表征 4R 终端能力流数）；查询形态仅验证共现，不确认唯一根因。
  - rule_id: non_serving_observation
    cohort: condition_c4_failed
    quantifier: ANY
    inference_boundary: CO_OCCURRENCE_ONLY
    expression: {op: ne, field: compFlag, value: 0}
    note: compFlag != 0 表示非服务协作测量用户；与未生效共现不单独确认根因。
  - rule_id: residual_screening_disabled
    cohort: residual_off_anomaly
    quantifier: ANY
    inference_boundary: STAGE_AUDIT_ONLY
    expression: {op: eq, field: spfFreqEnFlag, value: 0}
    note: 针对 5 条件全满足仍 OFF 的残余异常，核查是否卡死在频分筛选阶段（spfFreqEnFlag=0）。
  - rule_id: residual_cdt_disabled
    cohort: residual_off_anomaly
    quantifier: ANY
    inference_boundary: STAGE_AUDIT_ONLY
    expression: {op: eq, field: spfFreqCdtEnFlag, value: 0}
    note: 核查 CDT 筛选最终记录标志；不单凭 CDT 标志断言算法实际生效。

off_breakdown_hint:
  target_slice: OFF
  flag_filter: {op: eq, field: codeUsrSpfFlag, value: 0}
  mutually_exclusive: false
  include_residual_bucket: true
  residual_label: 5 条件全满足但 codeUsrSpfFlag=0 (残余待查)
  layer2_verification_map:
    c4: [terminal_shape_mismatch, non_serving_observation]
    residual: [residual_screening_disabled, residual_cdt_disabled]

expected_effects:
  advisory_only: true
  rules:
    - metric: userLevelRsrp
      baseline: usrRsrp
      cohort_expression: {op: eq, field: codeUsrSpfFlag, value: 1}
      expected_direction: LOWER
      note: 必须限定在 codeUsrSpfFlag=1 生效态内对比（未生效态该列可能为 0/缓存值）；推理后 RSRP 一般预期低于 usrRsrp，仅作排查参考。
    - metric: userLevelNi
      baseline: srsUeNiDb
      cohort_expression: {op: eq, field: codeUsrSpfFlag, value: 1}
      expected_direction: LOWER
      note: 必须限定在 codeUsrSpfFlag=1 生效态内对比；推理后 NI 一般预期低于 srsUeNiDb，仅作排查参考。
    - metric: instBfSinrGain[0]
      alias: bfgain_layer1
      cohort_expression: {op: eq, field: ab_eligible_cohort, value: true}
      regime: HIGH_INTERFERENCE
      expected_direction: HIGHER_IN_ARM_B
      note: 使用豁免总开关 c1 的 ab_eligible_cohort 同质物理切片对比 Arm A（关 SPF）与 Arm B（开 SPF），防止 Arm A 因 srsSpfSwitch=0 筛出 0 样本；高干扰下预期第一流增益抬升。
---

# SPF 特性分析指南（v6.1 标准特性模板）

> 适用源表：`l1_srs`（`v_l1_srs_valid`）｜字段完整定义、无缩放属性与哨兵规则统一维护于 `knowledge_assets/field_catalog/l1_srs/v1.yaml`；流控、重复列取首列、ETL 预计算 `BRACKET_EQUAL` 补齐、三值逻辑与分母守恒由 Layer 1/2 全局引擎强制执行。

## 1. 特性原理与增益预期

SPF 是基于模型的降噪降干扰特性：
- **高干扰场景**：通常能获得较明显增益（打开特性后 4R 终端能力第一流 `instBfSinrGain[0]` 预期抬升）。
- **弱覆盖场景**：增益较小（定性预期，不作为自动故障判定门限）。
- **DTX 隔离纪律**：分析 SPF 生效占比与残余异常前，默认隔离 `resourceDtxStatus != 0` 的 DTX 样本并单列 `dtx_ratio`，防止 DTX 帧的低 `preSinr` 污染 `c3/c5` 门限统计。

## 2. 关键维测字段与阶段边界

| 字段 | 阶段/层级 | 关键口径 |
| --- | --- | --- |
| `srsSpfSwitch` | 小区级开关 | L3 指示 L1；在 ETL 阶段预计算带护栏的 `BRACKET_EQUAL` 补齐及 `srsSpfSwitch_is_filled` 标记（同小区/同实例/同时钟域、间隔 ≤ 60s、排除 `compFlag!=0`、ABAB 动态翻转自动禁用），确保统计工具、SQL 与 `/api/drilldown` 分母 100% 一致 |
| `isAiranActInd` | 激活标志 | `1` = 模型已激活（必要条件），`0` = 未激活 |
| `spfPreSinrThd` / `spfPreSinr3D4DThd` | 小区级门限 | 同行门限比较（`value_field`）；**生效条件为 `<=` 门限，故导致 `OFF` 的失败方向为 `>` 门限**；A/B 对比中若关开关组 Arm A 门限列为 `0/NULL`，回退借用同小区 Arm B 门限中位数切同质窗 |
| `spfFreqEnFlag` / `spfFreqCdtEnFlag` | 频分筛选阶段 | 优先在 `residual_off_anomaly`（5 条件全满足但 `codeUsrSpfFlag=0`）中核查，定界是否卡死在频分筛选阶段 |
| `codeUsrSpfSw` | 码分用户形态开关 | `0` 可能对应非 1T4R/2T4R（L1 SRS 终端能力流数 `ueLayerNum=4` 且 `selLayerNum∈{1,2}`）、非服务用户（`compFlag!=0`）或特性互斥 |
| `codeUsrSpfFlag` | 码分实际生效标志 | 实际生效唯一主判据（`OFF` 拆解必须过滤 `codeUsrSpfFlag=0`，严禁混用 `srsSpfSwitch=0`）；**严禁随小区级参数补齐** |
| `spfModelType` | 模型类型标志 | **仅在 `codeUsrSpfFlag=1` 时有效**（`0`=3D，`1`=4D）；未生效时的 `0` 不代表 3D |
| `userLevelRsrp` / `userLevelNi` | 推理后信号 | **仅在 `codeUsrSpfFlag=1` 生效态内与 `usrRsrp` / `srsUeNiDb` 对比**，仅作排查参考 |
| `instBfSinrGain[0]` | 第一流赋形增益 | 显式使用下标 0（`bfgain_layer1` 别名映射），A/B 对照必须使用豁免 `c1` 的 `ab_eligible_cohort` |

## 3. 标准分析与排查流程

1. **流控、DTX 与覆盖体检**：确认流控与 `partial` 覆盖窗口，默认隔离 DTX 并披露 `dtx_ratio` 及 `BRACKET_EQUAL` 预补齐行数。
2. **三层级生效占比、三值异常象限与 `OFF` 原因展开**：
   - 使用 `compute_stats(op="activation_ratio")` 并列输出**三层粒度**：
     1. **`record`（条目级）**：反映原始资源测量行构成；
     2. **`sounding_round`（轮发去重级）**：按单次完整 SRS 轮发周期（同 `segment_id` 内按 `resourceId` 回卷或 `resNum` 聚合为一轮）去重，彻底消除 `1T4R`（每轮 4 行）vs `2T4R`（每轮 2 行）vs `4T4R`（每轮 1 行）的资源数权重放大偏差，同时若同轮跨资源标志不一致则标 `CROSS_RESOURCE_CONFLICT`；
     3. **`segment`（连接段级）**：区分全程生效用户段与含未生效段。
   - 对 `codeUsrSpfFlag = 0` 按 `c1~c5` 失败方向展开非互斥命中率（强制降级为 `bar_chart` 横向条形图）；同时严格按三值逻辑核验 `residual_off_anomaly`（`TRUE` 却 `0`）与 `unexpected_on_anomaly`（显式 `FALSE` 却 `1`，排除 `UNKNOWN`）。
3. **3D / 4D 一致性核验**：在 `codeUsrSpfFlag = 1` 且 `spfPreSinr3D4DThd` 非空子集上校验模型类型一致性。
4. **A/B 特性开关对比（A=关，B=开）**：按 `ab_eligible_cohort`（豁免 `c1` 总开关）筛选两臂同质物理切片，同时核查 `freqUserRbNum / bwpId / RSRP / NI` 混杂分布后对比 `instBfSinrGain[0]`。
5. **连续状态转换排查**：仅在单个 `segment_id` 内按相邻有效轮发观测检查 `ON ↔ OFF` 翻转前后条件变化。
