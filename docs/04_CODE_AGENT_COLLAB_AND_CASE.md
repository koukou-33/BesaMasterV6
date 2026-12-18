# 04. Code Agent 基带源码协同指南与端到端实战案例

版本基线：v7.1 升级版（全面打通外部基带源码 CodeAgent $\rightarrow$ `v1.yaml` $\rightarrow$ `v7.1` 分段因果引擎的自动量纲换算、哨兵准入、多物理粒度归属与主被动开关因果剥离闭环）  
适用范围：`knowledge_assets/field_catalog/{l1_srs,l2_537}/v1.yaml`、[`knowledge_assets/field_catalog/l1_srs/README.md`](../knowledge_assets/field_catalog/l1_srs/README.md)、`knowledge_assets/features/*.md`、`src/srs_agent/schemas.py`（`CodeHandoffPayload`）、`logs/tool_exec.jsonl`  
核心目标：规范 **Code Agent（持有基带 L1/L2 C/C++ 源码仓权限，在版本上线前批量刷新 `v1.yaml`）** 与 **SRS Agent（`v7.1` 数据面分段因果诊断引擎）** 的离线全量字典构建与在线疑难接力闭环。

---

## 1. 协同定位与双轨工作流

L1 SRS 宽表包含 ~4,000 列 TLV 打点字段。一线维测文档往往只覆盖几十个常用字段，大量内部定点缩放系数（如 `taValue`、`srsMaxTmDelay`、`kFactor`、`cheReliaRho` 的 `scale/unit`）、未登记边界哨兵值、前级接口列（如 `bfDagc`、`dfmIfDagc`、`almnetBaseDagc`）以及“主动配置开关 vs 算法运行态被动标志”的真实赋值逻辑只存在于基带 C/C++ 源码中。在 `v7.1` 架构下，**外部 Code Agent 刷入 `v1.yaml` 的 `CODE_VERIFIED` 条目无需改一行 Python 代码即可在运行时自动生效**。

```mermaid
flowchart LR
    subgraph DATA["SRS Agent v7.1（数据面运行时自动消费）"]
        VIEW["v_*_valid 多粒度视图\n先掩码原始哨兵 → 再自动乘 scale\n按 data_level 轮发去重/极差防稀释"]
        CAUSAL["4,186 列变点与参数剥离探针\n按 FEATURE_SWITCH vs FEATURE_FLAG 剥离参数\n自动挂载 notes 源码语义卡"]
        PROBE["logs/tool_exec.jsonl & CodeHandoffPayload\n残余 UNMAPPED 榜 + 源码疑难交接包"]
    end

    subgraph CODE["外部 Code Agent（基带 C/C++ 源码面）"]
        PARSE["解析 TLV 结构体 + CSV 导出序列化代码\nQ 格式 scale / 原始哨兵 / 赋值源头 / 前级接口"]
        PATCH["生成带 code_ref 的 YAML/MD 补丁\n(status=CODE_VERIFIED, source=CODE_AGENT)"]
    end

    subgraph GATE["CI 强契约门禁与人工复核"]
        VAL["validator.py 静态门禁\n(CODE_VERIFIED 与 VERIFIED 同等强校验)"]
        REV["维护专家抽检复核可升 VERIFIED\n(未改前 CODE_AGENT 带 code_ref 已默认生效)"]
    end

    PROBE -->|"上线前全量刷新 / 在线疑难定界"| PARSE
    PARSE --> PATCH --> VAL -->|"自动落盘生效"| DATA
    VAL --> REV --> DATA
```

---

## 2. 基带 C/C++ 源码抽取八项硬纪律（`v7.1` 运行时强绑定）

Code Agent 在阅读基带打点头文件（如 `l1_srs_chr_tlv.h`）、CSV 导出工具代码与算法实现文件（如 `l1_srs_meas.c`、`l1_spf_ctrl.c`）时，**必须严格遵守以下 8 条映射规范**（因为 `v7.1` 引擎会直接按这些字段执行 SQL 数值运算与因果分类）：

1. **定点 `Q` 格式与物理量纲还原（防二次缩放铁律）**：
   * **`v7.1` 视图自动换算机制**：`v_l1_srs_valid` / `v_l1_srs_resource` 会对 `scale not in (null, 1.0)` 的列**自动执行 `(raw + offset) * scale` 物理换算**（`v_l1_srs_raw` 保留原始值）；
   * 因此**必须同时核对 C 打点结构体与 CHR/CSV 导出转换代码（或真实 CSV 样本）**：若导出 CSV 时已转为浮点物理量（如 `usrRsrp` 已为 `-83.5` dBm），**必须显式填 `scale: 1.0`** 与真实 `unit`（`dBm`），严禁再填 Q 格式系数造成二次缩放；仅当 CSV 落盘的确实是原始定点整数（如 `INT16 Q8`、`UINT16 Q6`、`0..32767` 归一化整数）时，才填写精确 `scale`（及可选 `offset`）与目标物理 `unit`，并在 `notes` 中写明源码宏定义。
2. **哨兵值三分类、源码行号绑定与“CSV 原始值”铁律**：
   * 核查源码中 `memset` 初始化与异常分支赋值（如 `0x7FFF = 32767`、`0x8000 = -32768`、`0xFFFF = 65535`、`0xFF = 255`），按语义归入 `UNMEASURABLE` / `INVALID_INIT` / `NOT_APPLICABLE`，并绑定非空 `code_ref: "模块路径/文件名.c:L行号"`（`v7.1` 对携带 `code_ref` 的 `source: CODE_AGENT` 哨兵默认自动在 `v_*_valid` 置 `NULL`）；
   * **`sentinels.value` 必须填写 CSV 中的原始未缩放整数值**（视图先按原始值掩码 `NULL` 再乘 `scale`），而 `valid_range` 与 `extreme_bounds` 按乘 `scale` 后的目标物理 `unit` 填写。
3. **严格区分 `FEATURE_SWITCH`（主动配置参数）与 `FEATURE_FLAG`（运行态被动标志）**：
   * `v7.1` 第 5 阶“变点参数剥离探针”直接依赖此角色判定故障是由“后台改开关/参数”引起还是“参数未动、信道恶化触发算法被动回退”；
   * **必须追溯 C 成员赋值源头**：源自 OAM / RRC / 小区或 UE 半静态配置下发的标 `FEATURE_SWITCH`（配置门限标 `THRESHOLD`）；在 L1 每周期/每 TTI 算法内部根据实时 SINR/RSRP/RB/相关性动态计算置位的（如 `codeUsrSpfFlag`、`postSinrIrcFlag`、`bfGainAlgInd`、`resourceDtxStatus`）**一律标为 `FEATURE_FLAG`（且 `cell_continuity_fill: false`）**，严禁混标！
4. **精准标注 `data_level`（驱动 `v7.1` 多物理粒度防稀释视图）**：
   * 核实每个字段在单次轮发内的物理归属粒度：用户级属性标 `ue`（进入 `v_l1_ue_sounding_round` 按轮发去重，消除 `1T4R` 4行 vs `2T4R` 2行权重膨胀）；按 `resourceId` 独立测量的标 `resource`（自动纳入同轮发跨 Resource 极差监控防 `-37.5 dB` 掉底被平均稀释）；按空间流展开的 `[0..3]` 短向量标 `stream`；核实后严禁保留 `data_level: unknown`。
5. **最大规格表头与动态有效通道规则（支持 `fields` 与 `array_families` 双通道补丁）**：
   * 基带天线/波束/RB/PDP/前级 DAGC 数组通常按芯片最大规格展开（如 `isRsrp[0..255]`、`bfDagc[0..7]`、`dfmIfDagc[0..39]`）；补齐 `array_families` 时 `dtype` 严禁为 `unknown`，且必须在 `notes` 中标明约束实际有效长度的控制字段（如 `rxAntNum`、`ueLayerNum`、`pdpLen`）。
6. **基带前级接口列与非物理封装列严格分离**：
   * 对表内采集的前级数字增益/校准接口列（如 `almnetBaseDagc`、`bfDagc`、`dfmIfDagc`、`dagcAndHisCheFilterFlag`、`dbgAgcGain`），在 4 段式 `notes` 中写明前级模块来源与饱和/跳变物理含义；
   * 对时间戳（`bfUpdataTime` $\rightarrow$ `TIME_COORD`）、芯片内部 UE ID（`chipUeId` $\rightarrow$ `IDENTITY`）、TLV/数组打包字节长度（`uwLenth`、`tlv*_len`、`dfmIfdagcLen`、`pdpLen` $\rightarrow$ `IDENTITY`）及软件流程计数器（`*Cnt` $\rightarrow$ `IDENTITY`），必须在 `notes` 首部标注 `[NON_PHYSICAL_METADATA]` 且 `aliases: []`，严禁误标为物理量污染变点伴随扫描。
7. **四级防覆盖红线（严禁篡改人工确认规则）**：
   * Code Agent 新增或补齐条目统一填 `status: CODE_VERIFIED`、新增哨兵填 `source: CODE_AGENT, verified: false`；与现有 `source: HUMAN` 条目冲突时**严禁覆盖**，只能输出冲突 Diff 报告交维护专家裁决。
8. **提交前必跑静态契约门禁（`CODE_VERIFIED` 全量强校验）**：
   * 任何字典修改落盘后必须执行 `PYTHONPATH=src python -m srs_agent.knowledge.validator knowledge_assets`（或 `srs-agent validate`），确保 `CODE_VERIFIED` 与 `VERIFIED` 字段 100% 通过校验。

---

## 3. Code Agent 标准调用提示词模板（上线前批量刷新 `v1.yaml` 专用）

### 3.1 轨道 A：离线批量补齐 `UNMAPPED_FIELD`、量纲 `scale` 与哨兵提示词模板

```text
你现在担任 5G NR L1/L2 基带源码分析 Code Agent。请读取基带 C/C++ 源码仓中的 SRS CHR/TLV 打点头文件、CSV 导出序列化代码与测量/赋形算法实现文件，并先完整阅读目标仓库的 `knowledge_assets/field_catalog/l1_srs/README.md`，为 `knowledge_assets/field_catalog/l1_srs/v1.yaml` 补齐待核查字段（含标量 `fields` 与数组族 `array_families`）：

待核查字段清单：
1. 核心待核实量纲列（如 taValue, srsMaxTmDelay, kFactor, cheReliaRho 等 scale 为 null 或 unit 为 raw 的列）
2. 前级接口与诊断列（如 almnetBaseDagc, bfDagc, dfmIfDagc, dagcAndHisCheFilterFlag, dbgAgcGain 等）
3. 当前批次 `status: UNMAPPED_FIELD` 字段清单：[...]

硬性输出与运行时对齐要求（v7.1 引擎将直接按此执行 SQL 量纲换算与因果剥离）：
1. 严禁望文生义！每一项 dtype、scale、unit、physical_role、data_level、sentinels 必须给出源码结构体定义与赋值处的精确 `code_ref`（文件路径:L行号 + 成员名）。
2. 防二次缩放检查：必须同时核对 C 打点赋值与 CSV 导出工具代码（或 CSV 实测样本值）！若 CSV 已导出为浮点物理值则必须填 `scale: 1.0`；仅当 CSV 为原始 Q 格式定点整数时填写精确 `scale`（及可选 `offset`）。`sentinels.value` 必须填 CSV 原始未缩放值（如 32767 / 65535 / -32768）。
3. 主被动角色铁律：追溯赋值源头，仅 RRC/OAM/半静态配置下发开关标 `FEATURE_SWITCH`（门限标 `THRESHOLD`）；L1 算法内按实时信道条件动态计算的标志位必须标 `FEATURE_FLAG`（且 `cell_continuity_fill: false`）。
4. 非物理列隔离：内部时间戳标 `TIME_COORD`，芯片内部 UE ID、TLV/数组长度列（如 *Len）与软件内部计数器标 `IDENTITY`，均须设 `aliases: []` 并在 `notes` 首部加 `[NON_PHYSICAL_METADATA]`。
5. 物理列须编写 `【物理口径】【关联字段】【异常线索】【易混淆提醒】` 4 段式 `notes`（若是 dBm 绝对功率列须设 `linear_power_mean: true`）；严禁修改已有 `source: HUMAN` 哨兵；落盘后必须运行 `srs-agent validate` 确保 0 报错。
```

---

## 4. 端到端实战案例（Worked Cases）

### 案例一（离线字典精细化）：补齐 `taValue` 与 `srsMaxTmDelay` 的定点量纲及 `65535` 哨兵

#### Step 1：SRS Agent 探针发现缺口
在 `logs/tool_exec.jsonl` 效能看板中捕获两条探针线索：
* `taValue` 与 `srsMaxTmDelay` 在 `METRIC_COUPLING` 意图中频繁被共同查询，但因 `scale: null`，Agent 只能输出Spearman 秩相关，无法定量换算传播距离（米）与多径时延（微秒），触发 `MISSING_SCALE_OR_UNIT` 提示；
* `srsMaxTmDelay` 出现 14 次 `65535` 极值，被运行时启发式探针标记为 `[SUSPECTED_SENTINEL: 65535]`。

#### Step 2：Code Agent 检索基带 C 源码（示意代码片段）
Code Agent 在基带源码仓定位到打点结构体与赋值逻辑：

```c
/* File: l1_srs/inc/l1_srs_chr_tlv.h:142 */
typedef struct {
    INT16  sTaValue;         /* 时间提前量偏移，单位: 1 Ts (1 / 61.44MHz ≈ 16.276 ns)，测不到填 0x7FFF (32767) */
    UINT16 usSrsMaxTmDelay;  /* 最大多径时延扩展，Q6 定点微秒 (raw / 64.0 us)，无效/DTX 填 0xFFFF (65535) */
    INT16  sKFactorDbQ8;     /* 莱斯 K 因子，Q8 定点 dB (raw / 256.0 dB) */
} L1_SRS_TIME_DELAY_CHR_STRU;

/* File: l1_srs/src/l1_srs_ta_est.c:318 */
if (pstEstOut->bValid == VOS_FALSE || pstEstOut->sSnrDb < SRS_TA_MIN_SNR_THD) {
    pstChr->sTaValue = 0x7FFF;          /* 32767: UNMEASURABLE */
    pstChr->usSrsMaxTmDelay = 0xFFFF;   /* 65535: UNMEASURABLE */
} else {
    pstChr->sTaValue = pstEstOut->sTaOffsetTs;
    pstChr->usSrsMaxTmDelay = (UINT16)CLIP_MAX(pstEstOut->fMaxDelayUs * 64.0f, 65534);
}
```

#### Step 3：Code Agent 产出的标准 `v1.yaml` 增量补丁（待人工 Review 准入）

```yaml
# Target: knowledge_assets/field_catalog/l1_srs/v1.yaml
fields:
  taValue:
    status: VERIFIED
    tlv_segment: tlv1
    dtype: float32
    physical_role: PROPAGATION_DELAY
    data_level: resource
    zh_name: 时间提前量偏移 TA
    unit: ns
    scale: 16.2760417          # 1 Ts @ 61.44 MHz = 1000 / 61.44 ns（折合往返距离约 2.44 m / Ts）
    code_ref: l1_srs/src/l1_srs_ta_est.c:318
    aliases: [TA, 时间提前量]
    notes: "源码 sTaValue 单位为基带基本采样点 Ts (61.44MHz)，乘 scale 得纳秒(ns)；已有 HUMAN 哨兵 32767 保持不变。"
    sentinels:
      - value: 32767
        kind: UNMEASURABLE
        meaning: 测不到/定时估计无效（列级过滤并单列 sentinel_cnt 特殊点统计）
        source: HUMAN          # 严格保留已有人工规则，未做覆盖
        code_ref: l1_srs/src/l1_srs_ta_est.c:319
        verified: true

  srsMaxTmDelay:
    status: VERIFIED
    tlv_segment: tlv1
    dtype: float32
    physical_role: CHANNEL_DISPERSION
    data_level: resource
    zh_name: SRS 最大多径时延扩展
    unit: us
    scale: 0.015625            # Q6 定点微秒：1 / 64 = 0.015625 us
    code_ref: l1_srs/src/l1_srs_ta_est.c:320
    aliases: [DS, 时延扩展, 最大时延]
    notes: "源码 usSrsMaxTmDelay 为 UINT16 Q6 定点微秒（有效上限 65534 -> 1023.97 us），0xFFFF(65535) 为低信噪比/无效测量哨兵。"
    sentinels:
      - value: 65535
        kind: UNMEASURABLE
        meaning: 信噪比低于门限或定时无效导致最大时延扩展不可测
        source: CODE_AGENT     # Code Agent 新增，待无线专家确认后改 verified: true
        code_ref: l1_srs/src/l1_srs_ta_est.c:320
        verified: false
```

---

### 案例二（在线疑难接力）：SPF 5 条件全满足仍未生效（`residual_off_anomaly = 15.0%`）源码定界

#### Step 1：SRS Agent 触达数据面边界并输出 `CodeHandoffPayload`
在分析高干扰路测数据时，`feature_audit_v1` 发现 B 组有 `15.0%` 的 OFF 样本满足 `spf.md` 全部 5 项必要条件（`c1..c5 == TRUE`），且筛选阶段 `spfFreqEnFlag = 1`，但最终 `codeUsrSpfFlag = 0`；同时 `bwpId = 1`（窄带 BWP，`freqUserRbNum = 16`）在该残余异常中占比达 `92%`。SRS Agent 自动降级为 `FACT_ONLY_NEED_EXPERT` 并输出标准交接包：

```json
{
  "handoff_id": "ch_20261208_001",
  "analysis_id": "ana_20261208_1420",
  "reason": "HIGH_RESIDUAL_ANOMALY",
  "frozen_bundle_sha256": "7c9e6679f425d49c1733a110088f2a19d53b4e119b2019c622d4e81234567890",
  "anomaly_summary": "codeUsrSpfFlag=0 样本中 15.0% (15,201 条) 满足 c1..c5 全部必要条件且 spfFreqEnFlag=1，其中 92.4% 集中在 bwpId=1 且 freqUserRbNum=16。",
  "repro_filter_sql": "SELECT logicCellId, bwpId, freqUserRbNum, preSinr, preSinrUeCurr, codeUsrSpfFlag FROM v_l1_srs_valid WHERE srsSpfSwitch=1 AND isAiranActInd=1 AND codeUsrSpfSw=1 AND preSinr<=spfPreSinrThd AND preSinrUeCurr<=spfPreSinrThd AND codeUsrSpfFlag=0",
  "suspect_fields": [
    {"field": "codeUsrSpfFlag", "source_type": "l1_srs", "current_status": "VERIFIED", "code_ref": null, "observed_anomaly": "c1..c5 全满足但置 0"},
    {"field": "freqUserRbNum", "source_type": "l1_srs", "current_status": "VERIFIED", "code_ref": null, "observed_anomaly": "残余样本 92.4% 落在 freqUserRbNum < 32"}
  ],
  "requested_code_checks": [
    "核查 codeUsrSpfFlag 最终置位处是否存在关于 freqUserRbNum（最小 RB 数）或 bwpId 的隐藏门槛条件"
  ]
}
```

#### Step 2：Code Agent 定位源码隐藏分支并回哺 `features/spf.md`
Code Agent 检索 `codeUsrSpfFlag` 赋值函数 `L1_SpfCodeUserJudge()`（`l1_spf_ctrl.c:246`），发现：
> 模型推理卷积核要求单次 SRS 带宽至少覆盖 **32 RB**（`#define SPF_MIN_USER_RB_NUM 32`）；当终端切入节能窄带 BWP（`freqUserRbNum = 16 < 32`）时，代码直接将 `codeUsrSpfFlag` 置 `0`！

随后通过工作台「一键经验固化审核台」将新必要条件 `c6: {op: ge, field: freqUserRbNum, value: 32}`（带 `code_ref: l1_spf_ctrl.c:246`）合入 `knowledge_assets/features/spf.md`，经 `validator.py` 门禁通过后，`residual_off_anomaly` 从 `15.0%` 骤降至 `0.3%`，下次遇到窄带 BWP 未生效即可由 SRS Agent 全自动一步归因闭环！
