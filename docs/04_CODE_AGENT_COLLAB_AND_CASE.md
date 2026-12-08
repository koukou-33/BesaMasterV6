# 04. Code Agent 基带源码协同指南与端到端实战案例

版本基线：v6.1（响应基带字段定点量纲/哨兵精细化与在线源码级疑难归因协同需求）  
适用范围：`knowledge_assets/field_catalog/l1_srs/v1.yaml`、`knowledge_assets/features/*.md`、`src/srs_agent/schemas.py`（`CodeHandoffPayload`）、`logs/tool_exec.jsonl`  
核心目标：规范 **Code Agent（持有基带 L1/L2 C/C++ 源码仓权限）** 与 **SRS Agent（持有现网/路测 CSV 数据面与探针日志）** 的离线知识补齐与在线疑难接力闭环。

---

## 1. 协同定位与双轨工作流

L1 SRS 宽表包含 ~4,000 列 TLV 打点字段。一线维测文档往往只覆盖几十个常用字段，大量内部定点缩放系数（如 `taValue`、`srsMaxTmDelay`、`kFactor` 的 `scale/unit`）、未登记边界哨兵值以及特性隐藏互斥分支只存在于基带 C/C++ 源码中。

```mermaid
flowchart LR
    subgraph DATA["SRS Agent（数据面）"]
        PROBE["logs/tool_exec.jsonl\n高频 UNMAPPED 榜 + 疑似哨兵榜"]
        HANDOFF["CodeHandoffPayload\n物理违背 / 高残余异常交接包"]
    end

    subgraph CODE["Code Agent（基带 C/C++ 源码面）"]
        PARSE["解析 TLV 结构体 / Q 格式定点宏\n哨兵初始化宏 / 状态机互斥分支"]
        PATCH["生成带 code_ref 的 YAML/MD 补丁\n(source=CODE_AGENT, verified=false)"]
    end

    subgraph GATE["CI 校验与人工准入"]
        VAL["validator.py 静态契约门禁"]
        REV["维护专家 Review 后置 verified=true"]
    end

    PROBE -->|"轨道 A：离线字典精细化"| PARSE
    HANDOFF -->|"轨道 B：在线疑难源码定界"| PARSE
    PARSE --> PATCH --> VAL --> REV -->|"合入 knowledge_assets/"| DATA
```

---

## 2. 基带 C/C++ 源码抽取六项硬纪律

Code Agent 在阅读基带打点头文件（如 `l1_srs_chr_tlv.h`）与算法实现文件（如 `l1_srs_meas.c`、`l1_spf_ctrl.c`）时，**必须严格遵守以下 6 条映射规范**：

1. **定点 `Q` 格式与物理量纲还原（消灭 `unit: raw, scale: null`）**：
   * 若基带打点工具在导出 CSV 时已转为浮点物理量（如 `usrRsrp` 已为 `dBm`），必须显式填写 `scale: 1.0` 与真实 `unit`（如 `dBm` / `dB`），**禁止留空 `null`**；
   * 若 CSV 打点值为基带内部定点整数（如 `INT16` `Q8` 格式，或以采样周期 $T_c / T_s$ 计数的整数），按 `physical_val = raw_val * scale + offset` 填写精确 `scale` 与目标物理 `unit`，并在 `notes` 中写明源码宏定义（例如：`Q7 定点 dB，scale = 1/128 = 0.0078125`；或 `30kHz 下 1 Ts = 1/(61.44MHz) ≈ 16.276 ns`）。
2. **最大规格表头与动态有效通道规则（以 `isRsrp[0..255]` 为标准范式）**：
   * 基带 C 结构体中的天线/波束/RB 数组通常按芯片最大规格声明（如 `#define MAX_RX_ANT_NUM 256`，对应 CSV 表头固定展开 `isRsrp[0]..isRsrp[255]` 共 256 列）；
   * **实际导出填充机制**：解析器仅对当前小区实际生效通道填值（例如 **64T64R 小区仅前 64 列 `[0..63]` 有数据，`[64..255]` 列在 CSV 中为空**；8T8R 小区仅 `[0..7]` 有数据）；
   * Code Agent 在补齐 `array_families` 时：`length` 填表头最大展开长度（如 `256`），同时必须在 `notes` 中标明**约束其实际有效长度的控制字段**（如 `rxAntNum`、`ueLayerNum`、`beamNum`），严禁将最大表头长度误注为固定物理天线数。
3. **基带内部命名与跨层概念消歧（以 `ueLayerNum` 为标准范式）**：
   * 必须核对源码赋值来源，区分“终端静态/半静态能力”与“瞬时调度状态”。例如 L1 SRS 中的 `ueLayerNum` 源自终端 SRS 端口能力配置（仅取 `{1, 2, 4, 8}`，1T4R/2T4R 终端均为 `4`），而非 L2 MAC 实际调度流数（Rank `1..4`），必须在 `zh_name` 与 `notes` 中显式注明，防止跨层联查误用。
4. **哨兵值三分类与源码行号绑定**：
   * 核查源码中 `memset` 初始化与异常分支赋值（如 `0x7FFF = 32767`、`0x8000 = -32768`、`0xFFFF = 65535`、`0xFF = 255`）：
     * 测量失败/低信噪比无法估计 → `kind: UNMEASURABLE`（需进入散点图顶层 `✕` 哨兵通道与特殊点占比统计）；
     * 结构体默认未写入初值 → `kind: INVALID_INIT`；
     * 当前特性/模式未启用不适用 → `kind: NOT_APPLICABLE`。
   * 每条规则必须附带精确源码位置 `code_ref: "模块路径/文件名.c:行号"`。
5. **四级防覆盖红线（严禁篡改人工确认规则）**：
   * Code Agent 新增或补齐的条目一律标记 `source: CODE_AGENT`、`verified: false`（新字段初始 `status: UNMAPPED_FIELD` 附带 `candidate_spec` 或提交 PR 待审升级为 `VERIFIED`）；
   * 当源码推断与字典现有 `source: HUMAN` 条目冲突时，**严禁直接覆盖原字段**，只能输出冲突 Diff 报告交无线维护专家裁决。
6. **提交前必跑静态契约门禁**：
   * 任何字典、特性文档或 Playbook 修改落盘后，必须执行：
     ```bash
     PYTHONPATH=src python -m srs_agent.knowledge.validator knowledge_assets
     ```
   * 确保 `physical_role`、`DataLevel`、`dtype`、复数 `notes` 键名与字段引用 100% 通过校验。

---

## 3. Code Agent 标准调用提示词模板

### 3.1 轨道 A：离线补齐量纲与高频 `UNMAPPED_FIELD` 提示词模板

```text
你现在担任 5G NR L1 基带源码分析 Code Agent。请读取基带源码仓中的 SRS CHR/TLV 打点定义与测量模块，为 SRS Agent 补齐以下字段的精确字典定义：
待核查字段清单（来自 logs/tool_exec.jsonl 高频探针榜与待补量纲清单）：
1. taValue（当前 status=VERIFIED，但 unit=raw, scale=null，需确认定点单位、物理换算 scale 及全部测不到哨兵值）
2. srsMaxTmDelay（当前 status=VERIFIED，但 unit=raw, scale=null，探针日志捕获到高频边界值 65535）
3. rhoHSpf、srsPeriod（当前 status=UNMAPPED_FIELD，高频被查询）

硬性输出要求：
1. 严禁猜测！每一项 dtype、scale、unit、data_level、sentinels 必须给出源码结构体定义与赋值处的精确 `code_ref`（文件路径:行号）。
2. 严禁修改已有 `source: HUMAN` 的哨兵条目；新增哨兵一律填 `source: CODE_AGENT, verified: false`。
3. 输出可直接合入 `knowledge_assets/field_catalog/l1_srs/v1.yaml` 的 YAML Diff 补丁，并确保符合 `_concepts.yaml` 的 physical_roles 与 DataLevel 白名单。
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
