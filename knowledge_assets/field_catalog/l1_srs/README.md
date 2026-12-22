# `l1_srs/v1.yaml` 字段字典维护与 Code Agent 补全指南

本目录存放 5G NR L1 SRS 基带跟踪 CSV 的权威字段字典（[v1.yaml](./v1.yaml)）。在 `v7.1` 分段因果深挖架构下，本字典是诊断 Agent 认识 4,000+ 私有基带指标含义的**唯一权威真相源（Single Source of Truth）**，直接驱动系统 **6 条核心运行时链路**：
1. **视图自动哨兵掩码与定点 `scale` 物理量纲还原**：列级原始值哨兵置 `NULL`（[`KnowledgeCatalog.get_sentinels_map`](../../../src/srs_agent/knowledge/catalog.py)，在 `v7.1` 中默认自动生效 `HUMAN` 与携带 `code_ref` 的 `CODE_AGENT` 哨兵）、`v_*_valid` 视图自动执行 `(raw + offset) * scale` 物理单位换算、稀疏长数组 `array_families` 折叠、关键控制列 `never_drop` 防裁剪；
2. **多物理粒度防稀释视图归属**：基于 `data_level`（`cell / ue / resource / stream / antenna / rb`）自动决定字段在轮发级视图 `v_l1_ue_sounding_round` 中去重防膨胀，还是在资源/流级视图 `v_l1_srs_resource` 中监控跨 `resourceId` / 跨 `stream[0..3]` 极差防均值稀释；
3. **变点参数剥离与非物理列隔离**：基于 `physical_role` 自动区分 **`FEATURE_SWITCH / THRESHOLD`（后台/RRC 主动配置开关与门限）** 与 **`FEATURE_FLAG`（L1 算法实时判定的被动运行态标志）**，并彻底剔除 `IDENTITY / TIME_COORD / [NON_PHYSICAL_METADATA]`（时间戳、芯片内部 UE ID、TLV 字节长度与软件计数器）防止伪相关污染；
4. **自然语言找列与 Hybrid RAG 检索**：基于字段名、`aliases`、`zh_name` 与 `notes` 精准将工程师口语映射至真实 TLV 列名（`VERIFIED` 与 `CODE_VERIFIED` 均享有高权重提权）；
5. **宽表伴随突变自动挂载源码语义卡**：当 `v7.1` 变点扫描算子从 4,186 列中抓出同步跳变列时，引擎直接提取该列在本字典中的 `{zh_name, physical_role, data_level, unit, notes, code_ref}` 注入大模型推理上下文；
6. **纯中文报告合成、射频 `dBm` 护栏与图表渲染**：消费 `unit: dBm` / `linear_power_mean` 自动在 SQL AST 层拦截裸 `AVG()`，消费 `zh_name` 生成纯中文指标标签（替代英文 SQL 描述），消费 `extreme_bounds` 驱动图表分级渲染。

当外部独立 Code Agent 对照基带 C/C++ 源码补全 `status: UNMAPPED_FIELD`、完善 `scale: null` / `unit: raw` 字段或新增哨兵时，**必须 100% 遵守本指南，严禁望文生义或猜测**。

---

## 1. 字典顶层结构与禁止触碰项

```yaml
schema_version: field_catalog.v3_1
source_type: l1_srs        # 必须为非空小写（validator.py 硬校验）
format_version: v1
encoding: utf-8-sig
duplicate_column_policy: ...
array_storage_policy: ...
flow_control_block_key: [...]
fields:                    # 标量字段与短数组展开列（<= 4 元素）
  <fieldName>: ...
array_families:            # 数组族定义（短数组 storage: main_flat，长数组 storage: arrays_list）
  <familyName>: ...
sentinel_policy: ...       # 四级哨兵优先级与合法 kind 定义，勿随意改动
```

> **结构保护约束**：
> - 严禁修改已有字段的 `tlv_segment`（`tlv0` / `tlv1` / `tlv2` / `tlv3`）；
> - 备注键名**必须统一使用复数 `notes:`**，`validator.py` 对单数 `note:` 直接报错拦截；
> - 严禁修改或删除任意 `source: HUMAN` 的哨兵条目（详见第 6 节红线）。

---

## 2. 静态契约白名单（与 `validator.py` 100% 对齐）

以下枚举均由 [`src/srs_agent/knowledge/validator.py`](../../../src/srs_agent/knowledge/validator.py)、[`src/srs_agent/schemas.py`](../../../src/srs_agent/schemas.py) 与 [`_concepts.yaml`](../_concepts.yaml) 强校验。**在 `v7.1` 中，`validator.py` 对 `CODE_VERIFIED` 执行与 `VERIFIED` 完全同等的强校验（含 `physical_role` 白名单、`dtype != unknown`、`code_ref` 非空）**，确保外部 Code Agent 刷入后运行时即插即用零异常。

### 2.1 `status` 状态流转

| `status` | 含义 | 校验与 `v7.1` 运行时消费行为 |
| :--- | :--- | :--- |
| `UNMAPPED_FIELD` | CSV 表头自动发现的占位字段，尚未核实源码语义 | `data_level`、`dtype` 受白名单约束；`physical_role` 可为 `null`；运行时由双峰启发式规则兜底极端定点哨兵 |
| `CODE_VERIFIED` | Code Agent 已对照基带 C/C++ 源码补齐类型、角色、量纲、哨兵与结构化备注 | **`validator.py` 执行与 `VERIFIED` 同等强校验**；`v7.1` 运行时**自动激活其 `scale` 量纲换算、带 `code_ref` 的 `CODE_AGENT` 哨兵、`physical_role` 主被动开关分类及 `notes` 语义卡** |
| `VERIFIED` | 经无线维护专家复核确认的权威口径 | 最高权威口径；Hybrid RAG 享有 **8× 检索提权** |

### 2.2 `dtype` 合法白名单（共 13 个，含无符号整型）

`validator.py` 中 `VALID_FIELD_DTYPES` 与 `VALID_ARRAY_DTYPES` 完全一致：

```text
int8 | int16 | int32 | int64 | uint8 | uint16 | uint32 | uint64 | float32 | float64 | string | bool | unknown
```

- 必须使用小写精确拼写（例如写 `uint16` 而非 `UINT16`/`unsigned short`，写 `float32` 而非 `float`）；
- `array_families` 中的每个数组族**必须显式声明 `dtype`**；当 `status` 为 `CODE_VERIFIED` 或 `VERIFIED` 时，数组族 `dtype` **严禁为 `unknown`**。

### 2.2b 基带控制块“三级 × 四类”物理角色对号入座总表（人工补典与 Code Agent 刷源码首选决策树）

在判定任一基带 SRS 字段的 `data_level` 与 `physical_role` 时，严格按基带真实上下文归属（**小区级 Cell Context / 用户级 UE Context / 资源级 Resource Context** + **第 0 层记录坐标与报文头**）对号入座，并遵守两条基带落盘物理铁律：
1. **用户级/空间流级重算更新铁律**：同一个用户在多端口/多频段轮发（如 `1T4R` 打出 4 条 `resource` 记录）时，**用户级滤波测量（`2c`）、空间四流测量（`2d`：`bfgain/postSinr/rho`）与重算状态只在凑齐全部端口/频段触发重算的那一行更新，其余未重算行填无效值过滤（在 `sentinels` 登记后置 `NULL`）**；引擎统一以 **`instBfSinrGain[0] IS NOT NULL`（即过滤无效值后 `bfgain` 有值）** 作为该轮发重算有效行的唯一判据。
2. **资源级 DTX 实测低值门控铁律**：当资源/Port 处于 DTX 状态（如 `resourceDtxStatus = 1`）时，同行的资源级瞬时测量（`3c-ii`：如 `usrRsrp`、`preSinrUeCurr`）**填的是实测底噪低值而非无效哨兵**；因此必须将 `1c / 3b` 有效性/DTX 状态归入 **`VALIDITY_STATE`**（与 `2b` 特性生效结果 `FEATURE_FLAG` 严格区分），驱动视图前置隔离 DTX 行防 `30+ dB` 假衰落极差。

| 基带层级 | 细分功能分类 | 字典 `data_level` | 字典 `physical_role` | 典型代表字段与引擎聚合/门控行为 |
| :--- | :--- | :--- | :--- | :--- |
| **0. 记录与报文头** | 时间/帧号/主键/TLV长度 | `record` / `cell` / `ue` | `TIME_COORD` / `IDENTITY` | `uwTime`, `frmNum`, `ueSymPos`, `crnti`, `uwLenth`（非物理，从变点归因中强制剔除） |
| **1. 小区级**<br>*(全小区基本一致)* | **1a. 开关** | `cell` | `FEATURE_SWITCH` | `srsSpfSwitch`（$t_0$ 主动改参审计） |
| | **1b. 参数（生效/切换门限、阈值）** | `cell` | `THRESHOLD` / `FREQ_RESOURCE` | `spfPreSinrThd`, `spfPreSinr3D4DThd`（门限比对与改参审计） |
| | **1c. 状态（有效/无效）** | `cell` | `VALIDITY_STATE` | 小区有效/无效前置门控状态 |
| **2. 用户级**<br>*(同用户跨 resource 一致或仅在凑齐重算行更新)* | **2a. 开关与用户参数** | `ue` | `FEATURE_SWITCH` / `LAYER_COUNT` / `TERMINAL_CAPABILITY` | `codeUsrSpfSw`, `ueLayerNum`, `ueAntSwitch`（相同时间不同 `resource` 一致，按轮发去重） |
| | **2b. 状态（用户特性生效状态）** | `ue` | `FEATURE_FLAG` | `codeUsrSpfFlag`, `spfModelType`（被动算法运行结果，按轮发重算有效行去重统计生效率） |
| | **2c. 用户级滤波测量数据** | `ue` | `SINR` / `SIGNAL_POWER` / `INTERFERENCE_NOISE` | **滤波 `preSinr`**、`userLevelRsrp`、`userLevelNi`（`notes` 标 `[FILTERED]`；未重算行无效值置 `NULL`，轮发视图锚定 `bfgain` 非空重算行） |
| | **2d. 空间流级测量数据** | `stream` *(隶属 `ue`)* | `BF_GAIN` / `SINR` / `CHANNEL_DISPERSION` | 四流 **`instBfSinrGain[0..3]`**、**`postSinrPerUe[0..3]`**、**`cheReliaRho[0..3]`**（只在凑齐全部端口重算那一个频段位置更新，其余行无效值置 `NULL`） |
| **3. 资源级**<br>*(各 resource/port 独立实时取值)* | **3a. 开关与资源参数** | `resource` | `FEATURE_SWITCH` / `FREQ_RESOURCE` | 资源控制开关、`srsPeriod`、`freqUserRbNum`、`freqUserRbStart`、`ktcIdx` |
| | **3b. 状态（如 Port 级 DTX 状态）** | `resource` | `VALIDITY_STATE` | **`resourceDtxStatus`**（`0=正常, 1=DTX`；DTX 时同行瞬时测量填实测低值，作为前置门控隔离 DTX 行并单独统计 DTX 率） |
| | **3c-i. 站级/波束级/通道级测量** | `beam` / `antenna` / `rb` | `SIGNAL_POWER` / `INTERFERENCE_NOISE` / `DIAGNOSTIC_ARRAY` | 波束级 `rsrp`/波束级 `ni`、通道 `isRsrp[0..63]`、频域 `freqAntNi`、前级 `bfDagc` |
| | **3c-ii. 资源级瞬时测量数据** | `resource` | `SIGNAL_POWER` / `INTERFERENCE_NOISE` / `SINR` / `PROPAGATION_DELAY` | 单资源 **`usrRsrp`**、**`srsUeNiDb`**、**瞬时 `preSinrUeCurr`**、**`taValue`**（`notes` 标 `[INSTANTANEOUS]`；严禁跨 `resourceId` 简单平均抹平，结合 `resourceDtxStatus=0` 抓单路掉底） |

### 2.3 `data_level` 合法白名单（共 10 个，直接驱动多物理粒度防稀释视图）

对齐 `schemas.DataLevel`：

```text
cell | ue | resource | stream | antenna | beam | rb | pdp | record | unknown
```

| 取值 | 典型归属对象 | 多粒度引擎消费行为 |
| :--- | :--- | :--- |
| `cell` | 小区级开关/参数门限/有效性状态/硬件形态（如 `logicCellId`、`rxAntNum`、`srsSpfSwitch`、`spfPreSinrThd`） | 轮发级去重；小区级半静态开关/门限参与 $t_0$ 参数翻转审计 |
| `ue` | 用户级开关/参数、特性生效状态与**用户级滤波测量**（如 `crnti`、`ueLayerNum`、`codeUsrSpfSw`、`codeUsrSpfFlag`、**滤波 `preSinr`**、`userLevelRsrp`） | 未重算行无效值置 `NULL`；在 `v_l1_ue_sounding_round` 锚定 `instBfSinrGain[0] IS NOT NULL` 重算有效行去重（消除 `1T4R` 4行 vs `2T4R` 2行膨胀与旧值滞后） |
| `resource` | 单次 SRS 资源级开关/配置参数、Port 级 DTX 状态与**资源级瞬时测量**（如 `resourceDtxStatus`、`taValue`、`usrRsrp`、`srsUeNiDb`、**瞬时 `preSinrUeCurr`**、`freqUserRbNum`、`srsPeriod`） | 在 `v_l1_srs_resource` 按 `resourceId` 保留明细；轮发视图结合 `VALIDITY_STATE`（非 DTX 门控）计算跨 Resource 极差防稀释 |
| `stream` | **隶属用户级**的空间四流短数组或指标（如 `instBfSinrGain[0..3]`、`postSinrPerUe[0..3]`、`cheReliaRho[0..3]`） | 仅在凑齐全部端口重算位置有有效值（其余行无效值置 `NULL`）；动态识别活跃流 `[0..K-1]`，监控高阶流短板与流间极差 |
| `antenna` | 分接收天线通道级数组（如 `isRsrp[0..255]`、`freqAntNi`） | 按 `rxAntNum` 动态截断有效通道，用于阵面一致性与前级通道排查 |
| `beam` | 站级/分波束级测量数组（如波束级 RSRP、波束级 NI、波束权重） | 折叠存储于 `v_l1_srs_arrays` 按需流式统计波束偏斜 |
| `rb` | 分 RB / 子带级频域数组 | 频域子带干扰偏斜分析 |
| `pdp` | 时延功率谱抽头级数组（如 `taPdp[0..895]`） | 按 `pdpLen` 截断有效抽头 |
| `record` | 单条跟踪记录级时间坐标、TLV 封装头/长度及任务级计数（如 `uwTtiCnt1`、`frmNum`、`symIdx`、`uwLenth`） | 记录级坐标或 TLV 报文元数据 |
| `unknown` | **仅限未核实的 `UNMAPPED_FIELD` 占位使用**；升级为 `CODE_VERIFIED` / `VERIFIED` 时必须改为具体物理层级 | 未定级占位 |

### 2.4 `physical_role` 合法白名单（共 17 个，对齐 `_concepts.yaml`）

| 分类 | `physical_role` | 语义说明与典型字段 | 下游自动指标提取 (`catalog.py`) |
| :--- | :--- | :--- | :--- |
| **无线物理测量指标** | `SIGNAL_POWER` | 有用信号功率（如资源级瞬时 `usrRsrp`、波束级 RSRP、用户级滤波 `userLevelRsrp`） | 参与提取 |
| | `INTERFERENCE_NOISE` | 底噪与干扰功率（如资源级 `srsUeNiDb`、波束级 NI、用户级 `userLevelNi`） | 参与提取 |
| | `SINR` | 信干噪比（如用户级滤波 `preSinr`、空间流 `postSinrPerUe`、资源级瞬时 `preSinrUeCurr`） | 参与提取 |
| | `PROPAGATION_DELAY` | 传播时延/定时提前/绝对到达时刻偏移（如 `taValue`） | 参与提取 |
| | `CHANNEL_DISPERSION` | 信道相关性/色散、多径时延扩展、多普勒、莱斯 K 因子（如空间流 `cheReliaRho`、`srsMaxTmDelay`、`kFactor`） | 参与提取 |
| | `BF_GAIN` | 用户级空间流波束赋形增益及其分子/分母（如 `instBfSinrGain[0..3]`） | 概念本体合法角色 |
| **开关、参数与双态状态** | `FEATURE_SWITCH` | **三级静态/半静态控制开关**（小区级 `srsSpfSwitch`、用户级 `codeUsrSpfSw`、资源级控制开关） | 参与提取 + **$t_0$ 主动参数变更审计** |
| | `THRESHOLD` | **门限与阈值参数**（如生效门限 `spfPreSinrThd`、切换门限 `spfPreSinr3D4DThd`） | 参与提取 + **$t_0$ 门限配置变更审计** |
| | `VALIDITY_STATE` | **数据有效性与 DTX 前置门控状态**（如小区有效/无效状态、资源 Port 级 `resourceDtxStatus`；DTX 时同行瞬时测量为实测底噪低值，需前置门控隔离） | 参与提取 + **前置有效性/DTX 门控** |
| | `FEATURE_FLAG` | **特性实际生效状态/算法输出标志**（测量有效前提下的下游输出，如用户级 `codeUsrSpfFlag`） | 参与提取 + **运行态被动越限结果** |
| | `LAYER_COUNT` | 用户级空间流数配置参数（如 `ueLayerNum`，注意区分终端能力 vs 调度 Rank） | 参与提取 |
| | `TERMINAL_CAPABILITY` | 用户级终端收发/轮发能力参数（如 `selLayerNum`、`ueAntSwitch`） | 参与提取 |
| **时频与周期资源参数** | `FREQ_RESOURCE` | 资源级/用户级轮发周期 `srsPeriod`、BWP、RB 起始/带宽 `freqUserRbNum`、梳齿 `ktcIdx` | 白名单列参与 + **$t_0$ 资源配置审计** |
| **非物理标识/坐标** | `TIME_COORD` | 墙钟、帧/子帧/时隙/符号及内部更新时间戳（如 `uwTtiCnt1`、`frmNum`、`ueSymPos`、`bfUpdataTime`） | **强制屏蔽** |
| | `IDENTITY` | 小区/终端/资源/轮次 ID、TLV 封装元信息与软件计数（如 `crnti`、`sounding_round_id`、`uwLenth`、`tlv*_len`） | **强制屏蔽** |
| | `SERVING_STATE` | 服务/协作态归属标志（如 `compFlag`） | **强制屏蔽** |
| **高维数组** | `DIAGNOSTIC_ARRAY` | 折叠存储于 `l1_srs_arrays` 的高维天线通道/波束/频域/PDP/前级 DAGC 数组（如 `isRsrp`、`taPdp`、`bfDagc`、`dfmIfDagc`） | 数组族专用 |

### 2.5 `sentinels` 哨兵规范（对齐 `v1.yaml` `sentinel_policy` 与未重算行无效值过滤契约）

- **`kind` 合法 3 枚举**（严禁杜撰 `UNMEASURED`、`OVERFLOW`、`DISABLED` 等非法枚举）：
  - `UNMEASURABLE`：测量失败、低信噪比或定时估计算法无法输出有效结果（进入散点图顶层 `✕` 哨兵通道并计入特殊点占比；注意 `resourceDtxStatus=1` 时若瞬时测量填实测低值，靠 `VALIDITY_STATE` 门控而非固定哨兵值）；
  - `INVALID_INIT`：硬件寄存器、C 结构体默认初始化或**多端口轮发未凑齐重算行填充的无效占位值**（如 `0x7FFF`、`0x8000`、`0xFFFF` 等）；
  - `NOT_APPLICABLE`：当前特性未开启、未到达重算频段位置、模式不适用或分支跳过时填充的固定无效值。
- **`source`、`code_ref` 与运行时准入规则**：
  - 四级优先级：`SESSION_EXCLUDE_VALUES` > `HUMAN` > `CODE_AGENT` > `AUTO_HEURISTIC_UNMAPPED_ONLY`；
  - Code Agent 新增哨兵**必须填写 `source: CODE_AGENT`、`verified: false` 以及非空源码位置 `code_ref`**（严禁触碰已有 `source: HUMAN` 条目及任何 `status: VERIFIED` 人工权威字段的核心语义属性）；
  - **自动生效机制**：只要 `source: CODE_AGENT` 条目具备合法 `code_ref`，[`KnowledgeCatalog.get_sentinels_map`](../../../src/srs_agent/knowledge/catalog.py) 在构建 `v_*_valid` 视图时**默认自动将其置为 `NULL`**（确保未凑齐重算的 3 行自动变为 `NULL`，仅凑齐重算行的 `instBfSinrGain[0]` 保留有效非空值）；
  - **原始值铁律**：`sentinels.value` **必须填写 CSV 中的原始未缩放数值**（如 `32767`、`65535`、`-32768`），视图引擎严格先对原始值匹配哨兵置 `NULL`，然后再乘 `scale`。

### 2.6 字段完整属性速查表

| 键名 | 必填性 | 说明 |
| :--- | :--- | :--- |
| `status` | 必填 | `UNMAPPED_FIELD` / `CODE_VERIFIED` / `VERIFIED` |
| `tlv_segment` | 必填 | 保留原值（`tlv0`/`tlv1`/`tlv2`/`tlv3`），切勿改动 |
| `dtype` | 必填 | 13 个合法类型之一（`CODE_VERIFIED` / `VERIFIED` 时数组族 `dtype` 不能为 `unknown`） |
| `physical_role` | 核实后必填 | 17 个 `_concepts.yaml` 合法角色之一（`CODE_VERIFIED` 与 `VERIFIED` 均强校验） |
| `data_level` | 必填 | 10 个 `DataLevel` 合法枚举之一（核实后禁止留 `unknown`；特别注意区分用户级滤波 `ue` 与资源级瞬时 `resource`） |
| `zh_name` | 核实后必填 | 精准中文名；`UNMAPPED_FIELD` 占位为 `TBD` |
| `unit` | 核实后必填 | 物理单位（如 `dBm`/`dB`/`Ts`/`ns`/`us`/`rb`/`slot`/`count`/`flag`/`enum`/`id`/`bytes`/`bitmap`）；未知暂填 `raw` |
| `scale` | 核实后必填 | 原始值到 `unit` 的线性换算系数（`v_*_valid` 视图自动乘此系数；若 CSV 导出已为物理值**必须填 `1.0`**，严禁二次缩放） |
| `offset` | 偏置定标按需 | 可选零点偏移（默认 `0.0`，换算式 `physical = (raw + offset) * scale`） |
| `aliases` | 建议填写 | 观测指标填精准工程缩写/中文俗称；**非物理/内部元数据列一律填 `[]`** |
| `code_ref` | Code Agent 必填 | 基带源码精确位置，格式 `"path/to/file.c:L123 (memberName)"`（人工 `VERIFIED` 允许 `null`） |
| `notes` | Code Agent 必填 | **复数键名**；物理量须按第 4 节模板写明滤波 `[FILTERED]` / 瞬时 `[INSTANTANEOUS]` 及重算更新条件，非物理列须以 `[NON_PHYSICAL_METADATA]` 标明 |
| `sentinels` | 必填（无则 `[]`） | 哨兵对象列表，**`value` 必须为 CSV 原始未缩放值**（含未凑齐重算行的无效占位值），含 `kind`、`meaning`、`source` |
| `valid_range` | 物理量推荐 | `[min, max]` 换算为目标物理 `unit` 后的正常有效范围 |
| `extreme_bounds` | 关键物理量推荐 | `{low: ..., high: ...}`（目标物理 `unit` 口径），驱动散点图极端值 `◇` 分级通道 |
| `allowed_values` | 离散/开关推荐 | 合法枚举集合，如 `[0, 1]`、`[1, 2, 4, 8]` |
| `linear_power_mean` | dBm 功率类必填 | `true` 表示聚合时先转线性毫瓦域求均值再转回 dBm（同时触发 SQL AST 拦截裸 `AVG()`） |
| `never_drop` | 关键控制列按需 | `true` 防止 ETL 裁剪关键坐标或有效长度约束列（如 `rxAntNum`、`ueLayerNum`） |
| `cell_continuity_fill` | 小区级配置按需 | 小区半静态开关/门限可为 `true`；用户/资源运行态标志（如 `codeUsrSpfFlag`、`resourceDtxStatus`）**必须为 `false`** |
| `feature_tags` | 特性相关按需 | 关联特性标签列表，如 `[SPF]` |

### 2.7 分段因果引擎专项对齐五大铁律（人工补典与外部 Code Agent 刷源码必查）

1. **三态严格二分：主动开关 `FEATURE_SWITCH` vs 被动特性结果 `FEATURE_FLAG` vs 有效性/DTX 门控 `VALIDITY_STATE`**：
   - 源自 **OAM / RRC / 半静态配置结构体**的控制开关标 `FEATURE_SWITCH`（门限参数标 `THRESHOLD`，周期/带宽配置参数标 `FREQ_RESOURCE`）；
   - 源自 L1 测量正常前提下算法输出的**特性生效状态**（如 `codeUsrSpfFlag`、`postSinrIrcFlag`、`bfGainAlgInd`）标 `FEATURE_FLAG`；
   - 源自小区/资源/Port **数据有效性与 DTX 检出状态**（如 `resourceDtxStatus`：DTX 时同行瞬时测量填实测底噪低值）**必须标 `VALIDITY_STATE`**，驱动下游前置隔离无效/DTX 行，杜绝误诊为空口深衰落。
2. **严格区分“用户级重算滤波/空间流列（`ue` / `stream`）”与“资源级逐行瞬时列（`resource`）”**：
   - 核查 C 源码更新时机：凡只在**凑齐全部发射端口/跳频子带位置触发重算**时才更新、其余 `resource` 行填无效值的字段（如滤波 `preSinr`、四流 `instBfSinrGain[0..3]`、`postSinrPerUe[0..3]`、`cheReliaRho[0..3]`），`data_level` 必须标 `ue` 或 `stream`，并务必把未更新行填充的无效值录入 `sentinels`（使引擎通过 `instBfSinrGain[0] IS NOT NULL` 精准锚定重算行）；
   - 凡每次单 `resource` 到达即实时测量的字段（如 `usrRsrp`、`srsUeNiDb`、瞬时 `preSinrUeCurr`、`taValue`），`data_level` 必须标 `resource`（或波束/通道子维 `beam`/`antenna`/`rb`）。
3. **核对 CSV 导出序列化代码，严防 `scale` 二次缩放**：
   - 填 `scale` 前必须同时查看① C 打点结构体定标注释（如 Q6/Q8/Q15）与② CHR/CSV 解析导出工具代码（或核对 3 个真实 CSV 非空样本值）：
   - 若导出 CSV 时已除以 `64.0 / 256.0` 转为浮点物理值，**必须填 `scale: 1.0`**；仅当 CSV 中落盘的确实是原始定点整数（如 `cheReliaRho` 落盘 `0..32767`、`usSrsMaxTmDelay` 落盘 Q6 整数）时，才填写对应缩放系数 `scale`（如 `0.0000305185`、`0.015625`）。
4. **基带前级接口诊断列（DAGC / MARP / DFM 相关列）专项核实要求**：
   - 对 SRS TLV 中采集的前级数字前端/自动增益/校准相关列（如标量/短数组 `almnetBaseDagc`、`dagcAndHisCheFilterFlag`、`dbgAgcGain`，及 `array_families` 中的 `bfDagc`、`dfmIfDagc`）：
     - 核实源码写明其前级输入模块（如 MARP/DFM 接口增益字）、每个数组下标对应的物理对象（天线通道 / 波束 / 时隙 / 频段）及异常跳变/饱和截幅含义写入 4 段式 `notes`；
     - 严格区分**前级增益数据列**与**报文打包长度列**（如 `dfmIfdagcLen` 必须按第 3.1 节标为 `IDENTITY` + `[NON_PHYSICAL_METADATA / TLV_META]`，严禁混为增益物理量）。
5. **支持标量 `fields` 与数组族 `array_families` 双通道补丁（人工 `VERIFIED` 严禁覆盖）**：
   - `apply_field_catalog_patch` 同时支持更新 `fields` 与 `array_families`（对专家人工录入的 `status: VERIFIED` 字段执行顶层防覆盖硬锁）；补全 `array_families` 时务必核实 `dtype != unknown` 并在 `notes` 中写明动态有效长度控制列（如 `rxAntNum`、`ueLayerNum`、`pdpLen`、`dfmIfdagcLen`）。

---

## 3. 物理量 vs 非物理元数据判定规则（防因果误吸与身份泄露）

实测表明，CSV 中大量 `UNMAPPED_FIELD` 并非无线信道物理量，而是**时间戳、芯片内部 UE/小区 ID、TLV 封装字节长度或软件内部计数器**。一旦这些列被误标为物理量或长期缺失非物理标记，下游因果共动扫描会将其作为伪物理特征吸入归因报告，甚至泄露芯片内部用户 ID。

### 3.1 一票判定决策表

在给任何字段选择 `physical_role` 之前，先对照源码回答：**“该数值的变化是否直接反映空口电磁传播、射频收发质量、无线资源调度或无线算法特性生效？”**

| 字段类型 | 真实字段示例（来自 `v1.yaml` / CSV） | 正确 `physical_role` | `data_level` | `aliases` | `notes` 必带前缀与要求 |
| :--- | :--- | :--- | :--- | :--- | :--- |
| **时间戳 / 内部更新时刻 / 帧隙坐标** | `bfUpdataTime`、`tlv2_slot`、`subFrmNo`、`frmNo`、`uwTtiCnt1` | `TIME_COORD` | `record` 或 `ue` | `[]` | `[NON_PHYSICAL_METADATA]` 说明为内部时钟/更新时间/帧隙坐标，非无线物理量，禁止参与因果归因 |
| **内部身份 / 芯片 UE 索引 / 对端 ID** | `chipUeId`、`ueId`、`chipBfUeId`、`chipBfExtUeId`、`reOrthUeId`、`almnetUeId`、`robustUeId`、`chipUeIdOppo`、`logicCellIdOppo`、`cellID` | `IDENTITY` | `ue` 或 `cell` | `[]` | `[NON_PHYSICAL_METADATA / IDENTITY]` 说明为芯片/模块内部索引或邻区标识，属敏感身份列，禁止作为物理特征或对外暴露 |
| **TLV 封装头 / 字节长度 / 数组打包长度** | `tag`、`len`、`uwTag1`、`uwLenth`、`tlv*_len`（如重命名列 `tlv2_dup1_len`）、`pdpLen`、`noiseLen`、`bestPmiLen`、`rbnPostSinrLen`、`pucchRsrpLen`、`dfmIfdagcLen`、`uePostSinrLen`、`rsrpLen`、`totalLen` | `IDENTITY` | `record` | `[]` | `[NON_PHYSICAL_METADATA / TLV_META]` 说明为 TLV 报文头、字节长度或序列化数组长度，严禁误判为射频/信道物理量 |
| **软件内部流程/滤波/重置计数器 (`*Cnt`)** | `resetCnt`、`srsNoPdpFiltCnt`、`filterCnt`、`resourceScheCnt`、`hSpfGapCnt`、`hBaseGapCnt`、`aoaFilterRptCnt`、`reOrthCntComimo` | `IDENTITY`（或单调时序标 `TIME_COORD`） | `ue` / `resource` / `record` | `[]` | `[NON_PHYSICAL_METADATA]` 说明为软件内部状态/滤波/重置计数器，单调递增或复位跳变属程序行为，非空口物理因；仅当源码证实其为真实无线特性开关或离散状态标志时才可标 `FEATURE_FLAG` / `FEATURE_SWITCH` |

### 3.2 非物理列标准写法示例（正例）

> 注：以下示例中的 `dtype` / `code_ref` 仅为格式示范，实操请严格按真实基带源码填写。

```yaml
# 1) 内部时间戳/更新时刻 -> TIME_COORD
bfUpdataTime:
  status: CODE_VERIFIED
  tlv_segment: tlv1
  dtype: uint32
  physical_role: TIME_COORD
  data_level: ue
  zh_name: BF 权值更新时间戳
  unit: slot
  scale: 1.0
  aliases: []
  code_ref: "l1_srs/inc/l1_srs_chr_tlv.h:L215 (uwBfUpdataTime)"
  sentinels: []
  notes: "[NON_PHYSICAL_METADATA] 内部波束权值最近一次更新的时隙/时间计数，仅作时序同步与调试参考，非无线信道物理量，禁止参与因果共动分析。"

# 2) 芯片内部 UE 标识 -> IDENTITY
chipUeId:
  status: CODE_VERIFIED
  tlv_segment: tlv1
  dtype: uint16
  physical_role: IDENTITY
  data_level: ue
  zh_name: 芯片内部 UE 索引
  unit: id
  scale: 1.0
  aliases: []
  code_ref: "l1_srs/inc/l1_srs_chr_tlv.h:L188 (usChipUeId)"
  sentinels:
    - value: 65535
      kind: INVALID_INIT
      meaning: 未分配芯片 UE 索引占位值 (0xFFFF)
      source: CODE_AGENT
      code_ref: "l1_srs/src/l1_srs_ue_mgr.c:L94"
      verified: false
  notes: "[NON_PHYSICAL_METADATA / IDENTITY] 基带芯片内部 UE 句柄索引（与空口 CRNTI 独立分配），非物理观测量且属内部身份标识，严禁参与因果分析或作为用户别名映射。"

# 3) TLV 封装字节长度 / 数组打包长度 -> IDENTITY (record 级协议元数据)
pdpLen:
  status: CODE_VERIFIED
  tlv_segment: tlv3
  dtype: uint16
  physical_role: IDENTITY
  data_level: record
  zh_name: PDP 载荷打包长度
  unit: count
  scale: 1.0
  aliases: []
  code_ref: "l1_srs/inc/l1_srs_chr_tlv.h:L612 (usPdpLen)"
  sentinels: []
  notes: "[NON_PHYSICAL_METADATA / TLV_META] TLV3 段落中 taPdp 数组实际序列化的有效长度元数据（如 uwLenth、tlv*_len 同理），仅用于报文解析与有效长度校验，非无线物理测量指标。"
```

### 3.3 高危反例（严禁出现）

```yaml
# ❌ 错误反例 1：把内部时间戳误标为传播时延，还写了通用中文别名“时间”
bfUpdataTime:
  physical_role: PROPAGATION_DELAY   # ❌ 错！会导致因果分析把单调增长时间戳当成物理时延
  aliases: [时间, 更新时间]            # ❌ 错！“时间”会误匹配几乎所有含“时间”的用户问句

# ❌ 错误反例 2：把芯片内部 UE ID 标成特性状态，或与 crnti 抢别名
chipUeId:
  physical_role: FEATURE_FLAG        # ❌ 错！会进入因果离散状态扫描并泄露内部用户 ID
  aliases: [UE, 用户, ID]            # ❌ 错！与 crnti 串台并污染短词提取

# ❌ 错误反例 3：把 TLV/数组长度列误标为信号功率或频域资源
rsrpLen:
  physical_role: SIGNAL_POWER        # ❌ 错！长度列不是 RSRP 功率，会被误吸入功率归因
  aliases: [RSRP长度, 长度]           # ❌ 错！短词“长度”和含 RSRP 别名会引发误匹配
```

---

## 4. 物理量补全规范：反“望文生义”与通信推理语义升级

无线基带字段命名常存在历史缩写与语义偏差（典型案例：**`srsMaxTmDelay` 在实测中实际是末径绝对位置而非多径时延扩展**）。若 Code Agent 仅凭英文名猜测，下游诊断 Agent 的通信原理推理会被直接误导（例如把整体定时窗平移误判为多径扩散）。

### 4.1 补全任意物理量前的“源码实证五问”

1. **绝对位置 vs 相对差值/扩展**：对所有时延、定时、PDP、偏移、增益类字段，**必须追踪源码赋值公式**，明确区分：
   - 是**绝对位置**（如首径位置、主径抽头位置、末径位置、相对 FFT 窗起点的索引）？
   - 还是**相对差值/扩展**（如 `末径位置 - 首径位置` 的时延扩展、`当前值 - 参考值` 的偏移量）？
2. **参考零点与符号方向**：明确零点基准、正负号物理方向（例如正值表示信号提前到达还是滞后到达、对应距离拉近还是拉远）、以及属于单程时延还是往返时延（RTT）。
3. **定点 `scale` 与物理 `unit` 精确公式**：写明 `physical_val = (raw_val - offset) * scale`，并注明采样率/子载波间隔前提（如 30 kHz SCS 下 `1 Ts = 1/61.44 MHz ≈ 16.276 ns`）或定标 Q 格式（如 Q6 = `1/64 = 0.015625`、Q8 = `1/256 = 0.00390625`）；若导出值已为浮点物理量，必须显式填 `scale: 1.0` 和真实 `unit`。
4. **全量哨兵与边界值**：排查结构体 `memset` 初始化、低 SNR/DTX 保护分支、饱和限幅上下界，登记全部无效值及对应 `kind`（`UNMEASURABLE` / `INVALID_INIT` / `NOT_APPLICABLE`）。
5. **结构化 4 段式 `notes`（赋能下游通信原理推理与 RAG 检索）**：
   - `【物理口径】`：绝对位置/相对差值定义、零点与符号方向、源码换算公式；
   - `【关联字段】`：与哪些字段存在物理耦合、衍生差值公式或前提依赖；
   - `【异常线索】`：典型跳变/抬升/跌落对应的无线物理成因，供诊断 Agent 形成假设；
   - `【易混淆提醒】`：显式指出它**不是**什么，阻断常见误解。

### 4.2 物理量黄金范例（含 `taValue`、`srsMaxTmDelay`、`usrRsrp`、`codeUsrSpfFlag`）

> **重要提醒**：以下范例中的 `scale`、`valid_range`、`code_ref` 数值与行号均为**规范格式示范**；外部 Code Agent 实操修改 `v1.yaml` 时，**必须以当前基带源码仓真实结构体与计算公式为准，严禁直接照抄示例数值**！

#### 范例 A：`taValue`（定时/传播时延类，演示保留 `HUMAN` 哨兵 + 符号/换算口径）

```yaml
taValue:
  status: CODE_VERIFIED                 # 经专家核定后升级为 VERIFIED
  tlv_segment: tlv1
  dtype: int16                          # 按源码真实有符号/无符号类型填写（见 2.2 白名单）
  physical_role: PROPAGATION_DELAY
  data_level: resource
  zh_name: 时间提前量估计偏移 TA
  unit: ns                              # 若直接保留采样点则填 Ts 且 scale: 1.0；若换算为 ns 则填对应 scale
  scale: 16.2760417                     # 示例：30kHz 下 1 Ts = 1000/61.44 ns（实操须以源码定标为准）
  valid_range: [-500, 500]              # 示例物理有效区间（需注明按原始或物理单位）
  extreme_bounds:
    low: -300.0
    high: 300.0
  aliases:
    - TA
    - 时间提前量
  code_ref: "l1_srs/src/l1_srs_ta_est.c:L318 (sTaValue)"
  sentinels:
    - value: 32767
      kind: UNMEASURABLE
      meaning: 测不到/定时估计无效（列级过滤并单列 sentinel_cnt 特殊点统计）
      source: HUMAN                     # 严格保留已有 HUMAN 哨兵，严禁修改或删除
      code_ref: null
      verified: true
  notes: >-
    【物理口径】基带 SRS 上行定时估计的相对偏移量（非终端累计绝对 TA 命令值），源码 sTaValue 为有符号定点整数，
    换算公式 physical_ns = raw * 16.2760417（30kHz SCS 下 1 Ts = 1/61.44MHz，单向距离折合约 2.44 m/Ts，
    正值表示信号到达相对参考窗滞后/链路拉远，负值表示提前/拉近，以实际源码符号定义为准）。
    【关联字段】与首径到达位置、srsMaxTmDelay（末径位置）、usrRsrp（链路损耗）及 MAC CE TA Command 闭环调整强关联。
    【异常线索】缓变上漂多为 UE 拉远或晶振频偏累积；阶跃回拉常对应 L2 下发 MAC CE TA Command 闭环校准；
    无规律大幅尖峰需结合 usrRsrp/preSinr 排查低 SNR 定时抓错径、NLOS↔LOS 转角切径或强反射径抢占首径。
    【易混淆提醒】需区分单次 SRS 残余定时偏移与累计绝对 TA；32767 (0x7FFF) 为不可测哨兵，非超大传播距离。
```

#### 范例 B：`srsMaxTmDelay`（反“望文生义”标杆：明确标注为末径绝对位置而非时延扩展）

```yaml
srsMaxTmDelay:
  status: CODE_VERIFIED
  tlv_segment: tlv1
  dtype: uint16                         # 按源码真实整型填写
  physical_role: CHANNEL_DISPERSION
  data_level: resource
  zh_name: SRS 末径绝对到达位置（非时延扩展）
  unit: Ts                              # 或换算后 ns/us，务必与 scale 一致
  scale: 1.0                            # 示例：原始单位即 Ts（实操须按源码真实定标填写）
  valid_range: [0, 512]
  aliases:
    - 末径位置
    - 最大径时延位置
    # ⚠️ 若源码确认其为“末径绝对位置”而非“末径-首径差值”，严禁填写 "DS" 或 "时延扩展"！
  code_ref: "l1_srs/src/l1_srs_pdp.c:L412 (usSrsMaxTmDelay)"
  sentinels:
    - value: 65535
      kind: UNMEASURABLE
      meaning: 低 SNR/DTX 或未检出有效多径时的无效占位值 (0xFFFF)
      source: CODE_AGENT                # Code Agent 新增哨兵必须为 CODE_AGENT + verified: false
      code_ref: "l1_srs/src/l1_srs_pdp.c:L415"
      verified: false
  notes: >-
    【物理口径】PDP 检测窗内最晚有效多径的绝对抽头位置（相对于定时参考窗起点的绝对位置，不是“末径 - 首径”的相对时延扩展 DS），
    原始值单位为基带采样点 Ts（30kHz 下 1 Ts ≈ 16.276 ns，换算式 physical_ns = raw * 16.2760417）。
    【关联字段】真正的多径时延扩展（Delay Spread）近似等于末径位置与首径/主径位置之差（如结合 taValue 或首径抽头位置作差）；
    当整体定时窗或 taValue 发生平移时，本字段作为绝对位置会随之同步平移，不可直接把同步平移误判为多径扩展增大。
    【异常线索】若 srsMaxTmDelay 突增而 taValue/首径位置保持稳定，说明出现远端反射/散射强径导致真实多径扩展增大，易劣化波束相关性与 BF 增益；
    若与 taValue 同向等幅阶跃，则优先排查定时基准跳变、TA 闭环调整或切径导致的整体窗位移。
    【易混淆提醒】虽然字段名为 MaxTmDelay，但源码含义为末径绝对位置，严禁等同于均方根时延扩展 (RMS DS) 或最大相对时延扩展。
```

#### 范例 C：`usrRsrp`（dBm 功率类，演示 `linear_power_mean` 与 `extreme_bounds`）

```yaml
usrRsrp:
  status: VERIFIED
  tlv_segment: tlv1
  dtype: float32
  physical_role: SIGNAL_POWER
  data_level: resource
  zh_name: 用户 SRS 资源 RSRP
  unit: dBm
  scale: 1.0
  linear_power_mean: true               # dBm 功率聚合先转线性毫瓦求均值再转 dBm
  extreme_bounds:
    low: -160.0
    high: -60.0
  aliases:
    - RSRP
    - 信号强度
  code_ref: "l1_srs/src/l1_srs_meas.c:L186 (fUsrRsrp)"
  sentinels:
    - value: -32768
      kind: INVALID_INIT
      meaning: 硬件/基带无效哨兵填充值
      source: HUMAN
      code_ref: null
      verified: true
    - value: 65535
      kind: INVALID_INIT
      meaning: 硬件/基带无效哨兵填充值
      source: HUMAN
      code_ref: null
      verified: true
  notes: >-
    【物理口径】单次 SRS 轮发资源级单 RE 接收有用信号功率（单位 dBm，导出已为物理值 scale=1.0）。
    【关联字段】与 srsUeNiDb 共同决定 preSinr；与 freqUserRbNum 存在功率谱密度耦合。
    【异常线索】当边缘终端满功率发射且 SRS 从宽带切窄带跳频（freqUserRbNum 骤降）时，总发射功率集中到更少 RB 会使 usrRsrp 阶跃抬升 6~9 dB，严禁误判为覆盖突然好转。
    【易混淆提醒】本字段为资源级主 RSRP 列，区别于用户级综合平滑列 userLevelRsrp。
```

#### 范例 D：`codeUsrSpfFlag`（离散特性生效标志，演示 `allowed_values` 与 `cell_continuity_fill`）

```yaml
codeUsrSpfFlag:
  status: VERIFIED
  tlv_segment: tlv1
  dtype: int8
  allowed_values: [0, 1]
  physical_role: FEATURE_FLAG
  data_level: ue
  zh_name: 用户 SPF 实际生效标志
  unit: flag
  scale: 1.0
  cell_continuity_fill: false           # 用户级瞬时生效标志，严禁按小区级前向补齐
  feature_tags: [SPF]
  aliases:
    - SPF生效标志
  code_ref: "l1_srs/src/l1_spf_ctrl.c:L246 (ucCodeUsrSpfFlag)"
  sentinels: []
  notes: >-
    【物理口径】码分用户 SRS 超级频分（SPF）最终生效标志（0=未生效，1=生效）。
    【关联字段】受 srsSpfSwitch、isAiranActInd、codeUsrSpfSw、preSinr/preSinrUeCurr <= spfPreSinrThd 及带宽门限 freqUserRbNum 联合约束。
    【异常线索】若前述开关与 SINR 条件全满足仍置 0，优先核查窄带 BWP（如 freqUserRbNum 低于算法最小 RB 门限）或保护互斥分支。
    【易混淆提醒】与筛选中间标志 spfFreqEnFlag 不同，本列为最终生效口径；严禁随小区级参数连续性填充。
```

### 4.3 数组族（`array_families`）补全规范

- **必须使用真实键名 `length` 与 `storage`**（`validator.py` 与 `etl_srs.py` 消费 `length` 与 `storage`，切勿写成 `max_len`）：
  - `length`：CSV 表头按芯片最大硬件规格展开的固定长度（如 `256`、`896`）；
  - `storage`：短数组（`length <= 4`）填 `main_flat`；长数组（`length > 4`）填 `arrays_list`（折叠落盘至 `l1_srs_arrays.parquet`）；
  - `dtype`：**必填**，且 `status: VERIFIED` 时严禁为 `unknown`；
  - **动态有效长度控制列**：必须在 `notes` 中明确写明控制实际有效元素个数的标量字段（如 `rxAntNum`、`ueLayerNum`、`pdpLen`），严禁将最大表头长度误注为固定物理通道数。

```yaml
# array_families 标准范例
isRsrp:
  status: VERIFIED
  tlv_segment: tlv1
  length: 256
  storage: arrays_list
  physical_role: DIAGNOSTIC_ARRAY
  data_level: antenna
  zh_name: 通道级 RSRP（有效长度受 rxAntNum 约束）
  unit: dBm
  scale: 1.0
  dtype: float32
  notes: "表头按最大 256 通道展开，实际数据仅前 rxAntNum 列有效（如 64T64R 仅 [0..63] 有值，[64..255] 为 NULL）；聚合前须过滤 NULL 与哨兵值。"
```

---

## 5. `aliases` 防误匹配红线（避免指标提取串台）

[`KnowledgeCatalog.extract_metrics_from_text`](../../../src/srs_agent/knowledge/catalog.py) 按以下规则从用户自然语言问句提取指标：
- 优先级 `0`：字段英文原名（`len >= 4`）；
- 优先级 `1`：`aliases`（忽略大小写；**纯 ASCII 使用字母数字词边界，中文使用子串匹配**）；
- 优先级 `2`：`zh_name` 括号 `（`/`(` 前的核心中文名（`len >= 2`）；
- [`KnowledgeCatalog.resolve_metric_alias`](../../../src/srs_agent/knowledge/catalog.py) 按字典顺序返回**首个命中**字段。

因此填写 `aliases` 与 `zh_name` 必须严守以下 5 条红线：

1. **非物理/标识/坐标列一律 `aliases: []`**：新补全的 `IDENTITY`、`TIME_COORD`、`SERVING_STATE`、TLV 长度列与软件计数器禁止填写通用别名（已有核心坐标列 `logicCellId`/`crnti` 保持现状即可，新增 `chipUeId` 等内部 ID 绝不允许填 `UE`/`用户`/`ID`）。
2. **严禁使用短通用英文词与高频对话中文子串**：
   - 禁止英文词：`id`、`len`、`num`、`cnt`、`flag`、`time`、`pos`、`tag`、`val`、`max`、`min`、`avg`、`ue`、`cell`、`slot`、`idx`、`type`、`mode`、`status`；
   - 禁止中文词：`时间`、`长度`、`状态`、`开关`、`计数`、`用户`、`小区`、`位置`、`数值`、`指标`、`差异`、`比例`、`正常`、`异常`、`参数`（因中文走子串匹配，极易误命中无关问句）。
3. **严禁跨语义借用或抢占主列权威简称**：
   - 若源码证实某字段不是某物理概念，**必须移除误导性别名**（例如 `srsMaxTmDelay` 为末径位置时，严禁挂 `DS`/`时延扩展`）；
   - 辅助列/派生列（如 `userLevelRsrp`、`preSinrUeCurr`、`srsExtMaxTmDelay`）严禁抢占主列权威简称（`RSRP`、`SINR`、`TA`、`NI`）。
4. **全局唯一性**：同一别名严禁同时出现在两个不同字段的 `aliases` 中，否则 `resolve_metric_alias` 会静默遮蔽靠后的字段。
5. **警惕 `zh_name` 括号前核心名过短/泛化**：物理列的 `zh_name` 在括号前应带领域限定词（如写 `SRS 末径到达位置（非时延扩展）`，而不要只写 `位置（SRS末径）`）。

---

## 6. 不可违背的 4 条核心红线

1. **严禁覆盖 `source: HUMAN` 哨兵或人工确认口径**
   - 字典中标记 `source: HUMAN` 的哨兵（例如 `taValue=32767`、`usrRsrp=-32768/65535`、`srsUeNiDb=-32768/65535`）具有高于 `CODE_AGENT` 的优先级。
   - 若源码分析与现有 `source: HUMAN` 冲突，只能输出冲突 Diff 报告交无线维护专家裁决，**严禁修改或删除原条目**（`apply_field_catalog_patch` 也会在代码层硬拦截）。
2. **严禁望文生义填写 `scale`、`unit`、`physical_role` 或 `notes`**
   - 每一项从 `UNMAPPED_FIELD` 升级或从 `scale: null` 补全的结论，必须提供可回溯的 `code_ref`（源码路径:行号 + 结构体成员名）。
3. **严禁把非物理元数据标成无线观测指标**
   - 时间戳（`bfUpdataTime`）、内部身份（`chipUeId`）、TLV/数组长度（`uwLenth`/`tlv*_len`/`pdpLen`）和软件流程计数（`*Cnt`）必须按第 3 节隔离，防止污染下游因果引擎。
4. **严禁跳过 `srs-agent validate` 直接提交**
   - 任何手工或脚本修改必须通过静态契约门禁后方可合入。

---

## 7. 标准补丁提交流程（推荐）

尽量避免直接手工大段改写 `v1.yaml`，优先通过受控接口提交（自动执行 `source: HUMAN` 防覆盖检查、强制 `CODE_AGENT` 哨兵审入标记、以及 `validator.py` 失败自动回滚）。

### 方式 A：通过 API（先 `dry_run: true` 预检，再落盘）

```bash
curl -X POST http://127.0.0.1:8000/api/crystallize \
  -H "Content-Type: application/json" \
  -d '{
    "source_type": "l1_srs",
    "field_name": "srsMaxTmDelay",
    "actor": "CODE_AGENT",
    "dry_run": true,
    "patch": {
      "status": "CODE_VERIFIED",
      "dtype": "uint16",
      "physical_role": "CHANNEL_DISPERSION",
      "data_level": "resource",
      "zh_name": "SRS 末径绝对到达位置（非时延扩展）",
      "unit": "Ts",
      "scale": 1.0,
      "aliases": ["末径位置", "最大径时延位置"],
      "code_ref": "l1_srs/src/l1_srs_pdp.c:L412 (usSrsMaxTmDelay)",
      "notes": "【物理口径】PDP 窗内最晚有效多径的绝对抽头位置（非时延扩展 DS），1 Ts ≈ 16.276 ns。【关联字段】与首径/taValue 作差方为真实多径时延扩展，需区分整体定时窗平移与真实多径扩散。【异常线索】独立抬升指向远端反射强径，与 taValue 同步阶跃指向定时基准跳变。【易混淆提醒】非 RMS DS。",
      "sentinels": [
        {
          "value": 65535,
          "kind": "UNMEASURABLE",
          "meaning": "低 SNR/DTX 导致未检出有效多径 (0xFFFF)",
          "code_ref": "l1_srs/src/l1_srs_pdp.c:L415"
        }
      ]
    }
  }'
```

确认返回 `{"ok": true, ...}` 后，将 `"dry_run": false` 再次提交，系统会自动校验落盘并热刷新内存字典与检索索引。

### 方式 B：通过 Python 脚本调用

```python
from pathlib import Path
from srs_agent.knowledge.crystallizer import apply_field_catalog_patch

res = apply_field_catalog_patch(
    Path("knowledge_assets"),
    source_type="l1_srs",
    field_name="kFactor",
    patch={
        "status": "CODE_VERIFIED",
        "dtype": "int16",
        "physical_role": "CHANNEL_DISPERSION",
        "data_level": "resource",
        "zh_name": "莱斯 K 因子",
        "unit": "dB",
        "scale": 0.00390625,  # 示例：Q8 定点 dB = raw / 256.0（实操须以源码为准）
        "aliases": ["K因子", "莱斯K因子"],
        "code_ref": "l1_srs/src/l1_srs_channel.c:L205 (sKFactorDbQ8)",
        "notes": "【物理口径】主径功率与散射径功率比值（Q8 定点 dB）。【关联字段】与多径时延扩展负相关，K 因子越高说明 LOS 视距分量越强。【异常线索】K 因子骤降常伴随 LOS→NLOS 遮挡切径或强多径散射。【易混淆提醒】确认源码为 dB 口径而非线性比值。",
    },
    actor="CODE_AGENT",
    dry_run=False,
)
assert res["ok"], res
```

---

## 8. 提交前强制自检命令

每次更新 `v1.yaml` 后，**必须**在仓库根目录运行以下校验并确保 100% 通过：

```bash
# 1. 静态契约门禁（强制必跑，验证所有白名单、notes 键名、数组族与特性引用）
srs-agent validate
# 若当前环境未安装 CLI 入口，可使用等价命令：
PYTHONPATH=src python -m srs_agent.knowledge.validator knowledge_assets

# 2. 别名唯一性与非物理列别名快速自检（强烈推荐）
python3 - <<'EOF'
import yaml
from pathlib import Path
data = yaml.safe_load(Path("knowledge_assets/field_catalog/l1_srs/v1.yaml").read_text(encoding="utf-8"))
seen = {}
for fn, meta in (data.get("fields") or {}).items():
    for al in (meta or {}).get("aliases") or []:
        key = str(al).strip().lower()
        if key in seen:
            print(f"[ALIAS_DUP] {al!r}: {seen[key]} vs {fn}")
        seen[key] = fn
print("Alias uniqueness check done.")
EOF

# 3. 端到端与因果引擎回归测试（仓库开发环境推荐执行）
pytest -v tests/test_v61_all_fixes.py tests/test_real_data_e2e.py tests/test_causal_deep_dive.py
```

跨 Agent 协同流程与 `CodeHandoffPayload` 交接包规范请参阅：[docs/04_CODE_AGENT_COLLAB_AND_CASE.md](../../../docs/04_CODE_AGENT_COLLAB_AND_CASE.md)。
