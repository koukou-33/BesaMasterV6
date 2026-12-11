# `l1_srs/v1.yaml` 字段字典维护与 Code Agent 补全指南

本目录存放 5G NR L1 SRS 基带跟踪 CSV 的权威字段字典（[v1.yaml](./v1.yaml)）。该字典同时驱动：
1. **ETL 数据解析与视图清洗**（列级哨兵置 `NULL`、稀疏数组 `array_families` 折叠、白名单列防裁剪）；
2. **自然语言指标别名识别**（[`KnowledgeCatalog.extract_metrics_from_text`](../../../src/srs_agent/knowledge/catalog.py)）；
3. **图表与统计护栏**（单位换算、极端值通道 `extreme_bounds`、哨兵顶层通道 `sentinels`、按 `data_level` 分线）。

当诊断过程中遇到 `status: UNMAPPED_FIELD`、或 `scale: null`（如 `taValue`、`srsMaxTmDelay`、`kFactor`）需要结合基带 C/C++ 源码补齐精确物理口径时，**Code Agent 必须严格按照本指南操作**。

---

## 1. 字典顶层结构

```yaml
schema_version: field_catalog.v3_1
source_type: l1_srs
format_version: v1
encoding: utf-8-sig
fields:          # 标量字段与短数组展开列（<= 4 元素）
  <fieldName>: ...
array_families:  # 长数组族（> 4 元素，落盘至 l1_srs_arrays.parquet）
  <familyName>: ...
```

---

## 2. 字段状态流转

| `status` | 含义 | 触发来源 |
| :--- | :--- | :--- |
| `UNMAPPED_FIELD` | 自动扫描表头生成的占位字段，尚未核实物理语义 | CSV 表头自动发现 |
| `CODE_VERIFIED` | Code Agent 已对照基带源码补齐类型、量纲、换算比例与哨兵，待人工复核 | Code Agent 补丁 |
| `VERIFIED` | 经无线维护专家审核确认的权威口径 | 人工专家确认 |

---

## 3. Code Agent 补全字段必填规范

补全某个字段时，请对照基带结构体定义、定点定标宏、序列化/打点代码，填写以下属性：

```yaml
taValue:
  status: CODE_VERIFIED                 # 人工复核后可升级为 VERIFIED
  tlv_segment: tlv1                     # 保留原值，切勿修改
  dtype: int16                          # int8/int16/int32/int64/uint8/uint16/uint32/uint64/float32/float64/string/bool/unknown
  physical_role: PROPAGATION_DELAY      # 必填，见下方合法枚举
  data_level: ue                        # 必填，见下方合法枚举（CI 强校验）
  zh_name: 时间提前量偏移 TA              # 必填，简洁中文名（供报告与别名匹配）
  aliases:                              # 建议填写：常用工程缩写与中文俗称
    - TA
    - 时间提前量
  unit: Ts                              # 物理单位，如 dBm / dB / Ts / ns / us / RB / count / flag / id
  scale: 1.0                            # 原始值到物理单位的换算系数（如 Q8 定点数填 0.00390625；未知填 null）
  valid_range: [-1000, 1000]            # 物理正常有效范围（可选）
  extreme_bounds:                       # 散点图极端值(◇)分级阈值（可选）
    low: -500
    high: 500
  code_ref: "src/l1/srs/srs_trace.h:L102 (sTaValue, 1 Ts = 16.276ns)"  # 必填：源码文件路径、行号与结构体成员
  notes: "测量无效时基带填 0x7FFF (32767)" # 关键前提、生效条件或易混淆提醒
  sentinels:                            # 列级无效哨兵值列表
    - value: 32767
      kind: INVALID_INIT                # INVALID_INIT / UNMEASURED / OVERFLOW / DISABLED
      meaning: 未测量或初始化占位值 (0x7FFF)
      source: CODE_AGENT                # Code Agent 写入必须标注 CODE_AGENT
      verified: true                    # 仅 verified: true 或 source: HUMAN 才会在视图中生效置 NULL
```

### 3.1 `data_level` 合法白名单（CI 强校验）
`cell` | `ue` | `resource` | `stream` | `antenna` | `beam` | `rb` | `pdp` | `record` | `unknown`

### 3.2 `physical_role` 常用枚举
- **指标/特性类**（会自动参与自然语言问句指标别名提取）：
  - `SIGNAL_POWER`（如 RSRP）
  - `INTERFERENCE_NOISE`（如 NI / 底噪）
  - `SINR`（如 preSinr）
  - `PROPAGATION_DELAY`（如 TA）
  - `CHANNEL_DISPERSION`（如时延扩展 DS、多普勒、莱斯 K 因子）
  - `THRESHOLD`（门限）
  - `FEATURE_FLAG` / `FEATURE_SWITCH`（特性开关与生效标志）
  - `LAYER_COUNT` / `TERMINAL_CAPABILITY`（能力流数/Tx 形态）
- **标识/坐标/频域资源类**（不作为 Y 轴默认指标提取）：
  - `TIME_COORD`（时间/帧/时隙/符号）
  - `IDENTITY`（小区、CRNTI、天线数）
  - `FREQ_RESOURCE`（BWP、RB 起始/长度、resourceId）
  - `SERVING_STATE`（`compFlag` 等）

---

## 4. 不可违背的 4 条红线

1. **严禁覆盖 `source: HUMAN` 哨兵或人工口径**
   - 字典中标记 `source: HUMAN` 的哨兵（例如 `taValue=32767`、`usrRsrp=-32768`）拥有最高优先级。
   - Code Agent 若在源码中发现不同定义，只能新增补充说明或提交冲突报告，**绝对禁止修改或删除已有 `source: HUMAN` 条目**（系统 `apply_field_catalog_patch` 会在代码层硬拦截）。
2. **稀疏最大规格数组规则（`array_families`）**
   - CSV 表头默认按基带硬件最大规格展开（如 `isRsrp[0..255]` 共 256 列），实际导出时仅有效通道有值（如 64T64R 仅 `[0..63]` 有数据，`[64..255]` 为 `NULL`）。
   - 补全 `array_families` 时，必须声明合法 `dtype`（`uint8`/`uint16`/`uint32`/`int16`/`int32`/`float32`/`float64` 等）、`max_len`、`valid_len_ref`（如 `rxAntNum`）及 `data_level`（如 `antenna`/`beam`/`rb`/`pdp`）。
3. **易混淆无线概念必须显式备注**
   - 例：`ueLayerNum` 在 L1 SRS 跟踪中指的是**终端 SRS 能力流数**（有效集合 `{1, 2, 4, 8}`），**不是** L2 实际调度流数（L2 537 中的 `schedRank`），补充类似字段时务必在 `notes` 注明。
4. **准确填写 `aliases` 以支持自然语言问诊**
   - 工程高频简称（如 `TA`、`NI`、`DS`、`SINR`、`RSRP`）和中文俗称（如 `时间提前量`、`底噪`、`时延扩展`、`K因子`）必须写入 `aliases`；
   - 避免把过短且易与英文词冲突的通用词（如 `id`、`num`、`flag`、`status`）写成别名。

---

## 5. 标准补丁提交流程（推荐）

不要直接手工大段覆盖 `v1.yaml`，优先使用项目内置的受控沉淀接口（自动执行 `source: HUMAN` 冲突拦截与结构校验）：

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
      "unit": "ns",
      "scale": 16.276,
      "code_ref": "src/l1/srs/srs_meas.c:L418",
      "aliases": ["DS", "时延扩展", "最大时延"],
      "notes": "原始值单位为 1 Ts (1/61.44MHz ≈ 16.276 ns)"
    }
  }'
```

确认返回 `{"ok": true, ...}` 后，将 `"dry_run": false` 再次提交，系统会自动落盘并热刷新内存字典与检索索引。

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
        "unit": "dB",
        "scale": 0.1,
        "aliases": ["K因子", "莱斯K因子"],
        "code_ref": "src/l1/srs/srs_channel.c:L205",
    },
    actor="CODE_AGENT",
    dry_run=False,
)
assert res["ok"], res
```

---

## 6. 提交前强制自检

每次修改 `v1.yaml` 后，**必须**运行以下校验命令并确保 100% 通过：

```bash
srs-agent validate
pytest -v tests/test_v61_all_fixes.py tests/test_real_data_e2e.py
```

详细跨 Agent 协同案例（含 `CodeHandoffPayload` 交接单结构）请参阅：[docs/04_CODE_AGENT_COLLAB_AND_CASE.md](../../../docs/04_CODE_AGENT_COLLAB_AND_CASE.md)。
