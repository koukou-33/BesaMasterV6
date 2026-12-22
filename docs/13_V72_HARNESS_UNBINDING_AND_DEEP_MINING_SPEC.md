# BesaMaster 架构松绑、去特判与专家级自主深挖优化规格书（`v7.2` 演进基线 · 供研发制定开发计划）

- **当前代码基线**：`main` @ `c435f58`（`V-72`，`src/srs_agent/` 共约 65,078 行，离线 `pytest` 421/421、Holdout Mock 30/30）
- **核心诊断结论**：现有 **Layer 0 多物理粒度 DuckDB 视图、时间-空口精确标定、无损 ECharts 双通道、`v1.yaml` 动态消费管道与物理信号链本体** 属于高质量核心资产，**无需推倒重来**；当前限制系统上限的根源在于**上层脚手架（Harness / Synthesizer / Verifier / 宏算子）在多轮点状热修后演变成了“有轨电车铁轨”**，压制了模型面对未知与非标故障时的自主探索和因果叙事能力。
- **总体优化目标**：**保留坚实物理数据底座，将上层脚手架从“代答铁轨”退回“安全防撞护栏”**——用通用语义契约替代单题正则补丁，打通“查-思-写”同一大脑，释放异常驱动的自由 SQL 多步深挖能力，支持 `DEEP_DIVE` 推理模型双档路由，并以“专家人工先行补核心 + 投产前 CodeAgent 批量刷长尾”双阶段点亮 4,186 列基带字典燃料。

> [!IMPORTANT]
> **研发执行总原则（先立规矩再动刀）**：严禁再针对单一测试题面在 `agent/`、`verifier.py`、`tools/` 中新增关键词特判或删数正则；每一项改造必须沉淀为**通用数据结构、视图契约或物理不变量**，并在保持存量 421 项单测与 30 道 Holdout 零退化的前提下实现上层代码净瘦身。

---

## 一、演进前后架构控制流对比

```mermaid
flowchart LR
    subgraph Before["现状 (V-72 铁轨式重脚手架)"]
        B1["Investigator 查数\n(百行禁令 + 2步有图即催收口)"] --> B2["巨型宏算子包办分支\n(自由 SQL 空间被挤压)"]
        B2 --> B3["扁平 summary_points\n+ 140行无序 claim_table"]
        B3 --> B4["Synthesizer 二次 LLM 猜重点\n(+ OM01/BT01/弱场 等单题删改正则)"]
        B4 --> B5["Verifier 全文逐字抠阿拉伯数字\n(高频触发返修或退化为机械表)"]
    end

    subgraph After["目标 (护栏式真 CodeAgent 架构)"]
        A1["精简方法论大脑 + 双档模型路由 + v1.yaml\n(无异常快收口 / 有异常自由 SQL 追击)"] --> A2["快探针仅做初筛雷达\n+ v_focus_cohort 跨步/跨轮样本继承"]
        A2 --> A3["查-思-写一体输出结构化因果链\n(现象 -> 实证链 -> 已排除项 -> 观测边界)"]
        A3 --> A4["靶向 Verifier 仅核验核心度量真值与越界红线\n(过审直出，单句微修永不整篇退化机械表)"]
    end
```

---

## 二、六大优化方向与 17 项详细优化清单（`OPT-01 ~ OPT-17`）

### 方向一：脚手架“去考题特判化”——将后置打地鼠正则退回通用数据契约层

#### `OPT-01`：清理合成器中的单题硬编码删改补丁，下沉为查询回执与算子入口通用契约
- **现状痛点与代码定位**：
  - [`synthesizer.py`](../src/srs_agent/agent/synthesizer.py)（第 3497–3843 行）串行堆叠了专门面向单道评测题的后置篡改函数：`_collect_om01_excluded_crntis`（为 `OM-01` 扫门槛并塞黑名单）、`_filter_unrequested_bimodal_power_median`（为 `BT-01` 从账本删掉合法计算的 `rf_p50` 并塞黑名单）、`_extract_bt10_forbidden_coord_cols`（为 `BT-10` 做末端字符串抹除）。
  - 把合法统计值（如中位数或低样本切片）强行塞入 `ForbiddenTaintedValues` 伪装成“硬件哨兵脏值”，在开放实网问法下极易误杀正常多维统计报告。
- **具体优化方案**：
  1. **算子入口物理净源（替代 `BT-10` 末端擦字）**：在 `co_moving_causal_scan`、`decision_stump_scan`、`scan_t0_switches_and_comutations` 候选列入口统一调用 [`catalog.is_non_physical_field()`](../src/srs_agent/knowledge/catalog.py) 与系统坐标白名单，从源头物理剔除 `radio_slot`、`record_id`、`ts_epoch_ms`、`sounding_round_id`，移除合成器末端文本替换补丁；
  2. **查询过滤自描述（替代 `OM-01` 后置重扫）**：由 SQL AST / Auto-Claim 直接提取查询自身的 `HAVING / WHERE / LIMIT` 作用域标签，满足过滤条件的返回集天然入账，禁止合成器二次用正则猜测问句门槛去篡改 `queried_entities` 与污染黑名单；
  3. **`ForbiddenTaintedValues` 严格回归物理本义（替代 `BT-01` 伪黑名单）**：黑名单**仅允许**收录两类真物理错误——① 未过滤硬件极值哨兵（`65535/32767/-32768`）产出的污染统计值；② 对绝对 `dBm` 功率列违规执行算术 `AVG()` 的错误值。纯均值问句的展示聚焦由结构化结论主干控制，不再将合法 `P50` 打成“污染黑名单”。
- **优化目的**：消除后置规则对新问法的连锁误伤，使 [`synthesizer.py`](../src/srs_agent/agent/synthesizer.py) 回归纯净职责（目标削减该文件 `30%+` 特判代码）。

#### `OPT-02`：用通用“跨层对齐视图 + 指标总体/子集作用域标签”替代“弱场 `preSinr` 删 L2 正则”
- **现状痛点与代码定位**：
  - [`critic_gate.py`](../src/srs_agent/agent/critic_gate.py)（第 1521–1570 行）与 [`synthesizer.py`](../src/srs_agent/agent/synthesizer.py)（第 3577–3798 行）使用 `_WEAK_FIELD_SUBSET_QUERY_RE` 硬匹配 `“弱场 / preSinr < X”` 来删光未 `JOIN` 的 L2 537 指标。一旦工程师换成问“远点 `taValue > 50`”、“弱覆盖 `usrRsrp < -105`”或“高干扰 `srsUeNiDb > -100`”下的 L2 吞吐/误码，该正则完全失效。
- **具体优化方案**：
  1. **为 `ClaimableMetric` 增加通用作用域元数据 `population_scope`**：自动由 SQL AST 标记该指标是 `FULL_MOUNT`（全量未切片）还是 `SUBSET_FILTERED`（携带业务列 `WHERE` 过滤，记录过滤涉及的源层 `l1_only / l2_only / cross_layer_joined`）；
  2. **通用跨层子集一致性规则**：在 `Critic Gate` 中用一条与字段名无关的通用规则替换 `_WEAK_FIELD_SUBSET_QUERY_RE`——*当用户问句要求特定条件子集对比，而某层指标产自 `FULL_MOUNT`（未经过 `v_segment_window` 或 `v_focus_cohort` 跨层对齐过滤）时，引导通过 `v_segment_window` 补查跨层对齐子集，或显式标注该层未携带对应切分键*。
- **优化目的**：从“只会防 `preSinr` 一道题”升级为**任意 L1/L2 字段跨层条件切片均能自动对齐或诚实定界**，且能借助 `v_segment_window` 真正算出跨层子集表现。

#### `OPT-03`：将全局小样本强锁 `REFUTED` 收敛为“被指控目标分组精准绑定核验”
- **现状痛点与代码定位**：
  - [`critic_gate.py`](../src/srs_agent/agent/critic_gate.py)（第 943–964 行）与 [`verifier.py`](../src/srs_agent/verifier.py) 在问句含“严重缺陷/最差”时扫描**整个注册表**，只要任意旁支 Claim 出现 `0 < sample_size < 10` 就强锁 `REFUTED`。真机大样本（如主故障组 `N=3,000`）若顺带查出某边缘组 `N=4`，会被错误翻案。
- **具体优化方案**：
  - 将小样本反过度归因检查严格绑定到 **`PremiseVerdict.verified_claim_id`（即支撑或反驳用户缺陷预设的那个目标分组主指标）**：仅当**目标最差/异常分组自身**的有效样本量 `N < 10` 时，才触发小样本证伪（`REFUTED`）；旁支非目标分组的小样本仅生成常规风险提示，绝不篡改主结论方向。
- **优化目的**：保留 `BT-09` 统计严谨性的同时，100% 消除真机大样本故障被旁支小样本误判为“无缺陷”的生产风险。

---

### 方向二：打通“查-思-写”一体因果大脑 & `Verifier 3.0` 靶向减负

#### `OPT-04`：升级 `propose_conclusion` 为结构化因果链直出（消除 Investigator ↔ Synthesizer 裂脑）
- **现状痛点与代码定位**：
  - [`investigator.py`](../src/srs_agent/agent/investigator.py)（第 265–356 行）查完数据后只向后传递几条扁平 `summary_points`；[`synthesizer.py`](../src/srs_agent/agent/synthesizer.py)（第 3907–3960 行）再启动一个完全没见过排查过程的 LLM，从最多 140 条扁平 `claim_table` 中重新拼报告，导致因果推演链断裂、报告呈流水账化，且白白多花 1~2 次大负载 LLM 调用。
- **具体优化方案**：
  1. 扩展 `propose_conclusion` 结构，让拥有完整多步排查记忆的 **Investigator** 直接输出结构化因果诊断骨架 + 报告正文草稿：
     - `phenomenon_and_scope`：锁定的异常现象、时间窗/样本集与核心定量指标；
     - `causal_chain_steps`：按信号链顺序列出已实证的逐级传导关系（如 `537 dlMcs 掉坑` ← `Rank=3 下流 [2..3] BFGain 塌陷` ← `resourceId=2,3 RSRP 跌落 37.5 dB`）；
     - `eliminated_hypotheses`：已定量排除的因素（如主动配置开关 `0` 翻转、底噪 `NI` 平稳、带宽未变排除 PSD 跳变）；
     - `companion_leads_and_boundary`：表内伴随跳变指标佐证与当前挂载表观测终点；
     - `draft_report_markdown` & `draft_chat_summary`：一气呵成的中文诊断报告与精简摘要。
  2. **零冗余合成快路径（1-Pass Direct Finalize）**：`Critic Gate` 通过后，直接用 `Verifier` 校验 Investigator 提交的 `draft_report_markdown`；**校验通过即 `0` 次额外 LLM 调用直出终稿**，仅在格式缺失或触发靶向微修时才调用轻量修复。
  3. **图拓扑与职责边界铁律（防“多节点分写子报告 + 二次 LLM 整合”误区）**：
     - **保持现有 LangGraph 5 节点环图拓扑与连线 100% 不变**，**严禁**改成“每个工具执行步/节点各写一份自然语言子报告、最后再用一个整合 LLM 节点拼合”的 Map-Reduce 模式（无线排障是前后推翻/递进的剥洋葱链，分步写小报告会把已被后步排除的中间猜测固化成文本，并在二次转述中重蹈裂脑、时延翻倍与数字抄写幻觉覆辙）；
     - 5 节点重构分工对照：

       | 图节点（拓扑不变） | `V-72` 现状（查写分离） | `OPT-04` 改造后（谁查数据谁写报告） |
       | :--- | :--- | :--- |
       | `1. v70_intake` | 加载工作记忆、构建简报、分流快捷通道 | **不变** |
       | `2. v70_investigator` *(唯一查数大脑)* | 多步循环查数，收口仅交几条扁平 `summary_points` | 基于完整排查记忆在 `propose_conclusion` **直接一气呵成产出结构化因果骨架 + `draft_report_markdown` 终稿草稿** |
       | `3. v70_tool_executor` *(确定性沙箱)* | 跑 SQL/探针/画图，提取 `ClaimableMetric` 与 `ArtifactRef` | **不变**（**绝不写自然语言分报告**，仅向 `Investigator` 返回结构化数据回执与真值账本） |
       | `4. v70_critic_gate` *(反偏差门禁)* | 校验 `INV-1~7`，缺证据打回 `Investigator` | **不变**（打回补查后由 `Investigator` 同步刷新草稿） |
       | `5. v70_synthesizer` *(退化为终审装订器)* | 每次必调 1~2 轮 LLM 对着 140 条扁平账本重写整篇报告 | **主路径 `0` 次 LLM 调用**：跑靶向 `Verifier` 核验草稿 → 装订图表/溯源条/落盘直出；仅保留两类旁路兜底（① `route_after_v70_intake` 跳过 `Investigator` 的一键 5 步看板/散点回查等确定性快捷通道；② `Verifier` 命中单句微修或硬熔断未产出草稿时的兜底生成） |
- **优化目的**：① 让最终报告真正具备无线专家“剥洋葱式”的因果严密感；② 单轮减少 `1~2` 次 LLM 调用，实网端到端耗时降低 **`25% ~ 35%`**。

#### `OPT-05`：重构 `Verifier 3.0` 为“核心度量断言靶向核验”，停止对普通自然语言抠数字与整篇降级
- **现状痛点与代码定位**：
  - [`verifier.py`](../src/srs_agent/verifier.py)（2,785 行）对全文所有阿拉伯数字做穷举式正则匹配，逼迫 `_V3_SAFE_PROTOCOL_PATTERNS` 不断打补丁豁免 `10 ms 无线帧`、`14 个符号`、`95% CI` 等正常表述；且一旦微修未完全消除某个边缘数字，整篇深度分析就会跌落为冷冰冰的 5 列机械保底表。
- **具体优化方案**：
  1. **聚焦四类高危真值核验（严守 0% 业务幻觉）**：
     - **红线 A（黑名单脏值）**：100% 拦截未清洗硬件哨兵污染值与裸算术 dBm 均值；
     - **红线 B（带物理统计量纲与业务计数断言的数值及方向）**：凡紧邻无线测量单位（`dBm / dB / % / pp / Mbps / Byte/RB / Ts / us / ms / σ / 倍`）或明确业务样本/翻转计数谓语的数值，必须在 `ActiveStatLedger`（含同列派生差值）中对齐且增减极性一致；
     - **红线 C（核心实体 ID 真实性）**：正文与表格中引用的 `crnti`、`cell_key` 必须真实存在于 `QueriedEntityWhitelist` 或用户原问句中；
     - **红线 D（`InBoundaryGuard` 默认不越界）**：默认模式下严禁对未挂载层或表外硬件下无据定论。
  2. **解除无害自然语言数字枷锁**：不带业务测量单位的段落序号、3GPP 帧结构背景解释、由合法起止墙钟自然推算的窗口跨度说明（如 `01:33:48 至 01:33:56（共 9 秒窗口）`）不再判为幻觉违例；
  3. **单句手术刀降级替代整篇跌落保底表**：若 1 次轻量微修后仍有极个别句子含未锚定统计数，仅对该违规单句做确定性数值对齐或移除（附上核验指标表作补充），**100% 保留其余已过审的因果分析段落**，仅在 LLM 完全离线或空响应时才启用纯表格保底。
- **优化目的**：将实网 `Verify-Repair` 返工率压降至 **`< 5%`**，彻底释放自然语言推演表达力，消灭“因 1 个小数字把整篇专家分析砸成机械表”的体验断崖。

---

### 方向三：解开探索紧箍咒——从“宏算子两步催交卷”升级为“初筛雷达 + 自由 SQL 追击 + 双档推理模型”

#### `OPT-06`：移除 `inv_steps >= 2 and has_chart_now` 早收口紧箍咒，建立“未解异常驱动”的弹性探索节奏
- **现状痛点与代码定位**：
  - [`harness_nodes.py`](../src/srs_agent/agent/harness_nodes.py)（第 4436–4440 行）写死了 `if inv_steps_now >= 2 and has_chart_now: return "...请立即调用 propose_conclusion 收口，切勿继续发送冗余 SQL 消耗步数！"`。由于 `anchor_anomaly_window` 在第 1 步就会自动产出一张图，模型在第 2 步刚结束就收到“切勿继续发 SQL”的强警告，直接扼杀了第 3~6 步针对异常细节的自主 SQL 深挖。
- **具体优化方案**：
  1. **删除 `inv_steps_now >= 2 and has_chart_now` 的硬催促分支**；
  2. **按“现象复杂度与未解线索”分级引导**：
     - **快速通道（1~2 步收口）**：平稳无突变（`NO_SIGNIFICANT_MUTATION`）、单一全局统计盘点或标准看家套图已完整覆盖全部子问时，提示直接收口；
     - **深挖通道（允许充分使用 3~7 步）**：当探针或 SQL 暴露出子实体分裂、局部用户/局部 RB 异常、残余未解释 OFF 比例、或伴随跳变列需进一步交叉验证时，尾注改为**正向引导**：*“若当前异常尚有未验证的细分子维（如特定用户/RB段/参数耦合），可继续调用 `discover_workspace` / `run_sql` 定向追查（剩余可用轮次: N）。”* 仅在 `remaining_inv_rounds <= 1` 时注入软着陆收口提示。
- **优化目的**：做到**“简单问题不啰嗦（5~8s），复杂非标问题敢往深处挖（自主写 3~5 步递进 SQL 查清根因）”**。

#### `OPT-07`：明确“宏算子只做初筛雷达、自由 `run_sql` 做深度解剖”的职责边界
- **现状痛点与代码定位**：
  - [`causal_probes.py`](../src/srs_agent/tools/causal_probes.py)（4,214 行）与 [`stat_tools.py`](../src/srs_agent/tools/stat_tools.py)（4,971 行）不断膨胀，试图在算子内部穷举所有业务分支，反而弱化了模型组合使用 `discover_workspace + run_sql + emit_chart` 解构未知故障的能力。
- **具体优化方案**：
  1. **冻结宏算子边界**：`domain_workflow` 聚焦四大标准看家成套报告；`anchor / decompose / scan_t0` 聚焦 4,186 列向量化初筛（定时间窗、扫全表 Top 伴随列、验主动开关翻转）；
  2. **结构化输出“待自由 SQL 追击线索（`drilldown_candidates`）”**：当初筛雷达发现局部异常（例如仅部分 `crnti` 劣化、仅特定 `bwpId/ktcIdx/freqUserRbStart` 偏斜、或扫出高跳变伴随列 `colX`）时，在回执中返回结构化候选切片提示（不替模型下死结论），由 Investigator 自主编写针对性 `GROUP BY / JOIN` SQL 完成因果闭环并按需调用 `emit_chart` 绘制证据图。
- **优化目的**：控制算子代码膨胀，让系统面对**从未预设过的新型现网复合故障**时具备真正的自主假设检验能力。

#### `OPT-08`：静态 System Prompt 瘦身提纯 + `DEEP_DIVE` 档位正式支持推理模型（`deepseek-reasoner`）双档路由
- **已拍板决策**：**正式纳入支持**（日常 `STANDARD` 走高吞吐 `deepseek-chat`，`DEEP_DIVE` 深度疑难档位支持切换 `deepseek-reasoner`）。
- **现状痛点与代码定位**：
  - [`investigator.py`](../src/srs_agent/agent/investigator.py)（第 380–490 行）静态 System Prompt 堆叠了大量已被底层代码自动兜底的防御性琐碎禁令，稀释了核心排障方法论的注意力权重；
  - 现有消息链路在**三处硬剥离了 `reasoning_content`**：① [`LLMMessageResponse`](../src/srs_agent/llm/client.py)（第 34–41 行）未采集该字段；② [`investigator.py::run_investigator_step`](../src/srs_agent/agent/investigator.py)（第 1565–1582 行）追加 `assistant_msg` 时显式丢弃 `reasoning_content`；③ [`client.py::_sanitize_messages_native`](../src/srs_agent/llm/client.py)（第 292–310 行）无差别剔除所有消息的 `reasoning_content`。若直接将 `model` 配为 `deepseek-reasoner` 调原生 Tools，第 2 步工具回传会立即触发 DeepSeek API **HTTP 400**（`Missing reasoning_content field in the assistant message`），并被 `_is_unsupported_tools_http_error`（第 205–208 行）误判为“不支持原生工具”而错误降级为 `json_codeact`。
- **具体优化方案**：
  1. **静态 Prompt 提纯（目标瘦身 40%，保持字节锁死命中 KV Cache）**：移除已由 SQL AST / 视图层硬保障的重复文字警告与考题特例，提炼为清晰的**“六步无线专家因果定位法 + 多粒度视图选型表 + 四条不可妥协物理红线”**；
  2. **双档模型与独立超时配置（[`config.py`](../src/srs_agent/config.py)）**：新增 `llm_reasoning_model`（`SRS_LLM_REASONING_MODEL`，如 `deepseek-reasoner`，未配置时自动回退 `llm_model`）与 `llm_reasoning_timeout_s: float = 120.0`（`SRS_LLM_REASONING_TIMEOUT_S`，避免思维链长输出撞上默认 `60s` 超时）；仅在 `effort_tier == "DEEP_DIVE"` 时将 Node 2 `Investigator`（及可选 Layer B `Skeptic`）路由至推理模型，轻量修复与 `STANDARD` 档保持 `deepseek-chat`；
  3. **`deepseek-reasoner` 轮内 `reasoning_content` 保活与轮末瘦身契约（研发必守防坑点）**：
     - 在 `LLMMessageResponse` 补齐 `reasoning_content: str | None = None`，并在 `investigator.py` 同一用户轮次的多步工具循环内将其保留在含 `tool_calls` 的 `assistant` 消息上；
     - 改造 `_sanitize_messages_native`：以消息列表中**最后一条 `role == "user"` 消息**（含首轮用户提问或 `Critic Gate` 回环整改注入的新 `user` 消息）为分界线——**分界线之后的本子轮 `assistant(tool_calls)` 消息原样保留 `reasoning_content`**，**分界线之前的历史子轮消息自动剥离 `reasoning_content`**；同时对推理模型请求自动省略不支持的 `temperature` 等采样参数；
     - 在本轮收口落盘（`_trim_v70_checkpoint_messages`）时统一剥离全部 `reasoning_content`，确保 `langgraph_checkpoints.sqlite` 零体积膨胀。
- **优化目的**：大幅减少日常模式下非推理模型在长禁令下的机械僵化，同时真正打通 `deepseek-reasoner` 原生多步工具调用协议，为疑难复合故障提供高上限自主推理引擎。

---

### 方向四：跨步与跨轮“动态样本子集视图（`v_focus_cohort`）”与结构化假设账本

#### `OPT-09`：新增会话级零拷贝动态焦点子集视图 `v_focus_cohort`
- **现状痛点与代码定位**：
  - 当前 `FocusState 2.5`（[`memory.py`](../src/srs_agent/agent/memory.py)）仅能跨轮继承连续时间窗 `ContrastAnchor`。当多轮排障按**非时间窗条件**逐步收窄目标群（如 T1 锁定“高 Rank 高 BLER 的 3 个异常用户与特定时隙” → T2 想跨层看这批异常样本的 L1 各流 `bfgain` → T3 在这批样本中排除某干扰符号再看残余问题）时，每轮重建 `:memory:` DuckDB 都会丢失精确样本集定义，模型手写重拼条件极易前后口径漂移。
- **具体优化方案**：
  1. 在 `InvestigationPlan` 中新增声明式子集配方 `active_cohort_recipe`（包含 `{base_view, where_sql, anchor_window?, key_grain, label}`，写入前经 `safe_sql` 只读 AST 校验）；
  2. 在 [`duckdb_session.py::open_session_duckdb`](../src/srs_agent/data/duckdb_session.py) 中，自动将该配方挂载为 `:memory:` 临时视图 **`v_focus_cohort`**（若同时挂载 L1+L2，同步提供跨层对齐子集视图 `v_focus_segment_window`），并在 `Workspace Brief` 中显式展示当前焦点子集定义与命中样本数；
  3. 支持模型在深挖过程中主动缩窄 `cohort`，并在正交话题切换时随历史计划一并无损归档与回切重激活。
- **优化目的**：补齐多步/多轮交互最关键的“数据状态接力棒”，保证跨轮跨层深挖在任意复杂切片条件下 **100% 样本口径零漂移**。

#### `OPT-10`：将跨轮文本摘要升级为结构化“假设演进账本（`HypothesisLedger`）”
- **现状痛点与代码定位**：
  - [`harness_nodes.py`](../src/srs_agent/agent/harness_nodes.py)（第 5497–5503 行）每轮结束仅截取 220 字 `chat_summary` 拼进 `key_conclusions`，多轮会诊到第 3~5 轮时容易遗忘前序已排除的分支或重复跑相同查询。
- **具体优化方案**：
  - 与 `OPT-04` 对齐，每轮收口自动向工作记忆写入结构化三元组：
    1. `confirmed_chain`（前序轮次已实证的层级结论与锚定数值）；
    2. `ruled_out_branches`（前序轮次已定量证伪的方向，明确提示后续轮次无需重查）；
    3. `open_questions`（当前尚未闭环、待下一轮继续下钻的表内线索）。
- **优化目的**：让分段多轮交互真正像两位无线专家对着同一张排查白板连续推演，不重查、不翻案、步步深入。

---

### 方向五：4,186 列基带源码字典（`v1.yaml`）双阶段补全与人工权威字段写保护

#### `OPT-11`：双阶段字典演进（专家人工先行补齐 + 投产前 CodeAgent 批量灌装）与 `VERIFIED` 字段级防覆盖锁
- **已拍板决策**：**研发期先由专家人工补充高频关键字段（记为 `status: VERIFIED`），实际投产使用前再由外部基带源码 CodeAgent 批量补全长尾未映射列（记为 `status: CODE_VERIFIED`）**。
- **现状痛点与代码隐患定位**：
  1. [`l1_srs/v1.yaml`](../knowledge_assets/field_catalog/l1_srs/v1.yaml) 中 `91.1%`（469/515）的标量列与 `82.0%`（50/61）的数组族仍为 `UNMAPPED_FIELD (zh_name: TBD)`，其余 3,500+ 列未入典；
  2. **人工 `VERIFIED` 字段被后续 CodeAgent 覆盖的高危漏洞**：当前 [`crystallizer.py::apply_field_catalog_patch`](../src/srs_agent/knowledge/crystallizer.py)（第 88–148 行）**仅对 `sentinels` 内部的 `source == "HUMAN"` 做了保护**，第 146 行 `updated_field = {**existing, **effective_patch}` 允许 `actor="CODE_AGENT"` 直接覆盖顶层字段属性（甚至把专家手工修订的 `status: VERIFIED` 降级回 `CODE_VERIFIED`，或篡改人工确认的 `physical_role` / `data_level` / `scale` / `unit` / `zh_name`）！
- **具体优化方案**：
  1. **加固 `crystallizer.py` 字段级 `VERIFIED` 权威写保护（Phase 1 优先落地）**：
     - 当 `actor == "CODE_AGENT"` 且目标字段（或 `array_families` 条目）当前 `status == "VERIFIED"` 时，**严禁覆盖任何核心业务语义属性**（`status`、`physical_role`、`data_level`、`dtype`、`scale`、`offset`、`unit`、`zh_name` 及 `source: HUMAN` 哨兵）；仅允许在原字段 `code_ref` 为空时非破坏性补充 `code_ref`，若源码扫描存在量纲/角色分歧则输出到 `conflict_report` 供专家审阅，100% 保护前期人工补典成果；
  2. **前置开发 `srs-agent catalog-gap-report <csv_paths...> --emit-yaml-skeleton`（同时服务人工快填与 CodeAgent 批处理）**：
     - 扫描真实 4,186 列 CSV / Parquet，自动剔除全空列与恒定包装头，按非空率、非常数活跃度与 TLV 分段排序输出活跃 `UNMAPPED_FIELD` 缺口报告（附带 `min/max` 与 3 个真实非空样本值，一键生成符合 `validator.py` 规范的 YAML 填空模板，人工补齐无需手抄字段结构）；
  3. **分两阶段点亮核心与全量活跃列（均通过 `srs-agent validate` 强校验门禁）**：
     - **阶段 A（当前人工优先补齐，`status: VERIFIED`，`code_ref` 可选为 `null`）**：优先补齐高频排障关键列——如 `srsPeriod`（`physical_role: FREQ_RESOURCE`）、`periodicFlg`、`ueAntSwitch`、核心功控/BWP/RB 资源配置列及常用算法门限开关；
     - **阶段 B（投产前外部基带源码 CodeAgent 批量刷典，`status: CODE_VERIFIED`，强制要求非空 `code_ref`）**：消费 `catalog-gap-report` 任务单，按 **P0 资源控制参数 → P1 算法内部 `FEATURE_FLAG`/权值相干指标 → P2 前级 DAGC/MARP 射频前端诊断列** 分批刷满剩余活跃 `UNMAPPED_FIELD`。
- **优化目的**：既让专家当前手工补齐的每一条权威经验立即在全链路生效且**永不被后续自动化刷典冲掉**，又为投产前外部 CodeAgent 规模化刷满数百个活跃物理列铺平安全轨道。

#### `OPT-12`：伴随扫描对已核实列与未映射列执行“置信度双层隔离输出”
- **现状痛点与代码定位**：
  - 在投产前外部 CodeAgent 尚未 100% 覆盖全部长尾列期间，`scan_t0_switches_and_comutations` 扫出的伴随跳变列中仍会混有 `UNMAPPED_FIELD` 列。
- **具体优化方案**：
  - 在 `scan_t0` 回执与合成契约中，将伴随跳变显式拆分为：
    1. `verified_comutations`（`status in {VERIFIED, CODE_VERIFIED}`）：附带完整 `zh_name`、`notes`、`causal_role`，可直接用于物理机理归因佐证；
    2. `unmapped_raw_leads`（`status == UNMAPPED_FIELD`）：仅如实汇报“表内未映射原始列 `<col>` 在 $t_0$ 同步发生显著跳变（`before -> after`），当前字典未登记其物理定义，可供对照基带源码或优先补入 `v1.yaml`”，**严禁大模型根据英文缩写望文生义猜测其物理含义**。
- **优化目的**：在“先人工补核心、后 CodeAgent 刷全量”的演进过渡期内，兼顾 4,186 列全表异动零漏检与“未入典字段绝不瞎猜”的严谨边界。

---

### 方向六：工程模块化瘦身与“去过拟合”开放盲测门禁

#### `OPT-13`：超大核心文件职责解耦拆分（降低维护耦合与改一处坏三处风险）
- **现状痛点与代码定位**：
  - 单文件体量已远超安全维护阈值：`harness_nodes.py`（5,542 行）、`stat_tools.py`（4,971 行）、`chart_spec.py`（4,562 行）、`synthesizer.py`（4,235 行）、`causal_probes.py`（4,214 行）。
- **具体优化方案**（在清理完 `OPT-01~05` 特判冗余后顺势按子包模块化，保持对外导出接口兼容）：
  - 将 `synthesizer.py` 拆分为 `claim_collector.py`（账本收集与作用域标记）、`narrative_renderer.py`（因果报告与摘要渲染）、`fallback_table.py`（极端离线保底）；
  - 将 `causal_probes.py` 拆分为 `anchor_detector.py`、`window_decomposer.py`、`t0_comutation_scanner.py`；
  - 将 `harness_nodes.py` 中的 `v6.2` 兼容节点与当前主干独立分文件维护。
- **优化目的**：消除数千行巨型文件中的隐式状态耦合，提升后续迭代开发效率与可测试性。

#### `OPT-14`：建立“反考题特判”代码准入检查（Code Review & CI 架构守卫）
- **具体优化方案**：
  - 在研发合入规范与静态检查中明确：**严禁在 `src/srs_agent/` 生产代码中引入与特定评测用例 ID 或特定测试题面句式强绑定的数值抹除/强锁分支**；所有新增门禁规则必须具备跨指标泛化性（例如规则对 `preSinr` 成立，则对 `usrRsrp / taValue / srsUeNiDb` 同类角色必须自动同等成立）。
- **优化目的**：从工程制度上根治“面向考卷堆补丁”的路径依赖。

#### `OPT-15`：增设测试团队独立维护的“非标复合故障 × 无提示口语”黑盒泛化盲测集
- **现状痛点**：现有回归集题面与数据结构对研发完全透明，容易诱发局部调优过拟合。
- **具体优化方案**：
  - 保留现有 **421 项单测 + 30 单轮 + 7 多轮 + 30 Holdout** 作为自动化防退化底线；
  - 由测试团队基于真实外场日志（及构造的非标复合异常：如 `srsPeriod` 改参致高速权值老化、局部 RB 段窄带干扰、跨层距离拉远功控受限叠加多流回退、多轮 `v_focus_cohort` 渐进剥离）建立**研发不可见题面的黑盒盲测集**，重点考核：
    1. 换用全新口语问法时结论数值与定性的一致率（目标 `100%`）；
    2. 宏算子未预设的非标故障能否自主通过 `2~5` 步 `run_sql` 挖出真因（目标 `>= 85%`）；
    3. 报告因果链逻辑完整性与 `Verify-Repair` 首轮直通率（目标一次通过率 `>= 95%`，0 无故退化机械表）。
- **优化目的**：让验收标准真正对齐“现网未知问题识别准、无偏差、挖得深”的最终业务目标。

#### `OPT-16`：`CRNTI` 时空重叠度 `<2ms` 零 LLM 预画像与 UDT（单终端多 `crnti` 接力）vs CDT（多终端并发）双向交叉核验
- **现状痛点与代码定位**：
  1. **真 UDT（单用户拉网/路测）误拆与漏检开销**：单台物理终端在切换/RRC 重建时会分配多个新 `crnti`（例如含 6 个时间首尾相接的 `crnti`）。当前 [`redlines.py`](../src/srs_agent/agent/redlines.py) `ASSERTION_CLAUSE_RE` 未识别简写 `"这是一份udt"`，且 [`anchor_detector.py`](../src/srs_agent/tools/anchor_detector.py) 见多 `crnti` 即默认拆成 `per-crnti` 独立序列扫描——既多跑 6 遍冗余分组、漏检**恰好发生在切换换 `crnti` 交界处的 TA/RSRP 阶跃跳变**，又容易诱发 Investigator 多花 1~2 步重型 SQL 返工重串时间轴或误弹 HITL 反问“指哪一个 CRNTI”；
  2. **假 UDT / 真 CDT（工程师口误或贴错文件）盲目合并风险**：若外场实际传入的是 **CDT（小区级多用户同帧并发跟踪，如同一时刻近点 `TA=15` 与远点 `TA=160` 6 个不同手机同时在线）**，而用户口误描述为 `"这是一份udt，这个用户的ta怎么变化的"`，若只做纯文本阅读理解盲信合并，会把多用户并发 TA 揉成荒谬的毫秒级瞬移锯齿假突变。
- **具体优化方案（零额外串行 LLM 调用，“文本声明 × 数据拓扑”同脑交叉核验）**：
  1. **`v70_intake` `<2ms` `CRNTI` 时空并发拓扑预画像（`0-LLM`）**：
     - 在 `_snapshot_workspace_metadata` 中对 `distinct_crnti_cnt >= 2` 的挂载表顺手执行 1 条轻量聚合（统计各 `crnti` 的 `[min_ts, max_ts]` 区间重叠率 `crnti_time_overlap_ratio` 与同秒活跃并发数），客观判定三类数据拓扑并写入 `Workspace Brief`：
       - `SEQUENTIAL_HANDOFF_SINGLE_UE`：各 `crnti` 时间窗首尾相接、几乎不重叠（`overlap_ratio < 0.05`），符合单物理终端切换/重接入接力特征；
       - `CONCURRENT_MULTI_UE`：多 `crnti` 在同一时段/同帧高度并发重叠（`overlap_ratio >= 0.25` 或同秒多活跃 `crnti`），符合小区级 CDT 多终端并发特征；
       - `DOMINANT_UE_WITH_BACKGROUND`：1 条贯穿全时段的主 `crnti`（或接力链）伴随少量局部短驻留并发背景 `crnti`。
  2. **扩展 `UDT` 单终端前提词表与双向交叉响应规则**：
     - 在 `redlines.py` / `harness_nodes.py` 补齐 `UDT / 单用户拉网 / 单终端路测` 前提提取，并与数据拓扑交叉提示 `Investigator`：
       - **前提吻合（用户称 UDT/单用户 × 数据实测 `SEQUENTIAL_HANDOFF_SINGLE_UE`）**：简报确认单终端接力，`Investigator` 第 1 步直接启用全局连续时间轴串联口径（0 返工、0 误弹 HITL）；
       - **前提冲突（用户误称 UDT/“这个用户” × 数据实测 `CONCURRENT_MULTI_UE` 真 CDT）**：简报直接亮出 `[Premise Conflict Alert: K concurrent time-overlapping CRNTIs detected (CDT multi-UE pattern)]`——**严禁强行合并不同位置并发终端**！并发用户较少（如 `K <= 8`）时第 1 步直接按独立 `crnti` 分组呈现并触发 `PremiseVerdict = REFUTED`（首句置顶 `【前提纠偏：实测为多用户并发 CDT】`）；并发用户极多（`K > 8`）时第 1 步调用 `request_clarification` 请用户指定目标 `crnti` 或切换全小区分布。
  3. **探针与绘图新增单物理终端接力开关 `treat_crntis_as_single_ue: bool = False`**：
     - 在 `anchor_anomaly_window`、`decompose_window_contrast`、`domain_workflow(op="ta_causal" | "changepoint")` 与 `emit_chart` 支持 `treat_crntis_as_single_ue=True`：开启后不按 `crnti` 切碎序列，按全局 `ts_epoch_ms` 串联检测完整演进与**跨 `crnti` 切换边界跳变**，并在时序图上将 `crnti` 变更时刻标注为切换/重接入参考点。
- **优化目的**：无需增加前置串行阅读理解 LLM 节点（0 额外延迟税），同时一次性根治**“真 UDT 多 `crnti` 误拆返工/漏检切换跳变”**与**“真 CDT 误称 UDT 盲信合并造出假突变”**两大对偶难题。

#### `OPT-17`：基带“三级 × 四类”物理角色对齐、`bfgain` 非空重算行锚定与 `VALIDITY_STATE`（DTX 实测低值）前置门控隔离
- **现状痛点与基带物理根因**：
  1. **用户级/空间流级重算行在轮发视图中被旧值淹没**：基带在多端口/多频段轮发（如 `1T4R` 打出 4 条 `resource` 记录）时，**用户级滤波测量（`2c` 如滤波 `preSinr`）、空间四流测量（`2d` 如 `instBfSinrGain[0..3]`、`postSinrPerUe[0..3]`、`cheReliaRho[0..3]`）及重算状态只在凑齐全部端口触发重算的那一行更新，其余未重算行填无效值**。原先 [`duckdb_session.py`](../src/srs_agent/data/duckdb_session.py) 在 `v_l1_ue_sounding_round` 中用 `ARG_MIN(..., ts_epoch_ms)` 取首行或用 `rf_p50(preSinr)` 取 4 行中位数，若未更新行残留非空旧值会直接把唯一更新的新值当少数派抹掉；
  2. **资源级 Port DTX 实测底噪低值拉出假衰落极差**：当 `resourceDtxStatus = 1 (DTX)` 时，基带对同行资源级瞬时测量（`3c-ii` 如 `usrRsrp`、`preSinrUeCurr`）**填的是实测底噪低值而非固定哨兵**；原字典将 `resourceDtxStatus` 与 `codeUsrSpfFlag` 混在 `FEATURE_FLAG` 中，导致偶发 DTX 低值直接混入 `usrRsrp_round_dbm` 与 `usrRsrp_res_spread_db` 造出 `30+ dB` 假极差；
  3. **现网 `l1_srs/v1.yaml` 3 处高频核心列错配**：`preSinr` 误标为 `resource`（实为用户级滤波 `ue`）、`preSinrUeCurr` 误标为 `ue`（实为资源级瞬时 `resource`）、`postSinrPerUe` 仍为 `UNMAPPED_FIELD (zh_name: TBD)`。
- **具体优化方案**：
  1. **确立“三级（小区 `cell` / 用户 `ue+stream` / 资源 `resource+beam/antenna/rb`）× 四类（开关 / 参数 / 双态状态 / 四类测量）”统一角色规范**（详见 [`l1_srs/README.md` 2.2b 节](../knowledge_assets/field_catalog/l1_srs/README.md)），在 [`_concepts.yaml`](../knowledge_assets/field_catalog/_concepts.yaml) 与 [`signal_chain_ontology.yaml`](../knowledge_assets/field_catalog/signal_chain_ontology.yaml) 正式新增第 17 类物理角色 **`VALIDITY_STATE`（数据有效性与 DTX 前置门控状态）**；
  2. **基于“`bfgain` 非空”的用户级/空间流重算行精确锚定**：
     - 未凑齐重算行填充的无效值统一录入 `v1.yaml` `sentinels` 并在 `v_l1_srs_valid / v_l1_srs_resource` 自动掩码为 `NULL`；
     - `v_l1_ue_sounding_round` 对 `data_level in {ue, stream}` 的重算指标与状态，统一优先锚定 **`"instBfSinrGain[0]" IS NOT NULL`（即过滤无效值后 `bfgain` 有有效值）** 所在重算行（无 `instBfSinrGain` 列时优雅回退轮发末行 `ARG_MAX(..., ts_epoch_ms)`），彻底消除首行旧值与 `P50` 淹没滞后；
  3. **`VALIDITY_STATE`（`resourceDtxStatus` 等）前置门控分流 & 3 项字典纠偏**：
     - `v_l1_ue_sounding_round` 新增 `dtx_resource_cnt`，计算有效信道 `usrRsrp_round_dbm`、`usrRsrp_res_spread_db` 及瞬时 `preSinrUeCurr` 时默认对 `resourceDtxStatus = 1` 执行门控隔离（全轮皆 DTX 时保留全 DTX 标记），因果排查链路强制“先验 `VALIDITY_STATE`（DTX/有效态），再看瞬时测量低值”；
     - 在 `l1_srs/v1.yaml` 同步纠偏 `preSinr`（`data_level: ue` 滤波）、`preSinrUeCurr`（`data_level: resource` 瞬时）、`postSinrPerUe`（`status: VERIFIED, data_level: stream, physical_role: SINR`）与 `resourceDtxStatus`（`physical_role: VALIDITY_STATE`）。
- **优化目的**：让字典分类、轮发聚合视图与基带真实 C 控制块机制 100% 同构，根除“未重算行掺水滞后”与“Port DTX 实测低值误诊为空口深衰落”两大物理偏差。

---

## 三、建议研发排期优先级（三阶段平滑落地路线）

> [!TIP]
> 结合已拍板的两项决策（① **先人工补充关键 `v1.yaml` 字段、投产前再用 CodeAgent 批量刷典**；② **纳入 `DEEP_DIVE` 推理模型 `deepseek-reasoner` 支持**），建议研发按以下三个阶段制定开发计划，每阶段均可独立验证交付：

| 阶段 | 包含优化项 | 核心交付目标与量化验收线 |
| :--- | :--- | :--- |
| **Phase 1（P0 核心突破 + 人工补典底座）：<br>查思写单脑化 + Verifier 靶向减负 + 去单题正则 + `VERIFIED` 写保护** | `OPT-01`、`OPT-03`、`OPT-04`、`OPT-05`、`OPT-06`、`OPT-11a`（`VERIFIED` 写保护 + `catalog-gap-report` 骨架工具）、`OPT-12`、`OPT-14` | • 打通 Investigator 因果草稿直出，单轮减少 1~2 次 LLM 调用，P50 耗时下降 `25%+`；<br>• 清理 `OM-01/BT-01/BT-09/BT-10` 特判隐患与第 2 步硬催收口紧箍咒；`Verify-Repair` 返工率压至 `< 5%`，消灭非离线整篇跌落机械表；<br>• 落地 `crystallizer.py` 对手工 `VERIFIED` 字段的防覆盖硬锁与活跃列缺口导出工具，支撑专家同步手工补典及未映射列双层安全输出；存量 421 单测与 30 Holdout 全绿。 |
| **Phase 2 & 收口（P1 深度推理、跨轮接力与基带物理同构）：<br>`deepseek-reasoner` + `v_focus_cohort` + `UDT/CDT` + `OPT-17` 重算/DTX门控** | `OPT-02`、`OPT-07`、`OPT-08`、`OPT-09`、`OPT-10`、`OPT-13`、`OPT-16`、`OPT-17` | • 提纯静态 System Prompt，正式打通 `DEEP_DIVE` 档位 `deepseek-reasoner` 轮内 `reasoning_content` 内存侧通道保活与零落盘保证；<br>• 上线 `v_focus_cohort` 真实绑定校验子集视图、结构化 `HypothesisLedger`、通用跨层子集分析、`UDT vs CDT` `<2ms` 时空拓扑核验，以及 `bfgain` 非空重算行锚定与 `VALIDITY_STATE`（DTX 低值）门控隔离，全仓单文件 `<= 2,500L`。 |
| **Phase 3（投产前知识全量灌装 & 终验）：<br>外部基带 CodeAgent 批量刷典 + 开放黑盒盲测** | `OPT-11b`（投产前外部 CodeAgent 批量补全 `CODE_VERIFIED`）、`OPT-15` | • 投产前由外部基带源码 CodeAgent 按 [`l1_srs/README.md`](../knowledge_assets/field_catalog/l1_srs/README.md)“三级 × 四类”规范分批刷满剩余活跃 `UNMAPPED_FIELD`（零破坏已手工录入的 `VERIFIED` 字段）；<br>• 通过测试团队独立维护的“非标未知故障 × 可变口语 × `STANDARD`/`DEEP_DIVE` 双档”黑盒盲测签收。 |

---

## 四、重构架构合规与交付验收标准（如何确保重构结果 100% 符合设计预期）

> [!WARNING]
> **防“伪重构”总要求**：不能仅看“存量测试没挂”，因为存量测试即便保留老的硬编码特判也能全绿。验收必须同时通过**“代码静态去特判审计 + 运行时单脑遥测计数器 + 跨字段/跨轮泛化验证 + 研发不可见题面的黑盒盲测”**六道硬门禁（`Gate A ~ Gate F`），缺一不可签收。

| 验收门禁 | 检验的核心设计目标 | 具体核查手段（自动化脚本 / 遥测断言 / 盲测） | 硬性通过红线（Pass Criteria） |
| :--- | :--- | :--- | :--- |
| **Gate A：<br>静态去特判与净瘦身审计**<br>*(防暗留考题补丁)* | 确认单题打地鼠正则已被通用数据契约彻底替换，超大文件完成真解耦 | 1. AST / `rg` 静态扫描 `src/srs_agent/`；<br>2. 单测断言合法 `P50`、小样本切片值、未对齐全量值不进入 `forbidden_tainted_values`；<br>3. 统计核心文件行数与 `agent/ + verifier.py` 净代码量。 | • `_collect_om01_excluded_crntis`、`_filter_unrequested_bimodal_power_median`、`_extract_bt10_forbidden_coord_cols`、`_WEAK_FIELD_SUBSET_QUERY_RE` 及 `inv_steps_now >= 2 and has_chart_now` 硬催收口分支 **100% 清零**；<br>• `ForbiddenTaintedValues` 100% 仅含真物理哨兵污染值与裸算术 `AVG(dBm)`；<br>• 解耦后主干单文件上限 **`<= 2,500` 行**，上层控制与合成层实现代码净减重。 |
| **Gate B：<br>“查思写一体”单脑遥测与因果结构验收**<br>*(防隐式二次 LLM 重写与机械表退化)* | 确认 5 节点拓扑未变、真正由 `Investigator` 直出终稿且消除无故跌落保底表 | 1. 检查 `graph.py` 编译节点集；<br>2. 在 `turn_metrics` 拆分统计 `investigator_llm_calls` 与 `synthesizer_repair_llm_calls`；<br>3. 校验因果诊断报告四段骨架非空。 | • 维持 5 节点环图，**0 新增**分步子报告节点或二次整合 LLM 节点；<br>• `Investigator` 正常提交 `propose_conclusion` 时，末端合成节点首轮重写 LLM 调用次数 **`== 0`**；<br>• 实网 `Verify-Repair` 触发率 **`<= 5%`**（首轮直通率 **`>= 95%`**），非 LLM 离线/硬熔断下整篇退化 5 列机械保底表比例 **`== 0%`**；<br>• 同题集 `STANDARD` 档单轮平均少调 `>= 1` 次 LLM，端到端 P50 时延较 `V-72` 下降 **`>= 25%`**；<br>• 因果诊断报告 100% 完整包含 **现象范围 → 逐级实证链 → 已定量排除项 → 伴随线索与观测边界**。 |
| **Gate C：<br>弹性深挖、状态接力与 UDT/CDT 拓扑核验**<br>*(防浅尝辄止、口径漂移与盲信口误)* | 确认简单问题快收口、未知复杂问题敢写多步 SQL 追击、跨轮跨层样本零漂移、真假 UDT 精准分辨 | 1. 对比平稳单维题与非标多跳异常题的 `investigator_steps` 轨迹；<br>2. 跑 `>= 3` 轮非时间窗条件递进会话核对 `v_focus_cohort` 行数 `N`；<br>3. 用 4 类不同物理列测试跨层条件提问；<br>4. 跑 **真 UDT（6 段接力 `crnti`）** vs **真 CDT（6 并发 `crnti` 误称 UDT）** 对偶测试。 | • **双态节奏**：平稳无突变/单维盘点 **`<= 2` 步**收口；初筛仅露局部线索的非标复合异常自主执行 **`3 ~ 6` 步** `discover_workspace / run_sql` 锁定细分子维真因；<br>• **跨轮零漂移**：T2/T3 自动命中 `v_focus_cohort` / `v_focus_segment_window`，样本数 `N` 与过滤口径 **100% 一致**，`HypothesisLedger` 已排除分支后续轮次 **0 重复无效重查**；<br>• **跨层真泛化**：分别以 `preSinr < X`、`usrRsrp < Y`、`taValue > Z`、`srsUeNiDb > W` 跨层问 L2 指标，无需改代码 **4/4 一致**触发跨层对齐或诚实作用域定界；<br>• **UDT vs CDT 对偶核验**：真 UDT 一步串联检出跨 `crnti` 切换边界跳变（0 误拆/0 误反问）；真 CDT 误称 UDT 时 **0 强行合并伪锯齿**，100% 触发 `REFUTED` 前提纠偏并分 `crnti` 呈现（或大并发触发 HITL）。 |
| **Gate D：<br>`DEEP_DIVE` 推理模型协议验收**<br>*(防 HTTP 400 误降级与崩溃残留)* | 确认 `deepseek-reasoner` 原生多步 Tools 与 `Critic` 回环全链路跑通且崩溃零落盘 | 配置 `SRS_LLM_REASONING_MODEL=deepseek-reasoner` 实跑 `>= 3` 步工具调用、`Critic Gate` 打回补证及中途异常中断用例，检查 SQLite 检查点库。 | • 全程 `protocol_used == "native_tools"`（**0 次 HTTP 400、0 次误降级 `json_codeact`**）；<br>• 正常完结与中途异常中断（如 HTTP 402/取消）线程在 `langgraph_checkpoints.sqlite` 中 `reasoning_content` 残留字节数均严格 **`== 0`**。 |
| **Gate E：<br>双阶段字典保护、重算/DTX 门控与未映射边界**<br>*(防冲掉人工成果、防旧值/DTX 污染与防瞎猜)* | 确认手工 `VERIFIED` 绝对安全、`bfgain` 重算锚定与 `VALIDITY_STATE` DTX 门控精准生效、未入典列不臆测 | 1. 模拟 `actor="CODE_AGENT"` 向手工 `VERIFIED` 字段提交冲突补丁；<br>2. 构造 `1T4R` 仅第 4 行 `bfgain` 非空重算及单 `resourceId` `resourceDtxStatus=1` 填 `-122 dBm` 实测低值的数据集测 `v_l1_ue_sounding_round`；<br>3. 注入 `UNMAPPED_FIELD` $t_0$ 跳变测伴随归因。 | • 手工 `VERIFIED` 字段核心属性与 `HUMAN` 哨兵 **100% 零篡改**；`srs-agent validate`（含 17 类角色 `VALIDITY_STATE`）100% 通过；<br>• `1T4R` 轮发视图 100% 精确取 `bfgain` 非空重算行最新值（零滞后），`resourceDtxStatus=1` 的 `-122 dBm` 低值不污染非 DTX 有效信道极差且 `dtx_resource_cnt` 精确计量；<br>• 未映射跳变列 100% 归入 `unmapped_raw_leads`，正文对其英文缩写的物理含义猜测 **`0` 处**。 |
| **Gate F：<br>零幻觉底线回归 + 测试独立黑盒盲测**<br>*(防针对已知题面过拟合)* | 确认存量能力零退化，且真正具备现网未知复合故障识别与口语泛化能力 | 1. 全量自动化离线 + 在线存量门禁；<br>2. **由测试团队独立构造并执行研发事前不可见题面的黑盒盲测集**（含可变口语同源异问 + 宏算子未预设的非标复合故障）。 | • **存量底线 100% 全绿**：`pytest`（527+ 单测）PASS、`run_eval` 30/30、`eval-multiturn`（严格 msgpack）7/7（0 B stderr）、30 题 Holdout 实网**核心度量零幻觉率 `100%`** 且辛普森/前提纠偏零退化；<br>• **独立黑盒盲测签收线**：① 同一故障换 3 种无列名提示口语问法的核心结论与数值一致率 **`100%`**；② 宏算子未预设的非标复合故障自主 SQL 真因锁定率 **`>= 85%`**；③ 默认模式表外无据越界定论率 **`0%`**。 |

---

## 附录 A：基带“三级 × 四类”物理角色划分标准与人工补典速查卡

### A.1 基带“三级（小区/用户/资源）× 四类”角色速查与“SRS 轮发周期”典型裁定
完整 17 类 `physical_role` 与 10 类 `data_level` 对照表已写入 [`l1_srs/README.md` 2.2b 节](../knowledge_assets/field_catalog/l1_srs/README.md)：
- **1. 小区级（`data_level: cell`）**：开关 → `FEATURE_SWITCH`；门限/阈值参数 → `THRESHOLD`；有效/无效门控状态 → **`VALIDITY_STATE`**；
- **2. 用户级（`data_level: ue` 及空间流 `stream`，仅在凑齐端口重算行更新，其余行填无效值过滤，以 `bfgain` 非空判定重算有效行）**：开关/能力参数 → `FEATURE_SWITCH` / `LAYER_COUNT` / `TERMINAL_CAPABILITY`；特性生效状态 → `FEATURE_FLAG`；用户级滤波测量（如滤波 `preSinr`）→ `data_level: ue` + `SINR/SIGNAL_POWER/INTERFERENCE_NOISE`；空间四流测量（`instBfSinrGain`、`postSinrPerUe`、`cheReliaRho`）→ `data_level: stream` + `BF_GAIN/SINR/CHANNEL_DISPERSION`；
- **3. 资源级（`data_level: resource` 及数组子维 `beam/antenna/rb`）**：开关/资源参数（如 `srsPeriod`、RB 带宽、梳齿）→ `FEATURE_SWITCH` / `FREQ_RESOURCE`（**切勿将 `srsPeriod` 填为 `TIME_COORD`**，否则会被 `catalog.py` 当作时间戳从伴随参数扫描中剔除）；资源/Port 级 DTX 状态（如 `resourceDtxStatus`，DTX 时同行瞬时测量填实测低值）→ **`VALIDITY_STATE`**；站级/波束级/通道级测量 → `data_level: beam/antenna/rb`；资源级瞬时测量（如 `usrRsrp`、`srsUeNiDb`、瞬时 `preSinrUeCurr`）→ `data_level: resource`。

### A.2 专家人工补齐 [`l1_srs/v1.yaml`](../knowledge_assets/field_catalog/l1_srs/v1.yaml) 标准模板
手工修订某条 `UNMAPPED_FIELD` 时，保持原 `tlv_segment` 不变，按如下最小完备结构改写并运行 `srs-agent validate` 自检即可立即生效：

```yaml
  srsPeriod:
    status: VERIFIED              # 人工确认填 VERIFIED（允许 code_ref: null，且受最高优先级防覆盖锁保护）
    tlv_segment: tlv1             # 保持原字段所在 tlv_segment 不动
    dtype: uint16                 # int8/16/32/64 | uint8/16/32/64 | float32/64 | string | bool
    physical_role: FREQ_RESOURCE  # 17 类合法角色之一（见 l1_srs/README.md 2.2b & 2.4 节）
    data_level: resource          # cell | ue | resource | stream | antenna | beam | rb | pdp | record
    zh_name: SRS 轮发周期
    unit: slot                    # 真实物理单位（如 dBm / dB / slot / ms / flag / count / enum）
    scale: null                   # 若原始定点值需乘系数（如 0.01）则填浮点数；已为物理值填 1.0；离散参数可填 null
    notes: 资源级 SRS 探测轮发周期配置；周期过大时高速场景易导致下行赋形权值老化。
    code_ref: null
    sentinels:                    # 若有未重算/未配置无效占位值（如 65535），kind 仅限 UNMEASURABLE | INVALID_INIT | NOT_APPLICABLE
    - value: 65535
      kind: NOT_APPLICABLE
      source: HUMAN
      meaning: 未配置或当前行未更新占位
```

---

## 附录 B：`v7.2` Phase 2（`6d902ec`）收口 `V-76` 架构评审裁定与边界补丁

针对 `6d902ec` QA 验收与研发根因方案评审，锁定以下 **4 项设计裁定** 与 **2 项物理边界补丁**（与 `OPT-16` 一并作为 `V-76` 准入契约）：
1. **Direct Finalize 必填契约与单份滑动快照（议题 1）**：`propose_conclusion` 将 `draft_report_markdown` 与 `draft_chat_summary` 设为 `required` 并同步精炼版 Verifier 写作红线；全局 `active_claims_digest` **仅挂载于最新一步未折叠工具回执末尾**（历史折叠步自动剥离，全轮净增仅 ~300–400 tokens）；因果四段结构直接作为 `draft_report_markdown` 标准 `###` 章节以避免单次 JSON 双写长文截断（确保 `max_tokens >= 4096`）。
2. **`v_focus_cohort` 创建与缩窄策略（议题 2）**：`run_sql` 新增可选 `save_as_focus_cohort: bool = False`（显式优先）；无活跃 cohort 时的受控自动初始化仅限直连单一底表通过 `<1ms EXPLAIN` 真实绑定校验、且 `WHERE` 属实质业务子集收窄（排除单纯 `dataset_id / role_arm / schErrCode=0` 等全量基线过滤且命中行数 `< 80%` 底表行数）；后续**仅在显式查询 `v_focus_cohort` / `v_focus_segment_window`（或 `save_as_focus_cohort=True`）时才允许 `AND` 缩窄**。
3. **Authoritative Cohort Precedence 防误杀下钻边界（议题 3）**：仅当后序 SQL 与前序 SQL 属**同一分组排行维度的门槛收紧**（如均为全表 `GROUP BY crnti` 且后序补上 `HAVING COUNT(*) >= K` 或 Top-K `LIMIT`）时淘汰尾部未达标实体；若后序为 `WHERE crnti = X` **单实体定向下钻**，严禁淘汰前序概览中的其余合规实体及 `QueriedEntityWhitelist`；系统自动生成的 `boundaries` 小样本汇总统一采用匿名分组计数，禁止拼入被剔除实体的具体 `CRNTI` 编号。
4. **`per-AMBR` `O(D)` 批量 SQL 与 `exclude_defaults=True` 紧凑落盘（议题 4）**：批准 `191 -> ~13` 批量 SQL、`K > 10` 分层封顶 `1,500` Claims（`K <= 10` 无损）及 `registry.py` `ClaimableMetric` `exclude_defaults=True` 紧凑序列化。
5. **两项新增物理边界补丁**：
   - **双独立数据集挂载 L2 `radio_slot` 零拷贝周期校准**：除 `attach_l2_537_to_dataset` 入库校准外，在 `duckdb_session.py` 双源视图挂载层同步复用 `<1ms` 每小区中位数整数 SFN 周期偏移 $\hat{k}\cdot\text{cycle\_slots}$ 校准，确保“L1 与 L2 作为两个独立数据集分别导入再勾选挂载”时 `l1.radio_slot = l2.radio_slot` 同样 100% 对齐；
   - **Redline B 封堵 `lu == ""` 的两条合法放行线**：拦截无量纲列配强物理/比例单位（`% / dB / dBm / ms / Mbps / Ts`）的同时，单测锁死 ① 整数配通用离散量词（`个 / 条 / 行 / 次 / 用户 / 小区`）放行；② SQL 自定义比例派生列（别名含 `pct / percent / rate / ratio / share`）入账自动赋予 `%` 或 `ratio` 单位。

