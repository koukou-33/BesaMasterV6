# 11. BesaMaster v7.1 智能体架构与工程详细设计：分段因果深挖 × 多粒度确定性底座 × 双模边界门控 × Verifier 3.0

版本基线：**v7.1 架构与详设定稿（已同步对齐至 `V-63 ~ V-75` / `v7.2` Phase 1 & Phase 2 现网实现，见第 7 章演进与实现对齐记录及 [`docs/13`](./13_V72_HARNESS_UNBINDING_AND_DEEP_MINING_SPEC.md)）**  
运行环境约束：**本地 Windows 10/11 单进程极速运行（零 Docker、零文件锁、零宽表 OOM）** + **DeepSeek / 内网 OpenAI 兼容端点（KV Cache 静态前缀锁、`DEEP_DIVE` 双档 `deepseek-reasoner` 路由、单段响应 P50 ≤ 8~10s）** + **数据源聚焦 `L1 SRS + L2 537` 双源**  
配套测试与评测详设：[`docs/12_V71_CAUSAL_TEST_AND_EVAL_DESIGN.md`](./12_V71_CAUSAL_TEST_AND_EVAL_DESIGN.md)  
问题溯源与变更基线：[`docs/06_VERIFICATION_ISSUES_AND_CHANGELOG.md`](./06_VERIFICATION_ISSUES_AND_CHANGELOG.md)（`V-58 ~ V-75`）

---

## 第 0 章 演进背景、实网 8 大问题复盘与三大顶层架构红线

### 0.1 从 `v6.2` 到 `v7.0-Lean (1d2ee46)` 的两极失衡复盘

综合 `v6.2`（固定 Playbook 基线）与 `v7.0-Lean`（`9a1a10e` → `1d2ee46` SQL-First 重构基线）在实网 `deepseek-chat`、真实路测 UDT 数据及 30 题官方 Holdout 上的联合验证，暴露出 8 项独立且相互印证的架构级问题：

| 编号 | 问题域 | 实测现象与代码级根因（基于 `1d2ee46`） |
| :--- | :--- | :--- |
| **问题 1** | **架构两极失衡** | `v6.2` 将上层推理绑死在 9 套固定剧本（未见泛化题 `G2~G5` 通过率 `0/4`）；`v7.0` 放开 SQL 却切除了成熟波形分析与原生套图直出链路，导致 UDT 时序、SPF 生效率、时频干扰分布、SRS+537 联合四大看家场景全线退化（耗时从 `5~7s` 恶化至 `15~23s`，成套图表归零或残缺）。 |
| **问题 2** | **多物理粒度混算稀释与粗分桶** | `investigator.py:113,403` 提示词要求 `GROUP BY to keep rows <= 15`，诱导模型捏造毫无外场意义的 `30s 桶` / `tti_bucket 50~61` 拍扁毫秒级跳变；4 路 `resourceId` 中 `2,3` 停发暴跌 `-37.5 dB`（`-83 → -120.5 dBm`）被全局 `rf_dbm_mean` 稀释为 `-3.0 dB` 漏检；默认只看 `[0..1]` 流漏掉 `[2..3]` 流塌陷；`1T4R`（4 行/轮）与 `2T4R`（2 行/轮）按物理行计数导致权重失真 2~4 倍。 |
| **问题 3** | **无日期 `uwTime` 解析报错、同秒叠点与哨兵污染报告** | 原始 CSV `uwTime` 为无日期纯整秒 `'HH:MM:SS'`（`uwDate` 为斜杠 `'YYYY/MM/DD'`），模型手写 `CAST(uwTime AS TIMESTAMP)` / `STRPTIME` 频繁报类型转换错耗尽预算，且单按整秒 `uwTime` 会致同秒多帧叠点；未入白名单的长尾列残留 `65535` 哨兵（`BT-07`），首步未清洗污染均值 `5264.68` 未从证据池作废，与后续净值 `23.78` 一并混入终稿。 |
| **问题 4** | **50 行残图与领域套图损毁** | `render_chart.py:625-750` 的 `run_emit_chart` 复用仅供 LLM 预览的 `sample_rows[:50]`，双小区 96 点序列画完 `101_1`（48 点）后 `302_2` 仅剩 2 个点（丢失 96% 时间轴）；不支持 `instBfSinrGain[0..3]` 4 流同图；`stat_tools.py:3321` 包装层丢弃 `chart_arts` 并将 60+ 指标截断为 12 项，致 15 张跨层图与 2D 时频热力图丢失。 |
| **问题 5** | **缺乏宏观→微观深挖与 4 步烂尾** | `v70_max_steps_standard = 4` 硬上限叠加缺乏“锁定变点时间窗 → 子实体分裂拆解 → 4,186 列伴随跳变扫描”的高维探针，模型靠盲猜列名写平铺 SQL，刚摸清表象即撞上步数上限掉入 `_synthesize_fallback_proposal` 强制收口（`BT-03/06/09`、`OM-03/15/20`）。 |
| **问题 6** | **基带字段与 5G 机理脱节及二选一陷阱** | `_concepts.yaml` 仅 6 条零散提示，4,186 列私有基带字段未区分“主动配置开关”与“门限触发被动运行态”，更缺乏跨维物理一致性不变量；面对*“RSRP 变化是开关变化还是外界环境影响？”*（实为两路 Resource 独立掉底、开关 0 翻转、底噪平稳），`v6.2` 与 `v7.0` 均顺着错误选项硬选“外界环境”。 |
| **问题 7** | **`{{claim:cX}}` 枷锁致 100% 返工与删真值** | `1d2ee46` 实网 30 题 Holdout **30/30（100%）触发 `Verify-Repair` 重写**（单轮平均 `6.77` 次 LLM 调用）；`drilldown_and_sql.py:31-43` 跳过 `crnti` 注册 Claim，叠加 `synthesizer.py:2082` 要求删掉无 Claim 裸数字，导致真实查出的 Top-3 `crnti`（`10001..10003`）与切换时刻 `01:30:45` 被全删，核验失败后更把英文 SQL `purpose` 原样吐入 `chat_summary`。 |
| **问题 8** | **单源边界与多轮焦点记忆断链** | 纯 L2 537 单源下观测边界不清；A/B 对比第 2 轮口语追问*“这种情况下能直接定性开启特性导致负收益吗？”*偶发漏掉对比组；连续 3 轮围绕同一突变事件追问时丢失前序已定位的异常时间窗与焦点流/资源，退回全表全局均值重查。 |

---

### 0.2 `v7.1` 核心架构哲学与已拍板三大顶层红线

从无线专家真实排障视角审视，诊断并非“套死模板”或“漫无目的写 SQL”，而是沿着 **“现象识别定锚 $\rightarrow$ 同层直接机理拆解（如 537 速率下降归因至 Rank=3 不变下 MCS 掉坑） $\rightarrow$ 跨层流级实证（如第 3、4 流 `bfgain` 下降） $\rightarrow$ L1 上游信号/干扰/相干子维度溯源（如后两路 `resourceId` RSRP 下降或干扰抬升） $\rightarrow$ 变点 $t_0$ 参数/开关变化剥离 $\rightarrow$ 表内伴随指标全面提取与边界核证”** 的因果链条逐级收敛。

为此，`v7.1` 确立**“厚确定性无线底座 × 分段因果焦点大脑 × 双模边界门控 × 无感双账本真值核验”**架构，并严格锁定三大业务与设计红线：

1. **红线一：分段交互 · 可见数据挖到最深 · 看不到的绝不瞎猜**
   - 采用**分段交互接力**（每轮聚焦当前因果层与紧邻可证实层，保持单轮 `5~10s` 敏捷响应，通过结构化焦点状态机跨轮无缝接力，并基于表内真实未展开线索提供下一步深挖入口）；
   - 在当前已挂载的可见数据（`L1 SRS` / `L2 537`）内部**必须尽可能向深处挖透**，把子维度分裂（具体哪个小区、`crnti`、`resourceId`、第几流 `[0..3]`、哪个符号/RB）、变点参数翻转情况及 4,186 列中同步跳变的已有指标**全部如实提出来**；
   - **凡当前挂载数据看不到的层级或表外模块，严禁主动猜测或脑补定性故事**（例如仅挂载 `537` 时绝不主动猜 L1 第几流 `bfgain` 掉了；仅挂载 `SRS` 时绝不主动编造“终端没电”或“前级硬件损坏”故事）。
2. **红线二：数据源聚焦 `L1 SRS + L2 537` 双源（预留时间锚点扩展口）**
   - 当前版本严格聚焦已接入的 `l1_srs` 与 `l2_537` 两类数据源，不引入独立的前级 MARP 等第 3 类外部日志源；
   - 对 `l1_srs` 宽表内部已实际采集存在的全部物理列与前级接口列（如表内已有的 `Dagc`、分天线 `isRsrp`、相干性 `cheReliaRho` 等非空有效列）充分挖掘；底层统一时间锚点 `ContrastAnchor` 保持开放表接口以便未来平滑接入新源。
3. **红线三：默认严守数据边界 · 仅在用户主动设问时触发受控越界核证与双证伪**
   - **默认模式（`STRICT_OBSERVABLE_ONLY`）**：当用户进行开放式现象查询或常规深挖、未主动提出表外归因假设时，100% 严守表内实测事实边界，默认绝不越界推演；
   - **用户触发模式（`USER_TRIGGERED_HYPOTHESIS_AUDIT`）**：仅当用户问句显式提出越界场景或预设归因选项（如*“是不是开关变化还是外界环境影响？”*、*“会不会是环境变化或者基带前面的 MARP 恶化了？”*）时，才启用物理信号链一致性定律与表内已有伴随指标进行核证——**明确证伪与表内数据矛盾的预设（支持 `BOTH_REFUTED` 双证伪拒绝错误二选一），客观汇报表内已有指标的支持/排除证据，并对超出当前日志可观测边界的部分诚实声明“当前数据不含直接证据，不做定论”**。

---

## 第 1 章 `v7.1` 全景架构视图、数据/数图双通道流与分段对话流

### 1.1 系统四层解耦架构视图

```mermaid
flowchart TB
    subgraph L3["Layer 3: Verifier 3.0 无感双账本合成与核验层 (verifier.py / synthesizer.py)"]
        V_Gen["自然流畅中文直写合成器\n(彻底废除合成阶段 LLM 手写 {{claim:cX}} 占位符)"]
        V_Check["后台 <5ms 纯 Python 双账本静默对齐核验\n• ActiveStatLedger: 活跃统计真值 + 极性核验 + 拉黑 SUPERSEDED 脏均值\n• QueriedEntityWhitelist: 自动放行真实查出的 crnti / 时间戳 / SFN / 小区\n• BoundaryGuard: 默认模式拦截越界猜测词 + 物理禁绝英文 SQL purpose 兜底"]
        V_Gen --> V_Check
    end

    subgraph L2["Layer 2: 分段因果大脑、多轮焦点记忆与双模边界门控 (agent/)"]
        F_Mem["FocusState 2.5 结构化跨轮焦点寄存器\n• locked_arms (A/B 双臂常驻硬锁)\n• active_contrast_anchor (W_ref, W_anom, t0 双坐标窗)\n• active_sub_entities (cell / crnti / 异常 stream / 异常 resourceId)\n• verified_stage_ledger (前序分段已确认事实)"]
        B_Mode["BoundaryMode 双模越界门控 + signal_chain_ontology.yaml\n• 默认 STRICT_OBSERVABLE_ONLY (可见数据挖透，表外零猜测)\n• 触发 USER_TRIGGERED_HYPOTHESIS_AUDIT (物理一致性证伪 / BOTH_REFUTED 双证伪)"]
        I_Loop["弹性预算调查主脑 Investigator\n• 单段常规 2~4 步快进快出 / 复杂同轮深挖按进展信号弹性扩容至 7 步\n• 距上限前 1 步注入软着陆收口提示 (杜绝无预警撞墙烂尾)\n• 基于表内实测未展开异常线索生成分段交互芯片 next_mining_leads"]
        F_Mem & B_Mode --> I_Loop
    end

    subgraph L1["Layer 1: 可组合双模原语与数图双通道管道 (tools/)"]
        T_Suites["一等公民无损领域套图原语 (1 步直出套图 + 支持 where_sql 切片)\n• spf_audit_suite (生效饼图 + 5 条件漏斗柱状图)\n• tdd_cli_suite (底噪时序 + Slot×Sym×Ktc×RB 二维热力图)\n• joint_l1_l2_suite (按 AMBR 拉齐 15 张跨层全链路套图)\n• waveform_suite (多小区 / 4 流向量高保真联动波形)"]
        T_Probes["同锚点表内深挖探针 (<150ms DuckDB C++ 向量化)\n• anchor_anomaly_window (PELT/CUSUM 定变点 t0 与基线窗 W_ref)\n• decompose_window_contrast (L2 五因子恒等拆解 + L1 全流/全资源分裂矩阵)\n• scan_t0_switches_and_comutations (t0 参数/开关翻转审计 + 4186 列伴随跳变全提取)"]
        T_Atomic["受控自由原子探针\n• run_sql / compare_groups / audit_confounders / decision_stump_scan / array_channel_stats\n• emit_chart (直连 DuckDB 每序列独立 2000~4000 点保极值直出，支持多流 y_cols)"]
        C_Render["Channel A: DuckDB → ECharts 全量保极值渲染流 (零 50 行截断)"]
        C_Digest["Channel B: Tool → LLM 紧凑体制分段与极差认知摘要 (<400 Tokens)"]
        T_Suites & T_Probes & T_Atomic --> C_Render & C_Digest
    end

    subgraph L0["Layer 0: 确定性多物理粒度数据与卫生底座 (data/duckdb_session.py)"]
        D_Time["标准时间轴四元组 (后台连续对齐 · 报告原生整秒不拼假毫秒)\nts_epoch_ms(后台内部) · ts_rel_sec · wall_time_hms(HH:MM:SS) · radio_time_label"]
        D_Grain["多物理粒度防稀释视图家族\n• v_l1_ue_sounding_round (每轮发严格 1 行 + usrRsrp_res_spread_db 极差报警列)\n• v_l1_srs_resource (动态 [0..K-1] 全流 + bfgain_stream_spread_db 极差报警列)\n• v_l1_timefreq_ni (Slot×Sym×Ktc×RB) · v_l2_537_tti (L2 TTI 调度粒度)"]
        D_Clean["双层基带哨兵隔离 + 证据池 SUPERSEDED_TAINTED 作废\n字典白名单 + 入库长尾列定点极值(65535/32767/-32768/255)双峰断层自动掩码"]
    end

    L0 <--> L1
    C_Digest --> I_Loop
    I_Loop --> L1
    I_Loop --> L3
    C_Render ==>|"ArtifactRef 100% 透传"| Workbench["Web 工作台 ECharts 图表区"]
```

---

### 1.2 分段因果接力对话流视图（以“拉网下行速率下降”三段式深挖为例）

```mermaid
sequenceDiagram
    actor User as 无线工程师
    participant Mem as FocusState 2.5 & 边界门控
    participant Inv as Investigator 主脑
    participant Eng as 同锚点探针 & DuckDB 底座
    participant Ver as Verifier 3.0 (双账本核验)

    User->>Mem: Turn 1: "拉网测试途中下行速率下降，看看是什么原因"
    Mem->>Inv: BoundaryMode=STRICT_OBSERVABLE_ONLY (默认不越界)
    Inv->>Eng: 1. anchor_anomaly_window(dl_throughput) + decompose_window_contrast(537)
    Eng-->>Inv: 锁定 ContrastAnchor(01:33:52~01:34:18, SFN 198~832) + 吞吐波形图\n实测拆解: PRB与时隙密度未降，schRank=3 不变，单码字 dlMcs 24.1→13.4 (贡献91%跌幅)，Rank=3 误码率 34%
    Note over Inv: 若仅挂 537: 到此严守边界收口，零猜测 L1!\n若挂了 537+SRS: 给出 L2 实证结论，并基于已探测到的 L1 同窗跳变生成精准下钻芯片
    Inv->>Ver: 自然中文直写结论 + 分段下钻建议芯片
    Ver-->>User: 6~8s 返回无幻觉中文报告 + 吞吐/MCS/Rank 时序图 + 下钻芯片

    User->>Mem: Turn 2: "接着看那一段 L1 的 bfgain 和 rsrp 是怎么变的，有没有参数变化？"
    Mem->>Inv: 自动继承 ContrastAnchor(01:33:52~01:34:18, SFN 198~832) + 目标 crnti (零全表盲查)
    Inv->>Eng: 2. decompose_window_contrast(L1_streams_and_resources) + scan_t0_switches_and_comutations(t0)
    Eng-->>Inv: • 4流同图直出: instBfSinrGain[0..1] 稳在 8.2 dB，[2..3] 从 7.5→-1.2 dB\n• 分Resource拆解: resourceId=0,1 稳在 -83 dBm，resourceId=2,3 暴跌 -37.5 dB 至 -120.5 dBm；NI 稳在 -112 dBm\n• t0 参数审计: bwpId / freqUserRbNum / srsSpfSwitch 全部 0 翻转\n• 4186列伴随提取: portFreqRsrpUser[2..3]、cheReliaRho[2..3] 同步掉底，同小区其余用户正常
    Inv->>Ver: 自然中文完整呈现表内所有已实证异常与零翻转参数 (不主动编造表外故事)
    Ver-->>User: 7~10s 返回 4 流 BFGain 图 + 4 资源 RSRP 图 + 表内全量伴随指标清单

    User->>Mem: Turn 3: "这种现象是开关变化还是外界环境影响？或者会不会是前面的 MARP 恶化了？"
    Mem->>Inv: 检测到用户显式提出越界归因设问 → 切换 USER_TRIGGERED_HYPOTHESIS_AUDIT
    Inv->>Eng: 3. 核查表内横向佐证矩阵 (同小区多用户共现度 + 分接收天线 isRsrp + 多径/TA + 表内已有 Dagc 列)
    Eng-->>Inv: 实测: 开关 flips=0；resourceId=0,1 功率完好且 NI 平稳；同小区其他 crnti 正常；表内 Dagc 列无跳变；64 天线在 res 2,3 上一致跌至底噪
    Inv->>Ver: 执行物理一致性双证伪:\n1) 实测证伪“开关变化”(0翻转) 与“外界环境影响”(违背同频同刻多资源共传播定律)\n2) 客观汇报表内多用户正常、Dagc 无跳变等不支持基站小区级前级异常的已有证据\n3) 诚实声明定位终点为“单用户第 2,3 路 SRS 输入信号缺失”，前级/终端内部日志不在当前表内不做定论
    Ver-->>User: 返回严谨双证伪与表内佐证边界报告
```

---

## 第 2 章 Layer 0：确定性多物理粒度数据与卫生底座详设

### 2.1 标准时间坐标四元组一次性固化（后台连续对齐 · 报告原生整秒不拼假毫秒）

基带原始 `L1 SRS` 与 `L2 537` CSV 中，`uwTime` 为**无日期纯整秒字符串 `'HH:MM:SS'`**（`uwDate` 为斜杠日期 `'YYYY/MM/DD'`），秒内精度由空口帧/子帧/时隙（`frmNum / subFrmNum / slotId` 或 `tti`）承载。大模型直接手写 `CAST(uwTime AS TIMESTAMP)` 会因缺日期报错，而单按整秒 `uwTime` 排序/画图又会导致同一秒内数十条记录叠点。为此，在入库与连接挂载层（`data/duckdb_session.py`）建立**“后台内部连续数值轴 vs 对外原生整秒双坐标”**严格职责分离的 4 个标准列：

| 标准列名 | DuckDB 类型 | 计算与归一化语义 | 职责边界（后台内部 vs 报告对外） |
| :--- | :--- | :--- | :--- |
| **`ts_epoch_ms`** | `DOUBLE` | **仅限后台内部使用**：解析 `uwDate` + `uwTime`（兼容跨午夜 `+86400000ms` 展开；若个别外场路测导出 `uwTime` 已带 `.mmm` 则先提取真实毫秒）；同 `domain_id` 连续无线时钟域内优先以首帧墙钟锚点叠加单调解绕 `(radio_slot - domain_anchor_slot) * slot_ms` 展开（彻底消除上位机整秒落盘缓冲抖动在跨秒边界造成的时间戳倒挂；`radio_slot IS NULL` 时回退 `uwTime` + 行序微偏移） | **仅用于后台时序保序、窗口切分（`BETWEEN t1 AND t2`）、跨层 `ASOF JOIN` 与 ECharts 防同秒叠点展开，不在报告正文中拼出假 `.mmm` 毫秒** |
| **`ts_rel_sec`** | `DOUBLE` | `(ts_epoch_ms - min_dataset_ts_epoch_ms) / 1000.0`，起点归零的连续相对秒数 | 后台持续时长计算、前后半段均分、变化率计算 |
| **`wall_time_hms`** | `VARCHAR` | 规范化 8 字符整秒墙钟 `'HH:MM:SS'`（取 `SPLIT_PART(uwTime, '.', 1)` 并对单数字小时补零保字典序，如 `'01:33:52'`、`'10:11:21'`，**100% 忠实于原始 CSV 整秒墙钟，不拼 `.mmm`**） | **墙钟字符串区间过滤及报告/摘要中的标准时刻表达（确保工程师回查 CSV 原表 100% 精确命中）** |
| **`radio_time_label`** | `VARCHAR` | 原生整秒墙钟 + 空口帧/时隙（或 TTI）双坐标：`'01:33:52 (SFN 198, Slot 4)'` | **报告突变点精确亚秒定位展示（用真实 `SFN/Slot` 表达秒内位置，不拼假毫秒）** |

**沙箱防错护栏（`safe_sql.py` / `drilldown_and_sql.py`）**：
- 在 SQL AST 预检中若检测到对 `uwTime` 调用 `CAST(... AS TIMESTAMP)`、`TRY_CAST(... AS TIMESTAMP)`、`STRPTIME(...)` 或 `DATE_TRUNC(..., uwTime)`，**不计入连续错误熔断次数**，直接返回确定性改写指令：`"视图已预置后台连续数值轴 ts_epoch_ms、相对秒 ts_rel_sec 与原生整秒墙钟列 wall_time_hms ('HH:MM:SS')，请直接使用它们排序或过滤，无需将无日期的 uwTime 转为 TIMESTAMP。"`

---

### 2.2 多物理粒度语义视图家族与内置“防稀释极差警报列”（根治 问题二）

在 `duckdb_session.py::open_session_duckdb` 中，废除“仅靠一张全扁平宽表混算一切”的做法，基于同一底层 Parquet 零内存拷贝暴露 **4 张语义明确的物理粒度视图**：

#### （1）`v_l1_ue_sounding_round`（新增核心视图：UE 轮发周期粒度，每轮发严格 1 行）
- **轮发周期主键定义与入库一次性物化**：
  - 在 5G NR SRS 中，同一用户的单次天线轮发（如 `1T4R` 分 4 个 Resource/周期轮发完 4 发射端口，或同帧多 Resource 捆绑）在窄时间窗内共享同一轮发组 `sounding_round_key = (dataset_id, cell_key, crnti, sounding_round_id)`（按同用户连续 SRS 资源周期自动分簇，同簇内 `resourceId` 互不重复且槽位间隔 `<= srs_period_slots`）；
  - **性能契约与存量兼容**：`sounding_round_id`（`INT64`）在 `etl_srs.py` 入库阶段随 `radio_slot` / `segment_id` **一次性计算落盘写入 Parquet**，避免每次工具调用在 `:memory:` 临时视图中重复执行多窗口分簇 SQL；同时 `duckdb_session.py` 构建 `v_l1_ue_sounding_round` 时须检测 `"sounding_round_id" in cols_set`（对 Wave 1 上线前已入库的本地存量 Parquet 自动降级回退表达式或通过 ETL `schema_version` 触发增量重建，杜绝 `BinderException`）。
- **视图输出列契约（防行膨胀 + 防均值稀释双保险）**：
  1. **消除 `1T4R vs 2T4R` 样本行数膨胀**：每个 `sounding_round_key` 严格聚合为 **1 行**。对于 `taValue`、`codeUsrSpfFlag`、`srsSpfSwitch`、`ueLayerNum`、`rxAntNum`、`bwpId`、`freqUserRbNum` 等 UE/轮发级状态，取该轮发有效状态值——统计 SPF 生效率或天选形态占比时，`1T4R` 与 `2T4R` 权重严格 1:1 公平对齐！
  2. **内置同带宽配置跨 Resource 防稀释极差警报列**：
     - `usrRsrp_round_dbm`: `rf_dbm_mean(usrRsrp)`（轮发线性平均功率）；
     - `usrRsrp_res_max_dbm` / `usrRsrp_res_min_dbm`: 同轮发内相同 `(bwpId, freqUserRbNum)` 资源间的最强 / 最弱 Resource 功率（隔离宽窄带不同 Resource Set 造成的天然功率谱密度差）；
     - **`usrRsrp_res_spread_db`**: 同 `(bwpId, freqUserRbNum)` 下的 `MAX(usrRsrp) - MIN(usrRsrp)`（同轮发跨 Resource 极差！）；
     - `active_resource_cnt`: `COUNT(DISTINCT resourceId)`；
     - `srsUeNiDb_round_dbm`、`srsUeNiDb_res_spread_db`、`preSinr_round_p50`、`preSinr_res_min`。
  - **防稀释硬门禁与真机防误报收敛（Layer A `INV-7_SUBENTITY_DISPERSION_GUARD`）**：
     - 外场手机/车载终端主辅天线在正常工况下常存在 `4~8 dB` 固定握持/天线增益差与单帧快衰落毛刺，因此**严禁按单点 `MAX >= 6.0 dB` 一刀切告警**；
     - **精准触发准则**：仅当本轮查询涉及功率 / SINR / 赋形增益 / 调度秩或速率链路（不劫持无关的纯开关配置或纯 TA 盘点），且满足 **① 极差在变点前后发生阶跃扩大（`ΔP50(usrRsrp_res_spread_db) >= 6.0 dB`）** 或 **② 持续极端功率撕裂（`P90(usrRsrp_res_spread_db) >= 10.0 dB` 且弱侧跌近底噪 `preSinr_res_min < 0 dB`）** 时，工具回执自动置顶醒目告警：`"【防稀释警报】检测到同轮发内不同 resourceId 间出现严重功率撕裂（极差达 {spread} dB，全局均值已被稀释）！必须按 resourceId 分组查 v_l1_srs_resource 拆解各资源独立轨迹。"`

#### （2）`v_l1_srs_resource`（Resource / 空间流向量粒度，向下兼容别名 `v_l1_srs_valid`）
- **粒度主键**：`(dataset_id, cell_key, crnti, radio_slot, resourceId, symIdx)`。
- **动态全空间流 `[0..K-1]` 感知（废除 `[0..1]` 硬编码截断）**：
  - 连接初始化时自动扫描当前 Parquet 表头与非空统计，确定每个向量族（`instBfSinrGain[0..K-1]`、`postSinrPerUe[0..K-1]`、`portFreqRsrpUser[0..K-1]`、`cheReliaRho[0..K-1]`）的**真实活跃最大维数 `K`**（例如 4 流数据 `K=4` 即 `[0..3]`，8 流数据 `K=8`），写入 `Workspace Brief` 的 `Active Vector Dimensions`；
  - 视图内自动附带**跨流极差列**：`bfgain_stream_spread_db`（同记录有效流 `MAX - MIN`）与 `bfgain_min_stream_val`（短板流增益），确保第 `[2..3]` 高阶流掉底一眼可见！

#### （3）`v_l1_timefreq_ni`（时频干扰粒度）与 `v_l2_537_tti`（L2 调度 TTI 粒度，兼容别名 `v_l2_537_valid`）
- `v_l1_timefreq_ni`：暴露 `(cell_key, ts_epoch_ms, radio_slot, slotIdx, symIdx, ktcIdx, freqUserRbStart, freqUserRbNum, srsUeNiDb)` 及频域分段噪声关联，直供二维时频干扰分析与热力图；
- `v_l2_537_tti`：预置标准化单 TTI 双码字总字节 `tb_total_bytes = COALESCE(tb0TbByteLength, 0) + COALESCE(tb1TbByteLength, 0)`、瞬时谱效 `se_byte_per_rb = tb_total_bytes / NULLIF(allocRbNum, 0)`、归一化 `bler_pct`（统一转换至 `0~100%` 口径消除 `0~1` 与 `0~100` 混用）及标准时间四元组。

---

### 2.3 残余 `UNMAPPED_FIELD` 硬件极值哨兵兜底与证据池 `SUPERSEDED_TAINTED` 作废协议（根治 问题三）

1. **入库轻量 Profile 自动定点哨兵识别（仅兜底残余 `UNMAPPED_FIELD` 列，严防误杀 `-1` 与 `255`）**：
   - 在 Parquet 入库后置扫描（`etl_srs.py`）及 `duckdb_session.py` 首次加载 Schema 缓存时，**仅针对仍处于 `status == "UNMAPPED_FIELD"`（尚未配置 `HUMAN` 或 `CODE_AGENT` 哨兵）的残余长尾数值列**执行一次极速 `MIN / P50 / P95 / P99 / MAX` 扫描（利用 Parquet RowGroup Metadata + 采样 `<30ms`）：
   - **判定准则（剔除 `-1` 与 `255` 并同步清理存量硬编码）**：候选硬件极值常量集**严格限定为 `>= 16-bit` C 定点边界极值** $\mathcal{S}_{\text{hw16+}} = \{32767, -32768, 65535, 2147483647, 4294967295\}$（**物理禁止对未核实列自动掩码 `-1` 与 `255`**，防止误删有符号 dB 列中的 `-1 dB` 真实弱信号样本及 100MHz 带宽下的 `255 RB` / `taValue=255` 满规格物理样本；`255` 与 `-1` 仅在 `v1.yaml` 经源码/人工确认为无符号枚举或索引哨兵后才予掩码；Wave 1 须同步移除 `data/metrics.py:159` 与 `verifier.py:109` 中硬编码的 `255` / `255.0` 全局哨兵常量）。若某残余列命中 $\mathcal{S}_{\text{hw16+}}$ 且剔除该常量后的其余样本 `|P99|` 与该常量相差超过 `10×`（明显孤立断层双峰，且该列非常数列），则自动记入 `auto_detected_sentinels`：
     - 在 `v_l1_srs_resource` / `v_l1_srs_valid` / `v_l1_ue_sounding_round` 中自动掩码为 `NULL`（同时在 `v_l1_srs_raw` 保留原始值供查询哨兵出现占比）；
     - 在 `discover_workspace` 与 `Workspace Brief` 中显式标注：`colName [auto_sentinel_masked: 65535 (8.0%)]`。
2. **证据池污染统计自动作废协议（`ClaimStatus.SUPERSEDED_TAINTED`）**：
   - 为 `ClaimableMetric` 新增生命周期状态 `status: Literal["ACTIVE", "SUPERSEDED_TAINTED"] = "ACTIVE"` 与 `tainted_value_blacklist: list[float]`；
   - 当某步 `run_sql` 查询 `v_l1_srs_raw` 或对含疑似哨兵列未加过滤即求均值/极值时，引擎标记 `suspect_sentinel_unfiltered = True`；
   - 一旦同轮后续步骤对同一指标产出了基于 `v_*_valid` 或显式 `WHERE col < 65535` 过滤后的净值统计（如 `BT-07` 算出净均值 `23.78`），`ToolRuntime` 自动将前序未过滤产物（如 `5264.68`）标记为 **`SUPERSEDED_TAINTED`**：
     1. 物理移出传给 `synthesizer` 的活跃证据账本；
     2. 将被作废的污染数值 `5264.68` 写入本轮 `Verifier 3.0` 的 **`ForbiddenTaintedValues` 黑名单**——即使大模型在上下文历史里见过 `5264.68` 并误写入草稿，后台核验器也会 100% 精准拦截！

---

### 2.4 `v1.yaml` 权威字段字典全链路动态消费契约（打通外部基带源码 CodeAgent 闭环）

在现网实战流程中，上线前会由持有基带 C/C++ 源码权限的**外部 CodeAgent** 扫描打点结构体与算法文件，批量补全 `knowledge_assets/field_catalog/{l1_srs,l2_537}/v1.yaml`（参见 [`docs/04_CODE_AGENT_COLLAB_AND_CASE.md`](./04_CODE_AGENT_COLLAB_AND_CASE.md) 与 [`knowledge_assets/field_catalog/l1_srs/README.md`](../knowledge_assets/field_catalog/l1_srs/README.md)）。在 `v7.1` 放开 4,186 列深挖后，**`v1.yaml` 是整个诊断系统认识私有基带指标含义、Q 格式定点缩放、C 源码哨兵与主被动开关属性的唯一权威真相源（Single Source of Truth）**。

#### （1）`v1.yaml` 的 6 大运行时消费链路
1. **视图清洗、量纲还原与长短数组分流**（`duckdb_session.py` + `etl_srs.py`）：消费 `sentinels`、`scale`/`offset` 与 `array_families`（`main_flat` vs `arrays_list`）；
2. **自然语言找列与混合语义检索**（`discover_workspace.py` + `knowledge/store.py`）：消费 `zh_name`、`aliases`、`notes`（对 `VERIFIED` 与 `CODE_VERIFIED` 提权），将工程师口语精准映射至私有 TLV 列名；
3. **射频物理量纲防算术平均红线**（`safe_sql.py` + `metrics.py`）：消费 `unit: dBm` / `linear_power_mean: true`，新字段一旦标为 `dBm`，SQL AST 自动拦截裸 `AVG()`；
4. **多物理粒度自动归属与变点开关/非物理列过滤**（`duckdb_session.py` + `causal_probes.py`）：直接消费 `data_level`（`cell / ue / resource / stream / antenna / rb`）决定轮发去重或子维极差防稀释，消费 `physical_role` 区分 `IDENTITY / TIME_COORD`（剔除伪相关列）、`FEATURE_SWITCH / THRESHOLD`（主动配置参数）与 `FEATURE_FLAG`（运行态被动标志）；
5. **宽表伴随扫描自动挂载源码语义卡**（`causal_probes.py` $\rightarrow$ `investigator.py`）：当 `scan_t0_switches_and_comutations` 从 4,186 列扫出 Top-20 伴随跳变列时，引擎自动拼接每列在 `v1.yaml` 中的 `{zh_name, physical_role, data_level, unit, notes, code_ref, status}` 一并回传，使大模型无需盲猜列名即可直接依据源码 `notes` 理解冷门指标机理；
6. **纯中文报告合成与 `Verifier 3.0` 标签层**（`synthesizer.py` + `drilldown_and_sql.py`）：消费 `zh_name` 与 `unit` 生成中文指标名，彻底取代英文 SQL `purpose`。

#### （2）根治现网 5 处“外部 CodeAgent 写进 `v1.yaml` 但运行时未吃透”的断头路及 4 项防冲突铁律
1. **打通 `CODE_VERIFIED` / `source: CODE_AGENT` 哨兵自动准入（改造 `knowledge/catalog.py::get_sentinels_map`）**：
   - **现网痛点**：外部 CodeAgent 合入补丁强制标记 `status: CODE_VERIFIED` 且新增哨兵为 `source: CODE_AGENT, verified: false`，而现网 `get_sentinels_map()` 仅读取 `source == "HUMAN" or verified is True`，导致批量刷完源码后哨兵未在视图生效；
   - **`v7.1` 契约**：默认配置 `trust_code_agent_sentinels = True`，凡携带非空 `code_ref` 的 `CODE_AGENT` 哨兵与 `HUMAN` 哨兵一并在 `v_*_valid` 生效（四级优先级保持 `SESSION_EXCLUDE_VALUES > HUMAN > CODE_AGENT > AUTO_HEURISTIC`，`HUMAN` 严禁被覆盖；2.3 节的启发式双峰探测仅兜底仍处于 `UNMAPPED_FIELD` 的残余列）。
2. **打通标量与数组视图定点 `scale`（及 `offset`）自动物理换算 + 严防存量二次缩放（改造 `duckdb_session.py`、`joint_l1_l2.py`、`discover_workspace.py`、`stat_tools.py` & `skills.py`）**：
   - **现网痛点**：CodeAgent 写入 Q 格式缩放（如 `scale: 0.015625, unit: us`）后，现网 `v_l1_srs_valid` 仍输出未乘 `scale` 的原始整数，而 `get_field_unit()` 已返回 `'us'`，造成数值与物理单位错位；且 `skills.py` 硬编码了“`taValue/srsMaxTmDelay` 的 `scale=null`”静态文本；
   - **`v7.1` 契约与四项防冲突铁律**：
     1. **标量与 `main_flat` 短数组统一先掩码后缩放**：在 `v_l1_srs_valid` / `v_l1_srs_resource` / `v_l1_ue_sounding_round` 中，严格按 **“先对 CSV 原始值匹配 `sentinels` 置 `NULL` $\rightarrow$ 再对 `scale not in (None, 1, 1.0)` 的列（含继承自 `array_families` 的 `main_flat` 展开列）执行 `(TRY_CAST(raw AS DOUBLE) + COALESCE(offset, 0.0)) * scale`”** 投影出真实物理量（`v_l1_srs_raw` 始终保留未缩放的原始定点整数）；移除 `skills.py` 写死的 `scale=null` 文案；
     2. **【P0 存量 `/ 32767.0` 二次缩放全仓清查】**：现仓 `l1_srs/v1.yaml` 的 `array_families.cheReliaRho` 已配置 `scale: 3.051850947599719e-05`（`1/32767`），而现网 `data/joint_l1_l2.py:909,915`、`tools/discover_workspace.py:320-321`（硬编码提示 `TRY_CAST(...) / 32767.0` 会诱导 LLM 在已缩放视图上再除一次！）及评测 `evals/holdout_v70/cases.py:693`（`OM-13`）存在手工 `/ 32767.0` 逻辑（另有 `tests/test_causal_deep_dive.py:376` 对 `v_l1_srs_arrays` 断言了未缩放定点差值 `<-5000.0`）。Wave 1 开启视图自动乘 `scale` 时，**必须全仓同步清除所有基于 `v_*_valid` 的手工 `/ 32767.0` 重复除法与过时 SQL 提示**（并在缩放表达式中兼容若原始输入已处于 `[-1.0, 1.0]` 浮点区间则不重复缩小；同步更新 `test_causal_deep_dive.py` 至 `[0, 1]` 物理量程），确保 `cheReliaRho` 在 15 图联合套图与 `OM-13` 中保持 `[0, 1]` 正确量程；
     3. **【`arrays_list` 折叠长数组运行时同步消费】**：对 `storage: arrays_list` 的高维数组族（如 `bfDagc`、`dfmIfDagc`、`isRsrp`、`taPdp`），在 `v_l1_srs_arrays` 视图（使用 DuckDB `list_transform(arr, x -> CASE WHEN x IN (...) THEN NULL ELSE (CAST(x AS DOUBLE) + offset) * scale END)`）及 `array_channel_stats` 算子中同步消费 `array_families` 的 `sentinels` 与 `scale/offset`；
     4. **【原始 CSV 整数读数 vs 视图物理换算值双口径提示】**：对所有启用了 `scale != 1.0` 换算的列，在 `Workspace Brief` 与语义卡中自动标注 `[已按 scale={scale} 换算为 {unit}；若用户按 CSV 原始整数读数(如原始 TA 18→74)设条件过滤，请换算门限或对照 v_l1_srs_raw]`，防止直接拿原始整数过滤已缩放视图查出空集。
3. **信号链本体 100% 绑定 `v1.yaml` 既有枚举白名单（零重复字典维护）**：
   - 第 4.1 节的 `signal_chain_ontology.yaml` 不另建字段名清单，而是直接绑定 `_concepts.yaml` / `v1.yaml` 已有的 16 种 `physical_role` 与 10 种 `data_level`——基带每升级一个版本、外部 CodeAgent 重刷一次 `v1.yaml`，`v7.1` **零改 Python 代码**即可自动继承全部新字段的粒度、量纲、哨兵与主被动开关角色。
4. **静态门禁 `validator.py` 强化 `CODE_VERIFIED` 同等强校验**：
   - 升级 `knowledge/validator.py`，对 `status == "CODE_VERIFIED"` 的标量与数组族执行与 `VERIFIED` 完全一致的校验（`physical_role` 必在 `_concepts.yaml` 白名单内、`dtype != "unknown"`、`code_ref` 非空、`scale` 与 `unit` 匹配），防止外部 CodeAgent 拼写瑕疵静默漏入运行时。
5. **固化引擎 `crystallizer.py` 支持 `array_families` 补丁**：
   - 升级 `apply_field_catalog_patch` 自动识别或通过 `section="fields" | "array_families"` 参数支持对 `bfDagc`、`dfmIfDagc`、`instBfSinrGain`、`isRsrp` 等数组族提交源码核实补丁。

---

## 第 3 章 Layer 1：同锚点深挖探针与无损数图双通道详设

### 3.1 数图双通道彻底分离：破除 50 行残图、废除 30s 粗分桶、支持 4 流同图（根治 问题四）

现网 `render_chart.py:625-750` 之所以把双小区 96 点截成第 2 小区只剩 2 个点，是因为混淆了**“给大模型阅读的表格行数上限（50 行）”**与**“给前端 ECharts 渲染的曲线数据流”**。`v7.1` 将二者物理拆分为两条独立通道：

#### Channel A：DuckDB $\rightarrow$ ECharts 高保真保极值直出通道（`render_chart.py` 重构）
1. **彻底绕开 `sample_rows[:50]`**：`run_emit_chart` 不再从 `ToolArtifact.summary_dict["sample_rows"]` 取数，而是直接持有查询 SQL（或复现 `source_artifact_id` 的底层 `executed_sql`），在只读 DuckDB 连接中全量流式提取绘图列。
2. **按子序列独立配额的保极值包络降采样（Per-Series Extrema-Preserving LTTB / Min-Max Decimation）**：
   - 当绘图包含分组序列（如 `series_col="cell_key"` 含 `101_1`、`302_2`，或多流展开 `instBfSinrGain[0..3]` 共 4 条曲线）时，**每条独立子序列各自享有 `MAX_POINTS_PER_SERIES = 2,500` 点配额**（总图上限 `12,000` 点），**绝不允许前一个小区占满配额截断后一个小区的时间轴**！
   - 若单条子序列原始点数 `<= 2,500`：100% 原始点无损直出（毫秒/帧级毛刺分毫不差）；
   - 若单条子序列原始点数 `> 2,500`（如 50,000 行长路测）：在每个微时间切片内同时保留 **`(首点, 最小值点, 最大值点, 末点)` 四元组包络**，100% 保住瞬态掉坑极值与阶跃跳变沿，**彻底废除 `30s 桶均值` 与 `200-TTI 桶均值`**！
3. **原生支持多列向量同图叠加与跨层上下联动子图**：
   - `y_cols` 支持传入向量通配或显式多列（如 `y_cols=["instBfSinrGain[0]", "instBfSinrGain[1]", "instBfSinrGain[2]", "instBfSinrGain[3]"]` 或简写 `"instBfSinrGain[*]"` 自动按活跃维数 `0..3` 展开为 4 条同坐标系彩色图例曲线）；
   - 支持 `dual_panel_metrics` 构建共享 `ts_epoch_ms` X 轴（联动 DataZoom 缩放）的上下双面板联动图（例如上面板画 `537 dlMcs + schRank`，下面板画 `L1 instBfSinrGain[0..3]` 或 `resourceId=0..3 usrRsrp`）。

#### Channel B：Tool $\rightarrow$ LLM 紧凑体制分段认知摘要通道（`< 400 Tokens`）
- 绘图或时序算子返回给大模型的 JSON 回执不塞原始点阵，而是自动生成**自适应稳态/突变分段摘要（Regime Digest，报告端不拼假毫秒）**：
  - 每条子曲线的总点数、完整起止原生双坐标（`wall_time_hms` `'HH:MM:SS'` + `SFN/Slot`）、整体 P50 / 线性均值 / 极值点精确发生时刻；
  - 自动切出的 `1~4` 个物理体制段落（如：`段1 [01:33:10~01:33:52, SFN 12~197]: 流2 BFGain P50=7.5 dB` $\rightarrow$ `段2 [01:33:52~01:34:18, SFN 198~832]: 流2 BFGain P50=-1.2 dB (Δ=-8.7 dB)`），既省 Token 又让模型直接报出与原始 CSV 100% 吻合的整秒墙钟与无线帧号！

---

### 3.2 四大成熟领域分析套图一等公民无损回归（根治 问题一 & 问题四）

修复 [`stat_tools.py`](file:///home/antigravity/koukou-33/BesaMasterV6/src/srs_agent/tools/stat_tools.py#L3303-L3412) 中 `domain_workflow` 丢弃 `chart_arts` 与截断指标的缺陷：
1. **无损图表注册契约**：在 `ToolRuntime` 中允许一次 `run_stat_tool(op="domain_workflow", ...)` 调用同时将主统计 `ToolArtifact` 与其产出的全部原生 `chart_arts: list[ToolArtifact]`（如 `joint_l1_l2` 的 **15 张**按 AMBR 拉齐跨层图、`spf_audit` 的 **生效状态饼图 + 未生效 5 条件漏斗柱状图**、`tdd_cli` 的 **底噪时序散点图 + `Slot × Sym × Ktc × RB` 二维时频热力图**）悉数注册进本轮 `turn_artifacts`，前端工作台 100% 原生渲染！
2. **全量结构化指标保留 + 支持 `where_sql` 切片组合**：
   - 不再用 `_select_top_claims` 硬砍掉 60+ 项核心指标中的 48 项，全量合法指标均进入后台 `ActiveStatLedger` 供报告按需引用；
   - 所有领域工作流统一支持可选 `where_sql` / `ContrastAnchor` 窗口过滤，使大模型既能在看家题上 **1 步（5~8s）直出完整专业套图**，又能在套图暴露异常后继续拼 `run_sql` 或微观深挖探针往深处追。

---

### 3.3 锁定 `ContrastAnchor` 的百毫秒级表内微观深挖探针（根治 问题五）

新增 `src/srs_agent/tools/causal_probes.py`（挂载于 `run_stat_tool` 扩展 `op`），将专家排障最核心的三步底层重活向量化下沉，避免模型盲猜 4,186 列名：

#### （1）`ContrastAnchor` 标准对比锚点数据结构
```python
class ContrastAnchor(BaseModel):
    anchor_id: str
    cell_keys: list[str] = []
    crntis: list[int] = []
    ambrs: list[str] = []
    ref_ts_ms: tuple[float, float]          # 后台内部正常基线窗 [t_ref_start_ms, t_ref_end_ms]
    anom_ts_ms: tuple[float, float]         # 后台内部异常劣化窗 [t_anom_start_ms, t_anom_end_ms]
    changepoint_ts_ms: float | None = None  # 后台内部精确突变毫秒坐标 t0
    changepoint_wall_hms: str | None = None # 对外报告原生整秒墙钟，如 "01:33:52"（不拼假 .mmm）
    changepoint_sfn_slot: str | None = None # 对外报告原生空口帧时隙，如 "SFN 198, Slot 4"
    trigger_metric: str | None = None
```

#### （2）三大协同深挖算子
1. **`op="anchor_anomaly_window"`（现象定锚算子）**：
   - 输入目标观测列（如 `se_byte_per_rb`、`dlMcs`、`bler_pct`、`preSinr`、`instBfSinrGain[2]`、`taValue`）；
   - 后台在连续时间轴 `ts_epoch_ms` 上执行稳健 PELT/CUSUM 变点与极值段检测，对外返回原生 `wall_time_hms ('HH:MM:SS')` + `SFN, Slot` 标识的 `ContrastAnchor`，并自动附带一张标记了 `[W_ref | t0 | W_anom]` 阴影带的高保真时序图。
2. **`op="decompose_window_contrast"`（同锚点跨层与多子维无稀释拆解算子）**：
   - 输入 `ContrastAnchor`，在 **严格对齐的 `[W_ref vs W_anom]`** 窗口内一次性完成：
     - **L2 537 层拆解**（当挂载 `l2_537` 时）：吞吐率、调度时隙密度、`allocRbNum`、`schRank`、`suRank`、`dlMcs`、`bler_pct`、`weightTypeDlsch`（SRS/PMI/开环占比）的前后对比与吞吐变化贡献度分解 + **按 `schRank=1/2/3/4` 分层的 `dlMcs & bler_pct` 交叉矩阵**（直接抓出“`schRank=3` 不变条件下的单码字 MCS 暴跌与高误码”）；
     - **L1 SRS 子实体分裂拆解**（当挂载 `l1_srs` 时）：
       - 按空间流 `[0..K-1]` 逐流对比 `instBfSinrGain[k]`、`postSinrPerUe[k]`、`cheReliaRho[k]`；
       - 按 `resourceId`（`0..3`）逐资源对比 `usrRsrp`（`rf_dbm_mean` 与 `P50`）、`srsUeNiDb`、`preSinr`、`resourceDtxStatus`；
       - 按 `symIdx × ktcIdx` 对比干扰底噪分布。
3. **`op="scan_t0_switches_and_comutations"`（变点 $t_0$ 参数开关剥离与 4,186 列伴随跳变全提取算子）**：
   - 输入 `ContrastAnchor`，在 DuckDB C++ 引擎内 `<150ms` 完成两遍扫描：
     - **Pass A — 控制面参数与测量口径翻转审计**：全量检查所有 `physical_role in ('FEATURE_SWITCH', 'THRESHOLD', 'FREQ_RESOURCE', 'LAYER_COUNT', 'SERVING_STATE')` 列（如 `bwpId`、`bwpReConfigFlag`、`freqUserRbNum`、`freqUserRbStart`、`srsSpfSwitch`、`codeUsrSpfSw`、`ueLayerNum`、`rxAntNum`、`compFlag`）在 $t_0$ 前后是否存在状态跳变（`flips_count`），并单独列出被动运行态标志（`FEATURE_FLAG` 如 `codeUsrSpfFlag`）的翻转情况，**直接定量回答“有没有开关或参数变化，是否由参数/带宽变化导致测量口径变化”**；
     - **Pass B — 4,186 列元数据预裁剪与全表真实伴随跳变指标提取（严防宽表全扫 OOM）**：**严禁在单条 DuckDB SQL 中直接投影全部 4,186 列击穿 Parquet 列裁剪（防 `SYS-01` 高内存与数秒卡顿）**；必须先读取入库阶段缓存的列级画像或 Parquet RowGroup Metadata（`num_values > 0 AND min != max`，`0ms` 零数据页 I/O）预先剪除 ~3,800+ 全空列、零方差常数列及非物理封装/计数列（复用 4 层 `_is_non_physical_column` 过滤器排除 `tlv*_len`、`record_id`、单调时钟计数器，**完整保留已映射物理列及表内真实采集的活跃诊断列如 `dbgAgcGain`、`bfDagc`、`almnetBaseDagc` 等**），DuckDB SQL 仅投影剩余的百余个真实活跃列计算 `[W_ref vs W_anom]` 标准化跳变效应量（Robust Z-shift / Cliff's $\delta$ / 离散状态翻转率）及**同小区同时段其他 `crnti` 用户**共现变化率，如实返回 Top-20 真实伴随跳变指标与关键恒定不变量清单！

---

## 第 4 章 Layer 2：分段焦点大脑、物理信号链本体与双模边界门控详设

### 4.1 轻量化信号链物理本体 `signal_chain_ontology.yaml`（根治 问题六）

不编写僵化的单指标 `if-else` 权重树，在 `knowledge_assets/field_catalog/signal_chain_ontology.yaml` 中定义可泛化的 **6 类信号链因果角色** 与 **5 条跨维物理一致性不变量**：

1. **6 类信号链因果角色（`causal_role`）**：
   - `STATIC_CONFIG_SWITCH`：后台/RRC 静态或半静态配置开关与资源配置（`srsSpfSwitch`, `codeUsrSpfSw`, `bwpId`, `spfPreSinrThd`, `rxAntNum`）——**可作为主动因**；
   - `RUNTIME_PASSIVE_FLAG`：基带算法根据实时信道测量与门限比对输出的被动运行态标志（`codeUsrSpfFlag`, `spfModelType`, `resourceDtxStatus`）——**仅在配置零翻转时作为信道越限的下游果，严禁当成“后台关了开关”**；
   - `CHANNEL_SIGNAL_AND_NI`：分资源/分端口接收功率、时频干扰底噪与多径/相干估计（`usrRsrp`, `portFreqRsrpUser`, `isRsrp`, `srsUeNiDb`, `cheReliaRho`, `srsMaxTmDelay`, `kFactor`, `taValue`）；
   - `FRONT_END_DIAGNOSTIC`：表内已采集的前级数字增益/接口诊断列（如 `almnetBaseDagc`, `dbgAgcGain`, `dagcAndHisCheFilterFlag` 及 `v_l1_srs_arrays` 中的 `bfDagc`/`dfmIfDagc`）；
   - `BEAMFORMING_GAIN_SINR`：空间流级赋形增益与后处理 SINR（`instBfSinrGain[0..3]`, `postSinrPerUe[0..3]`）；
   - `L2_LINK_ADAPTATION_SCHED`：L2 537 权值类型、推荐/实际调度秩、MCS、PRB、HARQ BLER 与传输块字节（`weightTypeDlsch`, `suRank`, `schRank`, `dlMcs`, `allocRbNum`, `bler`）。
2. **5 条物理一致性不变量（用于校验推理自洽性与用户触发模式下的证伪）**：
   - **INV-PHY-1（同用户多 Resource 共传播环境定律）**：同小区、同频段、同轮发周期内同一用户的不同 `resourceId` 共享外部大尺度路损与宽带外部底噪。若部分 `resourceId` 独立暴跌至热底噪（约 `-120 dBm`）而同刻其余 `resourceId` 功率完好且 `NI` 平稳 $\Rightarrow$ **确定性证伪“外部空口传播环境恶化/宽带外部干扰”**。
   - **INV-PHY-2（单码字高阶流短板制约定律）**：5G NR `schRank <= 4` 单码字传输下，所有调度流共用同一 `tb0SchMcs`，有效 SINR 受最弱空间流制约；当 `schRank=3/4` 维持不变而第 `[2..3]` 高阶流 `bfgain / postSinr` 塌陷时，将直接导致单码字 `BLER` 冲高与 `MCS` 大幅下调。
   - **INV-PHY-3（配置零翻转排除后台改参定律）**：当变点 $t_0$ 处所有 `STATIC_CONFIG_SWITCH` 与 BWP/测量配置翻转次数 `= 0` 时，确定性排除参数/开关变更导致测量跳变；若 `freqUserRbNum` 探测带宽在 $t_0$ 发生跳变，则须先核算每 RB/RE 功率谱密度变化。
   - **INV-PHY-4（单用户孤立 vs 同小区多用户共现区分定律）**：同小区同时间窗内多用户（多 `crnti`）及全资源同步发生同类劣化，指向小区级共因（外部时频干扰或基站侧公共通道）；仅单用户孤立发生而同刻同小区其余用户正常，排除小区级公共故障。
   - **INV-PHY-5（外场 A/B 信道基线对齐定律）**：非同刻路测对比 A/B 组特性收益前，若检出外部底噪 `NI` 或覆盖 `usrRsrp` 存在足以解释性能差异的显著基线偏移（如 B 组底噪高 `+7~18 dB`），严禁直接定性“开启特性导致负收益”，必须输出同覆盖同底噪分层对齐结果。
3. **四类指标劣化 / 优化极性（`better_direction`）与最小工程死区契约（统一 `stat_tools.py`、`causal_probes.py` 与 `verifier.py` 评判真相源）**：
   - `signal_chain_ontology.yaml` 按 `v1.yaml` 的 `physical_role`（允许单指标显式覆写）绑定四类物理极性与最小工程死区，彻底杜绝“把 `NI` 下降误判为劣化”、“把 `bwpId` 切换当成劣化”或“把 `0.05 dB` 噪声微抖动报成异动”：

   | 极性枚举 (`better_direction`) | 典型绑定 `physical_role` 与指标 | A/B 对比显著优化/劣化工程死区 | 时序变点 (`W_ref → W_anom`) 异动死区 | 语义裁决准则 |
   | :--- | :--- | :--- | :--- | :--- |
   | **`HIGHER_IS_BETTER`** | `SIGNAL_POWER` / `QUALITY_SINR` / `BEAMFORMING_GAIN` / `CORRELATION` / `SCHED_MCS_SE`（`usrRsrp`, `preSinr`, `instBfSinrGain`, `cheReliaRho`, `dlMcs`, `se_byte_per_rb`, `schRank`） | 功率/SINR/BFGain `≥ 1.0 dB`；`cheReliaRho ≥ 0.03`；`dlMcs ≥ 1.0`；吞吐/谱效 `≥ 3%` | 功率/SINR/BFGain `≥ 2.0 dB` 且 `\|Cliff's δ\| ≥ 0.33`；`cheReliaRho ≥ 0.05`；`dlMcs ≥ 2.0` | `Δ > +deadband` $\rightarrow$ **优化/抬升**；`Δ < -deadband` $\rightarrow$ **劣化/掉底** |
   | **`LOWER_IS_BETTER`** | `INTERFERENCE_NOISE` / `CHANNEL_DISPERSION` / `ERROR_RATE`（`srsUeNiDb`, `bler_pct`, `srsMaxTmDelay`, `taValue` 抖动 IQR） | 底噪 `NI ≥ 1.0 dB`；`BLER ≥ 1.0 pp`；时延扩展 `≥ 10%` | 底噪 `NI ≥ 2.0 dB`；`BLER ≥ 3.0 pp`（或绝对值超 `10%`）；时延扩展 `≥ 20%` | `Δ < -deadband` $\rightarrow$ **优化（干扰/误码降低）**；`Δ > +deadband` $\rightarrow$ **劣化（干扰抬升/误码恶化）** |
   | **`CLOSER_TO_ZERO_IS_BETTER`** | 频偏、定时偏差、幅相残差类有符号零中心指标（`freqOffset`, `timingErr`） | 按 `\|val_B\| - \|val_A\|` 绝对偏移量比较 | 同左（仅在 `\|val\|` 相对死区显著增大时判劣化） | `\|Δ\|` 趋近 `0` 为优化，远离 `0` 为劣化 |
   | **`NEUTRAL_STATE`** | `IDENTITY` / `TIME_COORD` / `FEATURE_SWITCH` / `FEATURE_FLAG` / `THRESHOLD` / `FREQ_RESOURCE` / `LAYER_COUNT` / `SERVING_STATE`（`bwpId`, `freqUserRbNum`, `taValue` 绝对位置值, `codeUsrSpfFlag`） | 仅做**状态分布对比 / 翻转审计**，不输出好坏定性 | 仅报**配置切换/状态翻转率**，不标“优化/劣化” | **严禁做优劣价值评判**（其中 `taValue` 随拉网移动单调增减为中性距离变化，仅其短时跳变/高 IQR 抖动判异常） |

   - **绝对值微波动兜底**：当某指标变化幅度严格落入 `[-deadband, +deadband]` 区间内时，即使大样本下 p-value `< 0.05`，仍统一标记为 **`NEGLIGIBLE_DRIFT`（工程持平/无显著变化）**，避免将 `0.05 dB` 随机测量起伏放大为根因。

---

### 4.2 双模态越界门控（`BoundaryMode`）——严格落实“默认不越界，用户设问才核证，兼容可变问法”

在 `Node 1 (intake_guard)` 与 `Node 4 (critic_gate)` 联合运行边界模式判定器 `classify_boundary_mode(question, mounted_sources)`（**结合已挂载表能力范围与归因目标语义判定，严禁写成仅盯 `"还是/是不是"` 表面句式词的脆弱正则**）：

| 门控模式 | 激活判据（严格区分“表内对比选择”与“表外越界归因”） | Investigator 与 Synthesizer 强制行为契约 |
| :--- | :--- | :--- |
| **`STRICT_OBSERVABLE_ONLY`**<br>*(默认模式，含纯表内因子二选一)* | 1. 用户问句聚焦现象观察、变化趋势、指标拆解、伴随指标查找、Top-N 定位或常规原因拆解，未引入表外模块/外部环境假设；<br>2. **表内可观测因子二选一防误判规则**：若用户虽使用 `是...还是...` 句式，但候选因子 **100% 属于当前已挂载表内可测物理量**（如已挂 L1 时问*“preSinr 下滑主要受信号 RSRP 衰减影响还是底噪干扰 NI 抬升影响？”*，或已挂 537 时问*“速率下降是因为 PRB 少了还是 MCS 掉了？”*），一律保持本模式直接给出**表内确定性主次定论**，严禁误套越界话术。 | 1. **在已挂载表内挖到最深**：把表内可见的时间窗、子维度分裂（`resourceId` / `stream[0..3]` / `sym×RB` / `schRank` 分层）、$t_0$ 参数开关翻转审计结果及 4,186 列中同步跳变的已有指标全部提出来；<br>2. **绝对零越界猜测**：严禁猜测未挂载的数据表（如纯 537 下严禁猜 L1 BFGain/RSRP），严禁主动编造表外实体定性结论（如严禁主动写“终端低电量没电”、“基站前级 MARP 硬件损坏”、“建筑物转角遮挡”）。 |
| **`USER_TRIGGERED_HYPOTHESIS_AUDIT`**<br>*(用户触发越界核证模式)* | 用户问句（无论采用直白句式 `是不是...还是...` 还是口语变体如*“排除配置后倾向于是空口传播链路问题还是对端发过来的信号少了两路？”*、*“该拉终端侧还是射频前端 MARP 排查？”*、*“能直接定性负收益吗？”*）**语义上要求对【当前未挂载层（如纯 537 问 L1）】或【表外物理模块/外部传播环境（空口遮挡/大尺度环境、终端发射硬件/电量、独立 MARP/RRU 硬件）】做归因裁决或怀疑评估** | 1. 自动调用 `scan_t0_switches_and_comutations` 与横向多用户/天线/多径/表内诊断列扫描；<br>2. **物理一致性证伪（支持 `BOTH_REFUTED` 双证伪）**：逐项检验用户提出的每个选项与表内实测是否矛盾。若二选一（如“开关变化 vs 外界环境”）均被表内实测推翻，**必须在首段明确宣布两项均被实测数据排除（严禁凑合选一）**；<br>3. **客观陈述表内佐证与观测终点**：如实列出表内哪些已有指标支持或不支持用户怀疑（如多径 `srsMaxTmDelay`、多用户共现度、分天线 `isRsrp`、相干性 `cheReliaRho`、表内已有 `Dagc` 列是否有变化），并对超出 `L1 SRS + L2 537` 字段范围的部分客观声明“当前数据表不含该模块的直接观测字段，不做越界定论”（`InBoundaryGuard` 在本模式下放行上述受控核证与边界声明，严禁误删对用户设问的正面回应）。 |

---

### 4.3 `FocusState 2.5` 多轮分段接力记忆与弹性步数软着陆（根治 问题五 & 问题八）

1. **`FocusState 2.5` 强类型跨轮寄存器（扩展 `schemas.py::ActiveInvestigationPlan`）**：
   - `locked_arms: dict[str, str]`：当会话挂载 `Arm A / Arm B` 时，`open_session_duckdb` 与上下文装配器**引擎级常驻挂载双臂**；除非用户当轮显式声明“只看 A 组 / 单看某数据集”，任何口语追问（如*“这种情况下能直接定性开启特性导致负收益吗？”*）均 100% 强制携带双臂对比上下文；
   - `active_contrast_anchor: ContrastAnchor | None`：持久化上一轮已锁定的 `[W_ref, W_anom, t0]`；当下一轮发生同主线分段追问（如*“突变那段有什么指标一起变”*、*“有没有参数变化”*），自动将 `active_contrast_anchor` 注入为默认焦点对比窗（同时保留正交话题切换 `is_orthogonal_topic_switch` 自动归档清空机制，防局部窗口污染全局新问题）；
   - `active_sub_entities`: 记录已定位的焦点 `{cell_keys, crntis, anomalous_streams: [2, 3], anomalous_resource_ids: [2, 3]}`；
   - `verified_stage_ledger`: 记录前序分段已实证的层级结论摘要，实现分段递进不重查。
2. **状态驱动弹性步数预算与软着陆收口（`investigator.py`）**：
   - 常规查询 / 单段交互基础预算 `base_steps = 4`（借助同锚点向量化探针，单段通常 `2~3` 步即可把可见层挖透，耗时 `5~10s`）；
   - **有进展自动弹性扩容**：当本轮检测到① 跨层 `537 + SRS` 联动溯源、② 检出显著子实体分裂（`ΔP50(spread_db) >= 6 dB` 或 `P90 >= 10 dB`）需继续拆解、③ 多子问复合盘点尚未全部覆盖、或 ④ `audit_confounders` 检出混杂需分层验证，且本轮未出现重复查询指纹时，引擎自动将有效步数上限扩容至 **`7` 步**（`DEEP_DIVE` 模式上限 `12` 步）；
   - **倒数第 1 步软着陆提示**：当 `steps_done == effective_max_steps - 1` 时，在工具回执末尾强制注入 `FINAL_STEP_CONVERGE_WARNING`，引导模型立即调用 `propose_conclusion` 结构化收口，彻底消灭无预警硬截断。

---

## 第 5 章 Layer 3：`Verifier 3.0` 无感双账本真值核验与纯中文保底详设（根治 问题七）

### 5.1 核心变革：废除生成期手写 `{{claim:cX}}`，实现“自然中文直写 + 后台双账本静默对齐”

`1d2ee46` 实测证明，强迫大模型在撰写中文报告时手工拼写内部机器标签 `{{claim:cX}}` 是导致 **100% `Verify-Repair` 返工、真实 `crnti`/时间戳被删、时延飙升至 20s+** 的直接根源。`Verifier 3.0` 将零幻觉防线从“侵入生成格式”重构为**“后置确定性双账本编译核验（`< 5ms` 纯 Python）”**：

1. **合成阶段（`synthesizer.py`）**：
   - 向合成器提供清洗后的纯中文结构化证据清单（每项含：`中文指标名`、`精确数值`、`标准单位`、`分组/实体键`、`样本量 N`、`覆盖状态`），**仅收录 `status == "ACTIVE"` 的净值指标（物理剥离 `SUPERSEDED_TAINTED` 脏值）**；
   - LLM 直接输出自然流畅的中文 `report_markdown` 与精炼中文 `chat_summary`（**零 `{{claim:cX}}` 占位符**）。

2. **核验阶段（`verifier.py` 双账本 + 黑名单 + 边界扫描）**：
   对草稿中的全部数字与断言执行四道 `< 5ms` 确定性扫描：
   - **第一道：黑名单脏值一票否决（`ForbiddenTaintedValues`）**
     - 凡命中本轮被标记为 `SUPERSEDED_TAINTED` 的未过滤哨兵污染值（如 `5264.68`）或被禁用的算术 dBm 平均错误值，立即判定违规拦截。
   - **第二道：绑定词法语境的查询实体与坐标白名单放行（`QueriedEntityWhitelist` · 防小整数掩护计数幻觉）**
     - 在 `drilldown_and_sql.py` 与 `stat_tools.py` 执行工具查询时，引擎**按实体类型分桶**提取本次返回结果集中真实出现的标识与坐标值——`{crnti, cell_key/logicCellId, ambr, resourceId, bwpId, symIdx, ktcIdx, wall_time_hms/uwTime, frmNum(SFN), radio_slot, tti, file_row_id}`；
     - **词法语境绑定放行铁律**：由于 `frmNum (0..1023)` 与 `file_row_id (1..N)` 几乎覆盖所有常见中小整数，**严禁构建无类型的扁平免检整数池**！白名单匹配必须校验该数字前后的实体词法上下文（如 `crnti` 邻近 `crnti/用户/UE/终端`，`SFN` 整数邻近 `SFN/帧/frmNum`，`resourceId` 邻近 `resourceId/资源/路/端口`，行号邻近 `行/row/#`，`HH:MM:SS` 墙钟格式天然自证）；**凡后接 `条 / 行 / 次 / 个 / 轮 / 户 / 用户` 或带统计量词/前缀的 `个小区 / 共 N 小区 / 影响 N 小区 / 涉及 N 小区` 等统计计数词或测量单位的数字，一律禁止走实体白名单豁免，强制进入第三道 `ActiveStatLedger` 核验**（注意：**保留现有 `verifier.py:44` 对前置小区实体编号 `101小区` / `101号小区` / `1_101小区` 的实体白名单豁免**，精确区分“实体名 `101小区`”与“统计计数 `3个小区`”；既堵死瞎编“主开关翻转了 3 次 / 影响 3 个小区 / 涉及 15 个用户”借帧号白名单漏网，又不误伤真实 `101小区`、`crnti=10001..10003` 与 `01:30:45`）；未出现在结果集与原问句中的捏造 `crnti`（如 `10099`）仍 100% 拦截！
   - **第三道：活跃统计真值账本、小分组自动派生差值与极性对齐（`ActiveStatLedger`）**
     - 凡携带统计量纲（`dB`, `dBm`, `%`, `pp`, `Mbps`, `Byte/RB`, `Ts`, `ns`, `μs`, `us`, `ms`, `s`, `倍`）或带统计计数词（`条/行/次/个/轮/户/用户/个小区`）及处于统计断言位置的数值，必须在 `ActiveStatLedger` 中匹配（沿用 `BUG-12` 量纲自适应容差：`<0.1 → max(1e-4, 5%)`，`<1.0 → max(0.006, 2%)`，`>=1.0 → max(0.06, 0.5%)`），且通过 `_check_directional_polarity()` 正负号与增减方向极性校验；
     - **小分组同指标差值自动预注册与 `dBm → dB` 量纲转换（保障自然中文直写零返工）**：当 `run_sql` 或统计探针返回小规模分组对比结果（行数 `<= 8` 行，如跳变前后 `PRE/POST` 两行、双臂 `A/B` 两行、`symIdx=10..13` 四行、4 流/4 资源四行）时，`ToolRuntime` **严格在同一指标列的不同分组行之间（严禁跨列相减污染账本）**自动将成对有符号差值 `a - b` 与绝对差值 `|a - b|` 一并注册入 `ActiveStatLedger`；若原指标列量纲为绝对功率 **`dBm`**，派生差值条目的合法量纲自动转换为相对增益/衰减 **`dB`**（如 `-83.0 dBm` 跌至 `-120.5 dBm` 注册为 `-37.5 dB / 37.5 dB` 而非 `37.5 dBm`），确保大模型自然直写“下降了 `7.21 dB` / 跌落 `37.5 dB`”一次通过，不触发无效 `Verify-Repair`！
   - **第四道：默认模式越界猜测护栏（`InBoundaryGuard`）**
     - 当 `BoundaryMode == STRICT_OBSERVABLE_ONLY` 时，扫描是否存在越过当前挂载表范围的无依据猜测断言（例如纯 `537` 会话中擅自断言 `RSRP/BFGain/底噪` 变化，或默认模式下擅自定性“终端低电量/硬件损坏”），检出则触发定向剔除微修。

3. **极低频局部单句微修与 100% 纯中文保底**：
   - 首轮自然中文直写预计一次通过率 **`>= 95%`**；仅在真检出未锚定统计数、黑名单脏值或极性反转时（`< 5%`），才将违规的**单个句子及候选真值**发回做最多 1 次轻量微修；
   - **彻底根除英文 SQL `purpose` 兜底**：重构 `_build_deterministic_compact_chat_summary` 与 `build_universal_deterministic_fallback_report`，所有指标展示标签统一由 ` fields_catalog[col].zh_name + 统计口径中文名 + 分组键 ` 自动合成（如 `101_1 小区 TA 中位数 (P50)`），**物理禁止读取或展示英文 `sql_purpose` 字段**。

---

## 第 6 章 分波次落地路线与代码改动清单

采用**三波次平滑演进**，**每一波次合入主干前均须同时通过既有 259+ 离线单测与真实在线 `deepseek-chat` 实网回归门禁（严禁仅凭离线 mock 跨波次堆叠代码）**：

| 波次 | 目标模块与文件清单 | 核心交付物 |
| :--- | :--- | :--- |
| **Wave 1：<br>多粒度防稀释底座、`v1.yaml` 零断层消费与无损数图双通道** | • `src/srs_agent/data/duckdb_session.py`<br>• `src/srs_agent/data/{time_align,etl_l2_537,etl_srs,joint_l1_l2,metrics}.py`<br>• `src/srs_agent/knowledge/{catalog,validator,crystallizer,skills}.py`<br>• `src/srs_agent/tools/{discover_workspace,render_chart,stat_tools}.py`<br>• `src/srs_agent/safe_sql.py` | 1. 标准时间四元组（同 `domain_id` 帧时隙单调锚定 `ts_epoch_ms` + 对外原生整秒 `wall_time_hms` `'HH:MM:SS'` + `radio_time_label`，报告不拼假毫秒）及 `uwTime` 解析改写提示；<br>2. **`v1.yaml` 全链路零冲突动态消费**：默认激活带 `code_ref` 的 `CODE_AGENT` 哨兵、标量/`main_flat` 与 `v_l1_srs_arrays`（`list_transform`）统一先掩码原始哨兵再乘 `scale`、**全仓清理 `cheReliaRho / 32767.0` 存量二次缩放与 `discover_workspace.py:320` 过时提示**（同步对齐 `test_causal_deep_dive.py`）、已缩放列标注原始/物理双口径提示、移除 `skills.py` 硬编码 `scale=null`、`validator.py` 强检 `CODE_VERIFIED`、`crystallizer.py` 支持 `array_families`、残余 `UNMAPPED_FIELD` 仅对 `>=16-bit` 极值（剔除 `-1/255` 并清理 `metrics.py:159`/`verifier.py:109` 硬编码 `255`）做双峰哨兵兜底；<br>3. 入库物化 `sounding_round_id` + `v_l1_ue_sounding_round`（含本地存量老 Parquet 缺列兼容回退 + 防行膨胀 + 同带宽 `INV-7` 极差突变防稀释告警）与 `[0..K-1]` 动态全流感知；<br>4. `emit_chart` 每序列独立 `2,500` 点保极值直出 + 4 流同图叠加（破除 50 行截断）；<br>5. `domain_workflow` 100% 透传 SPF / 2D 时频热力图 / 15 图 L1+L2 套图。 |
| **Wave 2：<br>`Verifier 3.0` 无感双账本与脏证据作废** | • `src/srs_agent/schemas.py`<br>• `src/srs_agent/tools/registry.py`<br>• `src/srs_agent/tools/drilldown_and_sql.py`<br>• `src/srs_agent/verifier.py`<br>• `src/srs_agent/agent/synthesizer.py` | 1. 证据池 `SUPERSEDED_TAINTED` 脏统计自动作废与黑名单；<br>2. 绑定词法语境的 `QueriedEntityWhitelist`（保真实 `crnti`/时间戳/`101小区` 前置实体名零误删，防帧号整数掩护 `3次/3个小区/15个用户` 计数词幻觉）+ 小分组（`<=8` 行）同列成对差值自动预注册（含 `dBm → dB` 量纲转换）；<br>3. 合成器切换为自然中文直写 + 后台 `<5ms` 双账本静默对齐核验；<br>4. 保底摘要与表格 100% 中文化（清零英文 SQL `purpose`）。 |
| **Wave 3：<br>分段因果深挖探针、双模边界门控与 `FocusState 2.5`** | • `src/srs_agent/tools/causal_probes.py` *(新增)*<br>• `knowledge_assets/field_catalog/signal_chain_ontology.yaml` *(新增)*<br>• `src/srs_agent/agent/memory.py`<br>• `src/srs_agent/agent/investigator.py`<br>• `src/srs_agent/agent/critic_gate.py`<br>• `src/srs_agent/agent/harness_nodes.py` | 1. `ContrastAnchor` 与三大同锚点探针（现象定锚、跨层/子维拆解、$t_0$ 参数开关剥离 + 基于 Parquet 元数据预裁剪的 4,186 列伴随跳变提取）；<br>2. `signal_chain_ontology.yaml`（含 6 类因果角色、5 条物理不变量、4 类指标极性 `better_direction` 与双场景工程死区）与语义感知 `BoundaryMode` 双模门控（区分表内因子二选一定论 vs 表外归因设问触发物理证伪与 `BOTH_REFUTED` 双证伪，兼容多样化口语问法）；<br>3. `FocusState 2.5` 跨轮锚点/双臂硬锁继承、弹性 `4→7` 步软着陆与表内实测线索驱动的 `next_mining_leads`。 |

---

## 第 7 章 `V-63 ~ V-75` 架构演进与实现对齐记录

第 0~6 章保留 `v7.1` 冻结设计原貌。自 `V-63`（Wave 3 合入）至 `V-73`（架构合规加固与前置模块化收口），再到 `V-74 / V-75`（`v7.2` Phase 1 & Phase 2 全量落地 [`docs/13`](./13_V72_HARNESS_UNBINDING_AND_DEEP_MINING_SPEC.md) `OPT-01 ~ OPT-14`），经多轮实网验收与用户拍板，下列架构演进与实现对齐已全部落地并成为当前生产契约（详目参见 [`docs/06_VERIFICATION_ISSUES_AND_CHANGELOG.md`](./06_VERIFICATION_ISSUES_AND_CHANGELOG.md)）：

| 演进领域 | 原设计方案（第 1~6 章） | `V-63 ~ V-73` 拍板与现网实现对齐 | 核心落盘模块 |
| :--- | :--- | :--- | :--- |
| **步数预算与回环补偿** | `base_steps=4` 弹性扩至 `7` 步 | 升级为扁平标准预算 **`v70_max_steps_standard = 8`** / `v70_max_llm_calls_standard = 12`（`DEEP_DIVE`：`12` / `16`），并增加门禁有效回环补偿 **`loopback_bonus = +2`**（每次 Critic Gate 有效回环追加 `+2` 步与 `+2` 次 LLM 调用，`STANDARD` 上限 1 次、`DEEP_DIVE` 上限 2 次），根治门禁补查触发假性 `BUDGET_FREEZE` | [`config.py`](../src/srs_agent/config.py)、[`investigator.py`](../src/srs_agent/agent/investigator.py) |
| **方案 B：显式未清洗 vs 净均值对照豁免** | `INV-2` 一律拦截含哨兵未清洗均值 | 保持常规问句污染均值与 dBm 裸 `AVG()` 100% 强拦截；当用户显式要求对比“未清洗原始 vs 清洗后净均值”时，`_check_inv2_sentinel_and_dbm` 通过 `is_explicit_raw_vs_clean_comparison_question` 放行带哨兵警示标注的对照列 | [`critic_gate.py`](../src/srs_agent/agent/critic_gate.py)、[`verifier.py`](../src/srs_agent/verifier.py) |
| **确定性保底表格表头** | 纯中文保底表 | 保持用户拍板的**英文 5 列表头** `Metric \| Value \| Unit \| Provenance \| Sample N`（指标内容与边界说明 100% 中文化、严禁英文 SQL `purpose` 泄露，修复前端 Provenance 截断与 Value 换行） | [`synthesizer_post.py`](../src/srs_agent/agent/synthesizer_post.py)、[`synthesizer.py`](../src/srs_agent/agent/synthesizer.py)、[`styles.css`](../src/srs_agent/app/static/styles.css) |
| **`ueSymPos` 亚时隙精度、三模变点检测与多 `crnti` 扫描** | 仅 `symIdx` 与单变点 `anchor_anomaly_window` | 1. 晋升 `ueSymPos` 为 `VERIFIED` `TIME_COORD` 一等公民，结合全域整秒边界区间标定与模 1024 `SFN / Subframe / Slot` 展示实现亚时隙精确对齐；<br>2. `anchor_anomaly_window` 升级为**三模检测**：`SINGLE_CHANGEPOINT` / `PERIODIC_INTRA_FRAME_MUTATION` / `NO_SIGNIFICANT_MUTATION`（退化锚点清空 `changepoint_wall_hms`、无伪 `t0` 竖线、不污染 `active_contrast_anchor` 且在 `scan_t0_switches_and_comutations` 返回 `NO_CHANGEPOINT_ANCHOR`）；<br>3. 支持多 UE 数据集按 `crnti` 独立扫描变点、`bfgain_stream_spread_db` 展开、防止劫持显式平稳标量 L1 列；全量探针与联合序列统一采用 **`(first, min, max, last)` 四元组保极值降采样** | [`time_align.py`](../src/srs_agent/data/time_align.py)、[`causal_probes.py`](../src/srs_agent/tools/causal_probes.py)、[`l1_srs/v1.yaml`](../knowledge_assets/field_catalog/l1_srs/v1.yaml) |
| **`15/30/60/120 kHz SCS` 全链路参数化** | 多处默认按 30 kHz（20 slots/帧） | 全链路端到端参数化 `15 / 30 / 60 / 120 kHz SCS`：`resolve_session_scs_khz` 优先按数据集级 `dataset_id` 解析（修复混合 SCS A/B），`srs_period_slots = 40 * slots_per_subframe`（40/80/160/320），`FREQ_RB` 热力图分桶与前端轴格式化同步按 `bucket_slots` 动态缩放，Verifier 补全四档 NR 帧/时隙常量 | [`duckdb_session.py`](../src/srs_agent/data/duckdb_session.py)、[`etl_srs.py`](../src/srs_agent/data/etl_srs.py)、[`render_chart.py`](../src/srs_agent/tools/render_chart.py)、[`chart_spec.py`](../src/srs_agent/reporting/chart_spec.py)、[`echarts_shared.js`](../src/srs_agent/app/static/echarts_shared.js) |
| **`waveform_suite` 领域套图** | 第 1.1 节蓝图规划 | 已完整实现于 `run_stat_tool(op="domain_workflow", workflow="waveform_suite")`（别名 `waveform` / `multi_stream_waveform` / `vector_waveform`）：支持多小区 × 4–8 空间流（同时兼容平铺 `v_l1_srs_valid` 与折叠 `v_l1_srs_arrays` LIST 列）、`ts_epoch_ms` 连续轴、独立配额四元组保极值降采样、`scs_khz` 与分小区/分流核验 Claim | [`stat_workflows.py`](../src/srs_agent/tools/stat_workflows.py)、[`stat_tools.py`](../src/srs_agent/tools/stat_tools.py) |
| **第 6 在线原语 `request_clarification`（HITL）** | 5 个探索工具 + `propose_conclusion` | 补齐第 6 在线原语 `request_clarification(question, options, reason, missing_slot)` 并注册进 `V70_TOOL_SCHEMAS`；在 `v70_tool_executor_node` 接入 LangGraph 原生 `interrupt()`（透传 `GraphInterrupt`）与离线/非可运行态 `WAITING_HITL` 回退，支持 `Command(resume=...)` 回执与 `graph.py` 结构化澄清响应 | [`investigator.py`](../src/srs_agent/agent/investigator.py)、[`v70_executor_node.py`](../src/srs_agent/agent/v70_executor_node.py)、[`graph.py`](../src/srs_agent/agent/graph.py) |
| **Critic Gate 科学门禁加固** | `INV-1 ~ INV-7` 基础实现 | 1. 恢复 `docs/09` 混合天线形态 `1T4R`/`2T4R` 轮发去重硬门禁 **`INV-3_SOUNDING_ROUND_DEDUP`**（配套 `_snapshot_workspace_metadata` 轻量 `ueLayerNum` 快照）；<br>2. 收紧单数据集 `CAUSAL_ATTRIBUTION` `INV-3` 豁免仅限三大时序突变探针；<br>3. 通过 `is_carried_confounder_audit_applicable` 按指标族与子集条件精确限定跨轮 `INV-3` 继承；<br>4. 为 Layer B Skeptic Critic 增设 `remaining_time > 25s` 保护 | [`critic_gate.py`](../src/srs_agent/agent/critic_gate.py)、[`harness_nodes.py`](../src/srs_agent/agent/harness_nodes.py) |
| **`Verifier 3.0` 与合成器 `V-73` 红线收紧** | 初始双账本核验 | 1. 修复 `v70_synthesizer_node` 未回写 `assembled_context` 的状态裂脑漏洞（纯 JSON-native，保持 `STRICT_MSGPACK` 0 B stderr）；<br>2. 彻底封堵空实体/空时间桶绕过（`wall_time_hms`/`HH:MM`/`cell_key`/`bwpId`/`symIdx`/`ktcIdx`/`ambr`/`resourceId`/`frmNum`+`sfn`/`radio_slot`/Markdown 表格列）；<br>3. 将盲目 `p < 0.05/0.01/0.001` 放行收紧为对照账本真实 `p_value`/`mw_p`/`ks_p` 核验，收紧 `(1)` 列表序号、`win:1sec_scope` 与无符号差值同单位/同族校验，移除旧 `/ 32767` 豁免；<br>4. 落实 `docs/10:39` 反过拟合净化（零 Holdout 题号硬编码、保留合法双峰 RF P50、通用反算术 dBm 均值守卫）与清洗后二次重验 | [`verifier.py`](../src/srs_agent/verifier.py)、[`synthesizer.py`](../src/srs_agent/agent/synthesizer.py)、[`harness_nodes.py`](../src/srs_agent/agent/harness_nodes.py) |
| **规范共享 `echarts_shared.js` 与 Decision 3A / 4A** | `index.html` 与 `chart_html.py` 各自维护 ECharts 渲染逻辑 | 1. 抽取规范单源 [`echarts_shared.js`](../src/srs_agent/app/static/echarts_shared.js)（由 `/static/echarts_shared.js` 提供并由 `chart_html.py` 内联），消除 ~1,100 行重复 JS，修复 `export-html` 下 **Decision 4A** `normalized_with_raw_labels` 原始数值+单位 Tooltip 与 15/60 kHz `FREQ_RB` 热力图 X 轴分桶一致性；<br>2. 落地 **Decision 3A** 工作台 `[联合图 (AMBR) \| 自定义分析图 (N)]` 双源切换器（含流式 SSE 中途切换）与 **Decision 4A** `>=20x` 跨量纲柱状图自动双 Y 轴 / Small Multiples / 归一化保护 | [`echarts_shared.js`](../src/srs_agent/app/static/echarts_shared.js)、[`chart_html.py`](../src/srs_agent/reporting/chart_html.py)、[`index.html`](../src/srs_agent/app/static/index.html)、[`chart_custom.py`](../src/srs_agent/reporting/chart_custom.py) |
| **前置核心模块拆分（`V-73b`）** | 单文件超长模块（`chart_spec.py` / `harness_nodes.py` / `synthesizer.py`） | 保持 100% 既有导入符号与测试 monkeypatch 向后兼容，完成首轮解耦：[`chart_custom.py`](../src/srs_agent/reporting/chart_custom.py)、[`v62_legacy_nodes.py`](../src/srs_agent/agent/v62_legacy_nodes.py)、[`synthesizer_post.py`](../src/srs_agent/agent/synthesizer_post.py) | [`chart_custom.py`](../src/srs_agent/reporting/chart_custom.py)、[`v62_legacy_nodes.py`](../src/srs_agent/agent/v62_legacy_nodes.py)、[`synthesizer_post.py`](../src/srs_agent/agent/synthesizer_post.py) |

### 7.1 `v7.2` Phase 1 & Phase 2（`V-74` / `V-75`，对齐 [`docs/13`](./13_V72_HARNESS_UNBINDING_AND_DEEP_MINING_SPEC.md) `OPT-01 ~ OPT-14`）演进对齐

遵循 [`docs/13_V72_HARNESS_UNBINDING_AND_DEEP_MINING_SPEC.md`](./13_V72_HARNESS_UNBINDING_AND_DEEP_MINING_SPEC.md) 将上层脚手架从“代答铁轨”退回“安全防撞护栏”，Phase 1（`V-74`）与 Phase 2（`V-75`）已完成全部 14 项架构重构（`OPT-01 ~ OPT-14`）：

| `v7.2` 演进域 | 对应 `docs/13` 优化项 | 现网落地契约（`V-74` + `V-75`） | 核心落盘模块 |
| :--- | :--- | :--- | :--- |
| **5 节点单脑直出与双态探索松绑** | `OPT-01`、`OPT-03`、`OPT-04`、`OPT-06`、`OPT-14`（`V-74`） | 1. **严守 5 节点 LangGraph 拓扑零新增节点**；扩展 `propose_conclusion` 由 `v70_investigator` 直接输出四段式因果骨架（`phenomenon_and_scope` / `causal_chain_steps` / `eliminated_hypotheses` / `companion_leads_and_boundary`）与 `draft_report_markdown` / `draft_chat_summary`，`v70_synthesizer` 主路径退居 **`0` 次额外 LLM 调用** 的核验装订器（`TurnMetrics` 拆分统计 `investigator_llm_calls` 与 `synthesizer_repair_llm_calls`）；<br>2. 删除 `inv_steps_now >= 2 and has_chart_now` 硬催收口，改为双态分级引导 `build_v72_pacing_footer`；<br>3. 清零单题后置删数补丁（`_collect_om01_excluded_crntis` / `_filter_unrequested_bimodal_power_median` / `_extract_bt10_forbidden_coord_cols`），算子入口以 `catalog.is_non_physical_field()` 净源、SQL AST 经 `extract_sql_scope_from_ast()` 自描述，小样本 `REFUTED` 通过 `resolve_target_small_n_claim` 精准绑定目标分组 `PremiseVerdict.verified_claim_id` | [`investigator.py`](../src/srs_agent/agent/investigator.py)、[`harness_nodes.py`](../src/srs_agent/agent/harness_nodes.py)、[`v70_executor_node.py`](../src/srs_agent/agent/v70_executor_node.py)、[`synthesizer.py`](../src/srs_agent/agent/synthesizer.py)、[`critic_gate.py`](../src/srs_agent/agent/critic_gate.py)、[`graph.py`](../src/srs_agent/agent/graph.py) |
| **靶向四红线 Verifier 与单句手术刀降级** | `OPT-05`（`V-74`） | 收束至 A（哨兵污染/裸 dBm 黑名单）/ B（带物理量纲与业务计数断言及极性）/ C（核心实体 ID 真实性）/ D（`InBoundaryGuard`）四类高危真值红线，释放无害段序号/3GPP 常量/合法墙钟跨度；输出句级 `offending_sentences` 并通过 `apply_surgical_sentence_degradation` 仅剔除或对齐违规单句、100% 保留其余有效因果段落（5 列保底表仅用于 LLM 离线/空响应硬熔断） | [`verifier.py`](../src/srs_agent/verifier.py)、[`verifier_legacy.py`](../src/srs_agent/verifier_legacy.py)、[`synthesizer.py`](../src/srs_agent/agent/synthesizer.py) |
| **`deepseek-reasoner` 双档路由与静态 Prompt `-43.6%` 瘦身** | `OPT-08`（`V-75`） | 1. 字节锁定 `build_static_system_prompt()` 从 `14,380` 瘦身至 **`8,113` 字符（`-43.6%`）**；<br>2. 新增 `SRS_LLM_REASONING_MODEL`（默认回退 `llm_model`）、`SRS_LLM_REASONING_TIMEOUT_S=120.0` 与 `is_reasoning_model()`，`DEEP_DIVE` 路由推理模型、`STANDARD` 保持默认对话模型；<br>3. `llm/client.py` 自动省略推理模型不支持采样参数，`_sanitize_messages_native` 仅对最后一条 `role == "user"` 之后的轮内 `assistant(tool_calls)` 完整保活 `reasoning_content` 并防 HTTP 400 误降级 `json_codeact`；轮末 `_trim_v70_checkpoint_messages` + `PRAGMA secure_delete=ON` 保障 SQLite 检查点 **`0 B`** 残留 | [`config.py`](../src/srs_agent/config.py)、[`llm/client.py`](../src/srs_agent/llm/client.py)、[`investigator.py`](../src/srs_agent/agent/investigator.py)、[`harness_nodes.py`](../src/srs_agent/agent/harness_nodes.py)、[`graph.py`](../src/srs_agent/agent/graph.py) |
| **`v_focus_cohort`、`HypothesisLedger` 与通用 `population_scope`** | `OPT-02`、`OPT-09`、`OPT-10`（`V-75`） | 1. 在 `ClaimableMetric` / `VerifiedClaim` 新增 `population_scope`（`FULL_MOUNT` / `SUBSET_FILTERED`）与 `scope_source_layer`，**100% 删除 `_WEAK_FIELD_SUBSET_QUERY_RE`**，经 `classify_sql_population_scope` + `detect_conditional_subset_query` 实现任意物理列跨层子集通用治理（`preSinr`/`usrRsrp`/`taValue`/`srsUeNiDb` 4/4 一致）；<br>2. 新增声明式 `CohortRecipe`（AST 防注入 `validate_cohort_where_sql`）与零拷贝 `:memory:` 视图 `v_focus_cohort` / `v_focus_segment_window`，支持渐进收窄与正交话题无损归档/重激活；<br>3. 新增三元组 `HypothesisLedger`（`confirmed_chain` / `ruled_out_branches` / `open_questions`）替代 220 字截断摘要并纳入 `STRICT_MSGPACK` 白名单 | [`schemas.py`](../src/srs_agent/schemas.py)、[`focus_cohort.py`](../src/srs_agent/agent/focus_cohort.py)、[`memory.py`](../src/srs_agent/agent/memory.py)、[`duckdb_session.py`](../src/srs_agent/data/duckdb_session.py)、[`drilldown_and_sql.py`](../src/srs_agent/tools/drilldown_and_sql.py) |
| **初筛雷达边界 `drilldown_candidates`** | `OPT-07`（`V-75`） | 明确“宏算子初筛雷达 + 自由 `run_sql` 深度解剖”边界：`anchor_detector`、`window_decomposer`、`t0_comutation_scanner`、`decision_stump_scan`、`co_moving_causal_scan` 与 `spf_audit`（残余 OFF > 5%）检出局部异常时输出结构化 `drilldown_candidates`，平稳阴性场景保持为空 | [`anchor_detector.py`](../src/srs_agent/tools/anchor_detector.py)、[`window_decomposer.py`](../src/srs_agent/tools/window_decomposer.py)、[`t0_comutation_scanner.py`](../src/srs_agent/tools/t0_comutation_scanner.py)、[`stat_tools.py`](../src/srs_agent/tools/stat_tools.py)、[`stat_workflows.py`](../src/srs_agent/tools/stat_workflows.py) |
| **`VERIFIED` 权威写保护、`catalog-gap-report` 与伴随双层隔离** | `OPT-11a`、`OPT-12`（`V-74`） | `crystallizer.py` 对手工 `status: VERIFIED` 标量与 `array_families` 实施 `CODE_AGENT` 防覆盖硬锁与 `conflict_report` 审计输出；交付 `srs-agent catalog-gap-report --emit-yaml-skeleton`；`scan_t0_switches_and_comutations` 显式隔离 `verified_comutations` 与 `unmapped_raw_leads` | [`crystallizer.py`](../src/srs_agent/knowledge/crystallizer.py)、[`gap_report.py`](../src/srs_agent/knowledge/gap_report.py)、[`t0_comutation_scanner.py`](../src/srs_agent/tools/t0_comutation_scanner.py) |
| **全仓单文件 `<= 2,500L` 模块化架构** | `OPT-13`（`V-75`） | 全仓 `src/srs_agent/` 所有 `.py` 文件收敛至 **`<= 2,500` 行**（纳入 Gate A 自动化守卫，零循环依赖、100% 兼容导出）：在 `V-73b` 基础上新增 12 个聚焦模块（`anchor_detector.py`、`window_decomposer.py`、`t0_comutation_scanner.py`、`stat_confounders.py`、`stat_workflows.py`、`focus_cohort.py`、`v70_executor_node.py`、`v62_legacy_helpers.py`、`verifier_legacy.py`、`waveform_extract.py`、`templates_l2_joint.py`、`chart_bar_scales.py`） | 全仓 `src/srs_agent/` |


