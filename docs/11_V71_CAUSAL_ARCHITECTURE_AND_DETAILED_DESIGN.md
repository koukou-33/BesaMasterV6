# 11. BesaMaster v7.1 智能体架构与工程详细设计：分段因果深挖 × 多粒度确定性底座 × 双模边界门控 × Verifier 3.0

版本基线：**v7.1 架构与详设定稿（基于 `v6.2` 与 `v7.0-Lean @ 1d2ee46` 实网对测复盘及研发/测试评审收敛）**  
运行环境约束：**本地 Windows 10/11 单进程极速运行（零 Docker、零文件锁、零宽表 OOM）** + **DeepSeek / 内网 OpenAI 兼容端点（KV Cache 静态前缀锁、单段响应 P50 ≤ 8~10s）** + **数据源聚焦 `L1 SRS + L2 537` 双源**  
配套测试与评测详设：[`docs/12_V71_CAUSAL_TEST_AND_EVAL_DESIGN.md`](./12_V71_CAUSAL_TEST_AND_EVAL_DESIGN.md)  
问题溯源与变更基线：[`docs/06_VERIFICATION_ISSUES_AND_CHANGELOG.md`](./06_VERIFICATION_ISSUES_AND_CHANGELOG.md)（`V-58`）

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
| **`ts_epoch_ms`** | `DOUBLE` | **仅限后台内部使用**：解析 `uwDate` + 整秒 `uwTime`（兼容跨午夜 `+86400000ms` 展开），并结合同秒内解绕后的 `(radio_slot - sec_first_slot) * slot_ms`（或 `tti`）生成严格单调递增的连续毫秒轴 | **仅用于后台时序保序、窗口切分（`BETWEEN t1 AND t2`）、跨层 `ASOF JOIN` 与 ECharts 防同秒叠点展开，不在报告正文中拼出假 `.mmm` 毫秒** |
| **`ts_rel_sec`** | `DOUBLE` | `(ts_epoch_ms - min_dataset_ts_epoch_ms) / 1000.0`，起点归零的连续相对秒数 | 后台持续时长计算、前后半段均分、变化率计算 |
| **`wall_time_hms`** | `VARCHAR` | 规范化 8 字符整秒墙钟 `'HH:MM:SS'`（如 `'01:33:52'`、`'10:11:21'`，对单数字小时补零保字典序，**100% 忠实于原始 CSV `uwTime`，不拼 `.mmm`**） | **墙钟字符串区间过滤及报告/摘要中的标准时刻表达（确保工程师回查 CSV 原表 100% 精确命中）** |
| **`radio_time_label`** | `VARCHAR` | 原生整秒墙钟 + 空口帧/时隙（或 TTI）双坐标：`'01:33:52 (SFN 198, Slot 4)'` | **报告突变点精确亚秒定位展示（用真实 `SFN/Slot` 表达秒内位置，不拼假毫秒）** |

**沙箱防错护栏（`safe_sql.py` / `drilldown_and_sql.py`）**：
- 在 SQL AST 预检中若检测到对 `uwTime` 调用 `CAST(... AS TIMESTAMP)`、`TRY_CAST(... AS TIMESTAMP)`、`STRPTIME(...)` 或 `DATE_TRUNC(..., uwTime)`，**不计入连续错误熔断次数**，直接返回确定性改写指令：`"视图已预置后台连续数值轴 ts_epoch_ms、相对秒 ts_rel_sec 与原生整秒墙钟列 wall_time_hms ('HH:MM:SS')，请直接使用它们排序或过滤，无需将无日期的 uwTime 转为 TIMESTAMP。"`

---

### 2.2 多物理粒度语义视图家族与内置“防稀释极差警报列”（根治 问题二）

在 `duckdb_session.py::open_session_duckdb` 中，废除“仅靠一张全扁平宽表混算一切”的做法，基于同一底层 Parquet 零内存拷贝暴露 **4 张语义明确的物理粒度视图**：

#### （1）`v_l1_ue_sounding_round`（新增核心视图：UE 轮发周期粒度，每轮发严格 1 行）
- **轮发周期主键定义**：
  - 在 5G NR SRS 中，同一用户的单次天线轮发（如 `1T4R` 分 4 个 Resource/周期轮发完 4 发射端口，或同帧多 Resource 捆绑）在窄时间窗内共享同一轮发组 `sounding_round_key = (dataset_id, cell_key, crnti, sounding_round_id)`（按同用户连续 SRS 资源周期自动分簇，同簇内 `resourceId` 互不重复且槽位间隔 `<= srs_period_slots`）。
- **视图输出列契约（防行膨胀 + 防均值稀释双保险）**：
  1. **消除 `1T4R vs 2T4R` 样本行数膨胀**：每个 `sounding_round_key` 严格聚合为 **1 行**。对于 `taValue`、`codeUsrSpfFlag`、`srsSpfSwitch`、`ueLayerNum`、`rxAntNum`、`bwpId`、`freqUserRbNum` 等 UE/轮发级状态，取该轮发有效状态值——统计 SPF 生效率或天选形态占比时，`1T4R` 与 `2T4R` 权重严格 1:1 公平对齐！
  2. **内置跨 Resource 防稀释极差警报列**：
     - `usrRsrp_round_dbm`: `rf_dbm_mean(usrRsrp)`（轮发线性平均功率）；
     - `usrRsrp_res_max_dbm`: `MAX(usrRsrp)`（最强 Resource 功率）；
     - `usrRsrp_res_min_dbm`: `MIN(usrRsrp)`（最弱 Resource 功率）；
     - **`usrRsrp_res_spread_db`**: `MAX(usrRsrp) - MIN(usrRsrp)`（同轮发跨 Resource 极差！）；
     - `active_resource_cnt`: `COUNT(DISTINCT resourceId)`；
     - `srsUeNiDb_round_dbm`、`srsUeNiDb_res_spread_db`、`preSinr_round_p50`、`preSinr_res_min`。
  - **防稀释硬门禁（Layer A `INV-7_SUBENTITY_DISPERSION_GUARD`）**：只要查询命中 `MAX(usrRsrp_res_spread_db) >= 6.0 dB`（或 `P90 >= 4.5 dB`），工具回执自动置顶醒目告警：`"【防稀释警报】检测到同轮发内不同 resourceId 间存在高达 {spread} dB 的严重功率分裂（全局均值已被稀释）！必须按 resourceId 分组查 v_l1_srs_resource 拆解各资源独立轨迹。"`

#### （2）`v_l1_srs_resource`（Resource / 空间流向量粒度，向下兼容别名 `v_l1_srs_valid`）
- **粒度主键**：`(dataset_id, cell_key, crnti, radio_slot, resourceId, symIdx)`。
- **动态全空间流 `[0..K-1]` 感知（废除 `[0..1]` 硬编码截断）**：
  - 连接初始化时自动扫描当前 Parquet 表头与非空统计，确定每个向量族（`instBfSinrGain[0..K-1]`、`postSinrPerUe[0..K-1]`、`portFreqRsrpUser[0..K-1]`、`cheReliaRho[0..K-1]`）的**真实活跃最大维数 `K`**（例如 4 流数据 `K=4` 即 `[0..3]`，8 流数据 `K=8`），写入 `Workspace Brief` 的 `Active Vector Dimensions`；
  - 视图内自动附带**跨流极差列**：`bfgain_stream_spread_db`（同记录有效流 `MAX - MIN`）与 `bfgain_min_stream_val`（短板流增益），确保第 `[2..3]` 高阶流掉底一眼可见！

#### （3）`v_l1_timefreq_ni`（时频干扰粒度）与 `v_l2_537_tti`（L2 调度 TTI 粒度，兼容别名 `v_l2_537_valid`）
- `v_l1_timefreq_ni`：暴露 `(cell_key, ts_epoch_ms, radio_slot, slotIdx, symIdx, ktcIdx, freqUserRbStart, freqUserRbNum, srsUeNiDb)` 及频域分段噪声关联，直供二维时频干扰分析与热力图；
- `v_l2_537_tti`：预置标准化单 TTI 双码字总字节 `tb_total_bytes = COALESCE(tb0TbByteLength, 0) + COALESCE(tb1TbByteLength, 0)`、瞬时谱效 `se_byte_per_rb = tb_total_bytes / NULLIF(allocRbNum, 0)`、归一化 `bler_pct`（统一转换至 `0~100%` 口径消除 `0~1` 与 `0~100` 混用）及标准时间四元组。

---

### 2.3 长尾列通用基带哨兵自动探测与证据池 `SUPERSEDED_TAINTED` 作废协议（根治 问题三）

1. **入库轻量 Profile 自动定点哨兵识别（覆盖未登记进字典的 4,186 长尾列）**：
   - 在 Parquet 入库后置扫描（`etl_srs.py`）及 `duckdb_session.py` 首次加载 Schema 缓存时，对未显式配置 `HUMAN / VERIFIED` 哨兵的整型/浮点物理列执行一次极速 `MIN / P50 / P95 / P99 / MAX` 扫描（利用 Parquet RowGroup Metadata + 采样 `<30ms`）：
   - **判定准则**：若某列存在取值精确命中常见基带 C 定点边界常量集 $\mathcal{S}_{\text{hw}} = \{255, 32767, -32768, 65535, -1, 2147483647, 4294967295\}$（如 `uint16` `0xFFFF = 65535`），且剔除该常量后的其余样本 `P99` 与该常量相差超过 `10×`（明显孤立断层双峰，且该列非常数枚举列），则自动将该值记入 `auto_detected_sentinels`：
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

#### （2）根治现网 5 处“外部 CodeAgent 写进 `v1.yaml` 但运行时未吃透”的断头路
1. **打通 `CODE_VERIFIED` / `source: CODE_AGENT` 哨兵自动准入（改造 `knowledge/catalog.py::get_sentinels_map`）**：
   - **现网痛点**：外部 CodeAgent 合入补丁强制标记 `status: CODE_VERIFIED` 且新增哨兵为 `source: CODE_AGENT, verified: false`，而现网 `get_sentinels_map()` 仅读取 `source == "HUMAN" or verified is True`，导致批量刷完源码后哨兵未在视图生效；
   - **`v7.1` 契约**：默认配置 `trust_code_agent_sentinels = True`，凡携带非空 `code_ref` 的 `CODE_AGENT` 哨兵与 `HUMAN` 哨兵一并在 `v_*_valid` 生效（四级优先级保持 `SESSION_EXCLUDE_VALUES > HUMAN > CODE_AGENT > AUTO_HEURISTIC`，`HUMAN` 严禁被覆盖；2.3 节的启发式双峰探测仅兜底仍处于 `UNMAPPED_FIELD` 的残余列）。
2. **打通视图层定点 `scale`（及可选 `offset`）自动物理换算 + 清除静态硬编码（改造 `duckdb_session.py` & `knowledge/skills.py`）**：
   - **现网痛点**：CodeAgent 写入 Q 格式缩放（如 `scale: 0.015625, unit: us`）后，现网 `v_l1_srs_valid` 仍输出未乘 `scale` 的原始整数，而 `get_field_unit()` 已返回 `'us'`，造成数值与物理单位错位；且 `skills.py` 硬编码了“`taValue/srsMaxTmDelay` 的 `scale=null`”静态文本；
   - **`v7.1` 契约**：在 `v_l1_srs_valid` / `v_l1_srs_resource` / `v_l1_ue_sounding_round` 中，严格按 **“先对 CSV 原始值匹配 `sentinels` 置 `NULL` $\rightarrow$ 再对 `scale not in (None, 1, 1.0)` 的列执行 `(TRY_CAST(raw AS DOUBLE) + COALESCE(offset, 0.0)) * scale`”** 投影出真实物理量（`v_l1_srs_raw` 始终保留未缩放的原始定点整数供核对源码）；同时全面移除 `skills.py` 中写死的 `scale=null` 文案，改为运行时动态读取 `v1.yaml`。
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
     - **Pass B — 4,186 列全表真实伴随跳变指标提取**：自动剔除全空列、零方差常数列及非物理封装/计数列（复用 4 层 `_is_non_physical_column` 过滤器排除 `tlv*_len`、`record_id`、单调时钟计数器，**完整保留已映射物理列及表内真实采集的未映射诊断列如 `dbgAgcGain`、`bfDagc`、`almnetBaseDagc` 等**），计算所有活跃列在 `[W_ref vs W_anom]` 的标准化跳变效应量（Robust Z-shift / Cliff's $\delta$ / 离散状态翻转率），同时计算**同小区同时段其他 `crnti` 用户**的共现变化率，如实返回 Top-20 真实伴随跳变指标与关键恒定不变量清单！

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

---

### 4.2 双模态越界门控（`BoundaryMode`）——严格落实“默认不越界，用户设问才核证”

在 `Node 1 (intake_guard)` 与 `Node 4 (critic_gate)` 联合运行确定性边界模式分类器 `classify_boundary_mode(question)`：

| 门控模式 | 激活判据 | Investigator 与 Synthesizer 强制行为契约 |
| :--- | :--- | :--- |
| **`STRICT_OBSERVABLE_ONLY`**<br>*(默认模式)* | 用户问句聚焦现象观察、变化趋势、指标拆解、伴随指标查找、Top-N 定位或常规原因拆解，**未在问句中显式引入表外模块或外部环境归因选项** | 1. **在已挂载表内挖到最深**：把表内可见的时间窗、子维度分裂（`resourceId` / `stream[0..3]` / `sym×RB` / `schRank` 分层）、$t_0$ 参数开关翻转审计结果及 4,186 列中同步跳变的已有指标全部提出来；<br>2. **绝对零越界猜测**：严禁猜测未挂载的数据表（如纯 537 下严禁猜 L1 BFGain/RSRP），严禁主动编造表外实体定性结论（如严禁主动写“终端低电量没电”、“基站前级 MARP 硬件损坏”、“建筑物转角遮挡”）。 |
| **`USER_TRIGGERED_HYPOTHESIS_AUDIT`**<br>*(用户触发模式)* | 用户问句显式提出越界归因假设、外部模块怀疑或二选一/多选一设问（命中如 `是不是...环境/遮挡/干扰`、`还是...引起`、`会不会是...MARP/前端/硬件/天馈/终端/没电`、`能直接定性...负收益吗`） | 1. 自动调用 `scan_t0_switches_and_comutations` 与横向多用户/天线/多径/表内诊断列扫描；<br>2. **物理一致性证伪（支持 `BOTH_REFUTED` 双证伪）**：逐项检验用户提出的每个选项与表内实测是否矛盾。若二选一（如“开关变化 vs 外界环境”）均被表内实测推翻，**必须在首段明确宣布两项均被实测数据排除（严禁凑合选一）**；<br>3. **客观陈述表内佐证与观测终点**：如实列出表内哪些已有指标支持或不支持用户怀疑（如多径 `srsMaxTmDelay`、多用户共现度、分天线 `isRsrp`、相干性 `cheReliaRho`、表内已有 `Dagc` 列是否有变化），并对超出 `L1 SRS + L2 537` 字段范围的部分客观声明“当前数据表不含该模块的直接观测字段，不做越界定论”。 |

---

### 4.3 `FocusState 2.5` 多轮分段接力记忆与弹性步数软着陆（根治 问题五 & 问题八）

1. **`FocusState 2.5` 强类型跨轮寄存器（扩展 `schemas.py::ActiveInvestigationPlan`）**：
   - `locked_arms: dict[str, str]`：当会话挂载 `Arm A / Arm B` 时，`open_session_duckdb` 与上下文装配器**引擎级常驻挂载双臂**；除非用户当轮显式声明“只看 A 组 / 单看某数据集”，任何口语追问（如*“这种情况下能直接定性开启特性导致负收益吗？”*）均 100% 强制携带双臂对比上下文；
   - `active_contrast_anchor: ContrastAnchor | None`：持久化上一轮已锁定的 `[W_ref, W_anom, t0]`；当下一轮发生同主线分段追问（如*“突变那段有什么指标一起变”*、*“有没有参数变化”*），自动将 `active_contrast_anchor` 注入为默认焦点对比窗（同时保留正交话题切换 `is_orthogonal_topic_switch` 自动归档清空机制，防局部窗口污染全局新问题）；
   - `active_sub_entities`: 记录已定位的焦点 `{cell_keys, crntis, anomalous_streams: [2, 3], anomalous_resource_ids: [2, 3]}`；
   - `verified_stage_ledger`: 记录前序分段已实证的层级结论摘要，实现分段递进不重查。
2. **状态驱动弹性步数预算与软着陆收口（`investigator.py`）**：
   - 常规查询 / 单段交互基础预算 `base_steps = 4`（借助同锚点向量化探针，单段通常 `2~3` 步即可把可见层挖透，耗时 `5~10s`）；
   - **有进展自动弹性扩容**：当本轮检测到① 跨层 `537 + SRS` 联动溯源、② 检出显著子实体分裂（`spread_db >= 6 dB`）需继续拆解、③ 多子问复合盘点尚未全部覆盖、或 ④ `audit_confounders` 检出混杂需分层验证，且本轮未出现重复查询指纹时，引擎自动将有效步数上限扩容至 **`7` 步**（`DEEP_DIVE` 模式上限 `12` 步）；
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
   - **第二道：查询结果集实体与坐标白名单放行（`QueriedEntityWhitelist`）**
     - 在 `drilldown_and_sql.py` 与 `stat_tools.py` 执行工具查询时，引擎自动提取本次返回结果集中真实出现的标识与坐标值——包括 **`crnti`（如 `10001, 10002, 10003`）、`cell_key` / `logicCellId`、`ambr`、`resourceId`、`bwpId`、`symIdx`、`ktcIdx`、`wall_time_hms` / `uwTime`（原生整秒如 `01:30:45`、`01:33:52`）、`frmNum (SFN)`、`radio_slot`、`tti`、`file_row_id`**——写入本轮 `QueriedEntityWhitelist`；
     - 当这些数值在报告中作为实体标识或时间/帧坐标出现（非后接 `dB / dBm / % / pp / Mbps` 等统计测量单位）时，**100% 合法放行，零误杀、零删除**；反之，任何**未出现在结果集白名单与用户原问句中**的捏造 `crnti`（如凭空编出 `10099`）仍会被精准拦截！
   - **第三道：活跃统计真值账本与极性对齐（`ActiveStatLedger`）**
     - 凡携带统计量纲（`dB`, `dBm`, `%`, `pp`, `Mbps`, `Byte/RB`, `Ts`, `μs`, `ms`, `s`, `倍`）或位于统计断言位置（均值、中位数、差值、占比、样本条数、翻转次数、相关性、效应量）的数值，必须在 `ActiveStatLedger` 中存在精确或标准四舍五入容差匹配项（沿用 `BUG-12` 量纲自适应容差：`<0.1 → max(1e-4, 5%)`，`<1.0 → max(0.006, 2%)`，`>=1.0 → max(0.06, 0.5%)`），且通过 `_check_directional_polarity()` 正负号与增减方向极性校验！
   - **第四道：默认模式越界猜测护栏（`InBoundaryGuard`）**
     - 当 `BoundaryMode == STRICT_OBSERVABLE_ONLY` 时，扫描是否存在越过当前挂载表范围的无依据猜测断言（例如纯 `537` 会话中擅自断言 `RSRP/BFGain/底噪` 变化，或默认模式下擅自定性“终端低电量/硬件损坏”），检出则触发定向剔除微修。

3. **极低频局部单句微修与 100% 纯中文保底**：
   - 首轮自然中文直写预计一次通过率 **`>= 95%`**；仅在真检出未锚定统计数、黑名单脏值或极性反转时（`< 5%`），才将违规的**单个句子及候选真值**发回做最多 1 次轻量微修；
   - **彻底根除英文 SQL `purpose` 兜底**：重构 `_build_deterministic_compact_chat_summary` 与 `build_universal_deterministic_fallback_report`，所有指标展示标签统一由 ` fields_catalog[col].zh_name + 统计口径中文名 + 分组键 ` 自动合成（如 `101_1 小区 TA 中位数 (P50)`），**物理禁止读取或展示英文 `sql_purpose` 字段**。

---

## 第 6 章 分波次落地路线与代码改动清单

采用**三波次平滑演进**，每波次独立可测、零破坏既有 259 项离线单测与安全沙箱防线：

| 波次 | 目标模块与文件清单 | 核心交付物 |
| :--- | :--- | :--- |
| **Wave 1：<br>多粒度防稀释底座、`v1.yaml` 零断层消费与无损数图双通道** | • `src/srs_agent/data/duckdb_session.py`<br>• `src/srs_agent/data/time_align.py` / `etl_l2_537.py` / `etl_srs.py`<br>• `src/srs_agent/knowledge/{catalog,validator,crystallizer,skills}.py`<br>• `src/srs_agent/tools/render_chart.py`<br>• `src/srs_agent/tools/stat_tools.py`<br>• `src/srs_agent/safe_sql.py` | 1. 标准时间四元组（后台 `ts_epoch_ms` 连续对齐 + 对外原生整秒 `wall_time_hms` `'HH:MM:SS'` + `radio_time_label`，报告不拼假毫秒）及 `uwTime` 解析友好改写提示；<br>2. **`v1.yaml` 全链路动态消费**：默认激活 `CODE_AGENT`（带 `code_ref`）哨兵、`v_*_valid` 先掩码原始哨兵再自动执行 `(raw + offset) * scale` 量纲还原、清除 `skills.py` 硬编码 `scale=null`、`validator.py` 强检 `CODE_VERIFIED`、`crystallizer.py` 支持 `array_families` + `UNMAPPED_FIELD` 残余列双峰哨兵兜底；<br>3. `v_l1_ue_sounding_round`（防行膨胀 + `usrRsrp_res_spread_db` 极差列）与 `[0..K-1]` 动态全流感知；<br>4. `emit_chart` 每序列独立 `2,500` 点保极值直出 + 4 流同图叠加（破除 50 行截断）；<br>5. `domain_workflow` 100% 透传 SPF / 2D 时频热力图 / 15 图 L1+L2 套图。 |
| **Wave 2：<br>`Verifier 3.0` 无感双账本与脏证据作废** | • `src/srs_agent/schemas.py`<br>• `src/srs_agent/tools/registry.py`<br>• `src/srs_agent/tools/drilldown_and_sql.py`<br>• `src/srs_agent/verifier.py`<br>• `src/srs_agent/agent/synthesizer.py` | 1. 证据池 `SUPERSEDED_TAINTED` 脏统计自动作废与黑名单；<br>2. `QueriedEntityWhitelist` 自动采集真实查出的 `crnti`、时间戳、`SFN`、小区号；<br>3. 合成器切换为自然中文直写 + 后台 `<5ms` 双账本静默对齐核验；<br>4. 保底摘要与表格 100% 中文化（清零英文 SQL `purpose`）。 |
| **Wave 3：<br>分段因果深挖探针、双模边界门控与 `FocusState 2.5`** | • `src/srs_agent/tools/causal_probes.py` *(新增)*<br>• `knowledge_assets/field_catalog/signal_chain_ontology.yaml` *(新增)*<br>• `src/srs_agent/agent/memory.py`<br>• `src/srs_agent/agent/investigator.py`<br>• `src/srs_agent/agent/critic_gate.py`<br>• `src/srs_agent/agent/harness_nodes.py` | 1. `ContrastAnchor` 与三大同锚点探针（现象定锚、跨层/子维拆解、$t_0$ 参数开关剥离 + 4,186 列伴随跳变全提取）；<br>2. `signal_chain_ontology.yaml` 与 `BoundaryMode` 双模门控（默认严守可见边界零猜测 vs 用户设问触发物理证伪与 `BOTH_REFUTED` 双证伪）；<br>3. `FocusState 2.5` 跨轮锚点/双臂硬锁继承、弹性 `4→7` 步软着陆与表内实测线索驱动的 `next_mining_leads`。 |
