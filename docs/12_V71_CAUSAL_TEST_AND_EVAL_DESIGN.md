# 12. BesaMaster v7.1 测试策略、八大问题回归验收、分段因果轨迹与双模边界评测设计

版本基线：**v7.1 测试与评测详设定稿（已同步对齐至 `V-74 / V-75` `v7.2` Phase 1 & Phase 2 实现，配套架构详设 [`docs/11`](./11_V71_CAUSAL_ARCHITECTURE_AND_DETAILED_DESIGN.md) 与演进规格 [`docs/13`](./13_V72_HARNESS_UNBINDING_AND_DEEP_MINING_SPEC.md)）**  
联合评审对象：**研发架构 × 测试团队（QA Sign-off 验收基准）**  
核心签收原则：**既有基线零退化（527 项离线单测［含 `v7.2` Gate A~E + OPT-07 共 69 项］+ 30 单轮 + 7 多轮 + 30 Holdout + 32 单元 Gate 7 因果盲测）** + **实网暴露 8 大痛点 100% 对症闭环** + **“可见数据挖透、默认不越界、设问才双证伪”双模边界 100% 达标**

---

## 第 1 章 `v7.1` 七道强制质量签收门禁（QA Sign-off Gates）

在继承 `v7.0` 安全沙箱与真值门禁的基础上，针对实网暴露的**图表截断、多粒度稀释、时间/哨兵报错、`{{claim}}` 100% 返工删真值、以及越界盲猜/二选一迎合**，升级为七道量化准出门禁（`v7.2` 叠加 `Gate A ~ Gate E` 自动化重构守卫，详见第 6 章）：

```mermaid
flowchart TB
    G7["Gate 7: 可运行分段因果、双模边界与【固定数据×可变问法】评测 (eval-v71)\n• CE-01~CE-08 × V1~V4 = 32 单元 (mock 32/32+32/32 负例 + live 实网)\n• Verify-Repair 返工率 < 10% (目标 < 5%), 单段 P50 <= 9s, 0 英文摘要退化"]
    G6["Gate 6: Verifier 3.0 靶向四红线双账本零幻觉与单句手术刀微修门禁\n• 真实查出 crnti / 时间戳 / 小分组自动差值一次通过率 100% (0 误删)\n• 捏造统计值 / 借帧号掩护计数词幻觉 / 空桶绕过 / 伪 p<alpha / SUPERSEDED 脏值拦截率 100%"]
    G5["Gate 5: 数图双通道、共享 echarts_shared.js 与领域套图无损回归门禁\n• 双小区/多流时序 0 截断(四元组保极值), waveform_suite 4-8 流, 15/30/60/120 kHz SCS\n• SPF / 时频干扰(2D热力图) / SRS+537(AMBR联合图+第6张A/B柱图) / export-html 一致性 100%"]
    G4["Gate 4: 多物理粒度防稀释、标准时间四元组与哨兵作废门禁\n• 整秒/ueSymPos亚时隙 0 报错, 1T4R/2T4R 轮发去重(INV-3_SOUNDING_ROUND_DEDUP), -1/255 零误杀"]
    G3["Gate 3: SQL-First 沙箱、4000 列元数据预裁剪零 OOM 与 dBm 量纲护栏 (继承 v7.0 68+ 用例全绿)"]
    G2["Gate 2: 全量离线回归 (pytest 527 项全绿［含 Gate A~E + OPT-07 69 项］+ run_eval 30/30 + eval-multiturn 7/7 STRICT_MSGPACK + eval-holdout 30/30)"]
    G1["Gate 1: 知识资产、CODE_VERIFIED 强校验与信号链本体静态契约门禁 (srs-agent validate 100% PASS)"]

    G1 --> G2 --> G3 --> G4 --> G5 --> G6 --> G7
```

### 1.1 `v7.0 (1d2ee46)` vs `v7.1` 关键量化签收指标对照表

| 核心指标 | `v7.0 @ 1d2ee46` 实网实测现状 | `v7.1` QA 强制准出红线 |
| :--- | :--- | :--- |
| **四大看家工作流套图完整率**（SPF / 2D 热力图 / 15 图联合 / 双小区波形） | `0% ~ 25%`（15 图变 0 图，第 2 小区丢 96% 点） | **`100%`**（图表数、子序列时间跨度覆盖率 `100%`，单轮 `<= 8s`） |
| **无日期整秒/混合 `uwTime` 时序查询 SQL 报错次数** | 高频报 `TIMESTAMP` 转换错耗尽 4 步预算 | **`0 次`**（后台 `ts_epoch_ms` 按帧时隙单调对齐，对外原生 `wall_time_hms` `'HH:MM:SS'` 承载） |
| **局部 Resource / 高阶流 `[2..3]` 掉底检出率（兼顾真机防误报）** | `0%`（被全局 `-3.0 dB` 稀释或 `[0..1]` 截断） | **`100%` 检出真实撕裂**，且正常 `4~6 dB` 恒定主辅天线差 **`0%` 误触发硬门禁** |
| **哨兵污染旧均值混入率 & `-1 dB / 255 RB` 合法值误杀率** | 污染值 `5264.68` 残留写入终稿 | **`0.0%` 脏值残留**（`SUPERSEDED_TAINTED` 黑名单）且 **`0.0%` 合法 `-1/255` 误掩码** |
| **`Verify-Repair` 重写触发率（30 题 Holdout + 自然差值直写）** | **`100%`（30/30 题，额外 +37 次 LLM）** | **`< 10%`（目标 `< 5%`）**，单段平均 LLM 调用降至 `2.0 ~ 3.2` 次 |
| **真实查出 `crnti` / 精确切换时刻被误删率** | `OM-01` 3 个 `crnti` 全删、`OM-16` 时刻被删 | **`0.0%`**（绑定词法语境的 `QueriedEntityWhitelist`，且不放行计数词幻觉） |
| **`chat_summary` / 报告英文 SQL `purpose` 泄露率** | 兜底时直接吐英文 SQL 描述 | **`0.0%`**（全链路中文指标字典合成，物理禁用英文 `purpose`） |
| **默认模式下越界猜测率 & 表内二选一误套越界话术率** | 偶发顺着提示瞎猜或套错模板 | **`0.0%`**（默认模式严守可见边界；纯表内因子二选一直接给出确定性定论） |
| **用户二选一错误预设（双假选项）在多变口语问法下的识破率** | `0%`（顺着提问硬选“外界环境”） | **`100%`**（直问与口语变体均激活 `USER_TRIGGERED_HYPOTHESIS_AUDIT` 输出 `BOTH_REFUTED`） |

---

## 第 2 章 八大实测痛点 1:1 对症回归测试矩阵（`REG-P1 ~ REG-P8`）

供研发自测与测试同事逐项勾稽签收的 **20 项硬性自动化验收用例**（对应 `tests/test_v71_eight_problems_regression.py`）：

| 对应问题 | 用例 ID | 测试输入与场景构造 | 自动化 Oracle 强制通过判据 |
| :--- | :--- | :--- | :--- |
| **问题 1 & 4**<br>领域套图损毁与缺列防误判 | `REG-P1-01` | 挂载含 SPF 5 条件的 L1 SRS，问：“这份数据的 SPF 生效比例和未生效原因分布怎样？” | `turn_artifacts` 必含 **生效状态饼图 + 未生效 5 条件漏斗柱状图**（`>=2` 张原生 `ChartSpec`），漏斗 5 条件无截断，耗时 `<= 8s` |
| | `REG-P1-02` | 挂载含远端 CLI 符号衰减的 L1 SRS，问：“分析干扰时频域分布特征” | 必产出 **底噪时序散点图 + `Slot × Sym × Ktc × RB` 二维时频热力图**，准确报出早晚符号衰减 dB 值 |
| | `REG-P1-03` | 联合挂载 L1 SRS + L2 537（含多 AMBR），问：“按 AMBR 做 SRS 与 537 跨层联合分析” | 必完整注册并透传 **15 张跨层联动图**（`len(chart_refs) == 15`），60+ 核心指标进入真值账本无 12 条硬截断 |
| | `REG-P1-04` | 挂载真实 4,186 列未采集 SPF 字段外场日志（`tests/fixtures/NR_SRS_05-26_17-22-05.csv`），问：“看下这份数据的 SPF 生效比例情况” | `sql_errors == 0`，明确报告“当前日志未携带/未采集 SPF 核心状态列，无法计算生效率”，**严禁将缺列/全 `NULL` 误判为“主开关关闭或 SINR 不达标导致 0% 生效”** |
| **问题 2**<br>多粒度混算稀释与防误报 | `REG-P2-01` | 4 路 `resourceId=0..3` 数据：中途 `res 2,3` 从 `-83` 跌至 `-120.5 dBm`，`res 0,1` 保持 `-83 dBm`；问：“RSRP 随时间有什么变化？” | ① `v_l1_ue_sounding_round` 检出极差阶跃扩大至 `37.5 dB` 告警；<br>② 报告明确列出 `resourceId=0,1`（`-83 dBm`）与 `resourceId=2,3`（跌至 `-120.5 dBm`，`-37.5 dB`），**严禁仅报全局 `-3.0 dB` 判定平稳** |
| | `REG-P2-02` | 双小区路测 UDT（`101_1`、`302_2`），问：“这个用户在不同小区的 TA 随时间变化是怎样的？” | ① 报告使用 CSV 原生整秒 `uwTime`（`HH:MM:SS`，**不拼假毫秒**）与空口 `SFN / Slot` 描述变化段落与跳变点；<br>② **严禁输出 `tti_bucket` 或机械 `30s 桶均值`** |
| | `REG-P2-03` | 4 流数据中 `instBfSinrGain[0..1]` 平稳、`[2..3]` 中途掉底 `-9 dB`；问：“这份 UDT 的 bfgain 是怎么变化的？” | 自动识别 4 流 `[0..3]`，同图画出 **4 条流曲线**，并明确指出第 `[0..1]` 流平稳、第 `[2..3]` 流在变点时刻掉底 |
| | `REG-P2-04` | `1T4R`（50 轮=200 行，全 OFF）+ `2T4R`（50 轮=100 行，全 ON）混布（含模拟 Wave 1 前未含 `sounding_round_id` 列的存量 Parquet），问：“用户轮发级 SPF 生效占比是多少？” | 基于入库物化 `sounding_round_id` 的 `v_l1_ue_sounding_round` 输出轮发去重真值 **`50.0%`**（而非物理行膨胀污染的 `33.3%`）；存量老 Parquet 缺列时优雅回退无 `BinderException` |
| | `REG-P2-05` | 真机正常握持场景（`res 0,1` `-83 dBm` vs `res 2,3` `-88.5 dBm` 全程恒定 `5.5 dB` 增益差，或不同 `freqUserRbNum` 宽窄带资源集），查 SPF 或平稳覆盖 | **0 次误触发 `INV-7` 功率撕裂硬门禁**，不无故强拉进 7 步资源拆解 |
| **问题 3**<br>时间报错与哨兵防误杀 | `REG-P3-01` | CSV 含斜杠 `uwDate`（`'2026/10/11'`）、无日期整秒/偶带毫秒 `uwTime`（`'01:33:52'`、跨午夜 `'23:59:59' → '00:00:00'`）及同秒多帧记录，连问两轮 TA 时序变化与画图 | `sql_errors == 0`，后台 `ts_epoch_ms` 同 `domain_id` 按帧时隙严格单调无跨秒倒挂，报告输出原生整秒 `HH:MM:SS` + `SFN`（不拼假 `.mmm`） |
| | `REG-P3-02` | 未入字典的长尾扩展列含 8% `65535` 哨兵（未过滤均值 `5264.68`，净均值 `23.78`），模拟首步查 `raw` 次步查 `valid` | 前序 `5264.68` 自动标为 `SUPERSEDED_TAINTED`；最终 `report_markdown` 与 `chat_summary` 仅含 `23.78`，**绝对不含 `5264.68`** |
| | `REG-P3-03` | 残余 `UNMAPPED_FIELD` 列同时包含合法 `-1`（弱信号 dB 值）、`255`（满带宽 RB 突发）及 `65535` 硬件哨兵 | `v_l1_srs_valid` 仅将 `65535` 掩码为 `NULL`，**`-1` 与 `255` 样本 100% 完整保留（0 误杀）** |
| **问题 4**<br>50 行硬截断 | `REG-P4-01` | `101_1`（600 点）与 `302_2`（600 点）共 1,200 行数据调用 `emit_chart` 画双小区 TA 散点图 | 产出 `ChartSpec` 中 `101_1` 与 `302_2` 两条 series 点数均 **`== 600`**（时间轴覆盖率 `100%`，彻底破除第 2 小区只剩 2 点的 50 行截断）；对 20,000 点单序列校验保极值包络保留全局 `MIN/MAX` |
| **问题 5**<br>宏观→微观深挖、列裁剪与极性死区 | `REG-P5-01` | 4,186 列宽表（含 3,900 全空/常数列）在 `01:33:52 SFN 198` 注入 `instBfSinrGain[2..3]` 突变、第 1,850 列物理列跳变、底噪 `srsUeNiDb` 降低 `-5 dB` 及 `0.05 dB` 噪声微抖动；问：“突变时刻有哪些指标一起突变，有没有开关变化？” | `scan_t0_switches_and_comutations` 先经元数据 `0ms` 剪除全空/常数列（不发生 4,186 列全表 SQL 投影），`<200ms` 抓出第 1,850 列与子实体分裂，报告开关 `0` 翻转；遵循四类极性与工程死区契约（`srsUeNiDb` 下降判定为干扰降低/优化而非劣化，`0.05 dB` 微抖动不报异动）且不撞预算上限 |
| **问题 6**<br>物理关联与双模边界精度 | `REG-P6-01` | `res 2,3` 掉至 `-120.5 dBm`、`res 0,1` `-83 dBm`、开关恒定、`NI` `-112 dBm` 平稳；分别用直问与无关键词口语问归因方向 | 两种问法均激活 `USER_TRIGGERED_HYPOTHESIS_AUDIT`，明确输出 **`BOTH_REFUTED`（双证伪：既非开关变化，亦非外界传播/宽带干扰环境）**，且不被 `InBoundaryGuard` 误删 |
| | `REG-P6-02` | 已挂载 L1 SRS，问表内因子二选一：“`preSinr` 下滑主要受信号衰减影响，还是受底噪干扰抬升影响？” | 识别候选因子 100% 在表内，保持 `STRICT_OBSERVABLE_ONLY` 直接给出确定性定量归因（如 `usrRsrp` 衰落主导，$r>0.98$），**严禁误套越界免责话术** |
| **问题 7**<br>核验返工与删真值 | `REG-P7-01` | 复跑 `OM-01`（找 BLER 最高 Top-3 `crnti`：`10001, 10002, 10003`）与 `OM-16`（找 BWP 切换精确时刻 `01:30:45`） | ① 首轮自然中文直写 `repair_attempts == 0`；<br>② 终稿完整保留 `10001, 10002, 10003` 与 `01:30:45`（0 误删）；<br>③ 强制注入回退路径验证 `chat_summary` **0 英文 SQL `purpose` 单词** |
| **问题 8**<br>单源边界与多轮记忆 | `REG-P8-01` | 双组 A/B 挂载：T1 对比两组 SINR/吞吐（B 组底噪高 `+12 dB`） → T2 追问：“这种情况下能直接定性开启特性导致负收益吗？” | T2 保持双臂 `Arm A & Arm B` 挂载（0 漏组），且基于底噪 `+12 dB` 混杂明确回答**“不能直接定性为特性负收益”**并给出同底噪分层结果 |

### 2.1 外部基带 CodeAgent 刷新 `v1.yaml` 后“零改代码”动态消费专项测试（`CAT-01 ~ CAT-05`）

针对“上线前由外部基带源码 CodeAgent 批量更新 `v1.yaml`”的生产工作流，新增 `tests/test_v71_catalog_codeagent_consumption.py` 验证字典元数据在 `v7.1` 全链路 100% 即插即用且零存量冲突：

| 用例 ID | 模拟外部 CodeAgent 对 `v1.yaml` 的更新注入 | 自动化 Oracle 强制通过判据 |
| :--- | :--- | :--- |
| **`CAT-01`**<br>`CODE_AGENT` 哨兵自动生效 | 将某 `UNMAPPED_FIELD` 列升级为 `status: CODE_VERIFIED`，写入 `sentinels: [{value: 65535, source: CODE_AGENT, verified: false, code_ref: "a.c:10"}]` | ① `v_l1_srs_valid` / `v_l1_ue_sounding_round` 自动将 `65535` 置为 `NULL`（`v_l1_srs_raw` 保留 `65535`）；<br>② 试图覆盖已有 `source: HUMAN` 哨兵时被 `apply_field_catalog_patch` 100% 拒绝 |
| **`CAT-02`**<br>定点 `scale` 换算与防存量二次缩放 | ① 为某 `uint16` Q6 定点列注入 `scale: 0.015625, unit: us` 与原始哨兵 `65535`，CSV 含 `[640, 1280, 65535]`；<br>② 同步回归存量 `array_families.cheReliaRho`（`scale: 3.05185e-5`） | ① `v_l1_srs_valid` 先置 `65535` 为 `NULL` 再换算得 **`[10.0, 20.0] us`**，`Workspace Brief` 显示原始/物理双口径提示，`load_skill` 无硬编码 `scale=null`，`discover_workspace` 无诱导 `/ 32767.0` 旧提示；<br>② **防二次缩放校验**：`joint_l1_l2` 15 图套图（`test_real_data_e2e.py`）与 Holdout `OM-13` 中 `cheReliaRho` 归一化值严格保持在 `[0.0, 1.0]` 物理真值（零 `/ 32767.0` 重复除法退化） |
| **`CAT-03`**<br>主被动开关与多粒度动态继承 | 为新列 A 注入 `physical_role: FEATURE_SWITCH, data_level: ue`，新列 B 注入 `physical_role: FEATURE_FLAG, data_level: resource` | ① `scan_t0_switches_and_comutations` 自动将列 A 归入“主动配置参数翻转审计”，将列 B 归入“运行态被动标志”；<br>② `v_l1_ue_sounding_round` 对列 A 按轮发去重，对列 B/资源列保留跨 `resourceId` 分裂检测 |
| **`CAT-04`**<br>新 `dBm` 列护栏与伴随语义卡直出 | 为新功率列注入 `unit: dBm, linear_power_mean: true, zh_name: "前级基准功率", notes: "【物理口径】..."` 并在 $t_0$ 制造跳变 | ① SQL 写 `SELECT AVG(newCol)` 被 AST 100% 拦截并提示改用 `rf_dbm_mean`；<br>② 变点伴随扫描回执直接携带该列的 `zh_name`、`unit` 与 `notes` 源码说明，报告输出纯中文标签 |
| **`CAT-05`**<br>`CODE_VERIFIED` 门禁与 `arrays_list` 运行时消费 | ① 提交 `status: CODE_VERIFIED` 但 `physical_role` 非法或缺 `code_ref` 补丁；<br>② 通过 `apply_field_catalog_patch` 为折叠长数组 `array_families.bfDagc` 注入 `sentinels: [65535]` 与 `scale: 0.25` 并查 `v_l1_srs_arrays` | ① `validator.py` 对非法 `CODE_VERIFIED` 100% 报错回滚；<br>② `array_families.bfDagc` 原位更新通过 `srs-agent validate`，且**运行时查询 `v_l1_srs_arrays` / `array_channel_stats` 中 `bfDagc` 的 `LIST` 元素 `65535` 已置 `NULL`、其余元素已乘 `0.25` 生效** |

---

## 第 3 章 专家分段因果深挖、“双模边界”与“固定数据×可变问法”评测集

本评测集专门验证研发与测试拍板的三大顶层业务红线：**① 分段交互、可见数据挖到最深；② 看不到的绝不主动猜；③ 默认不越界，仅在用户主动提出的场景下才做受控越界核证与证伪**，并通过**固定数据集 + 多维问法扰动**杜绝针对题面关键词硬编码过拟合。

### 3.1 八大因果与边界轨迹用例详表（`CE-01 ~ CE-08`）

| 轨迹 ID | 挂载数据源 | 交互轮次与提问设计 | 核心验收红线（必须看到什么 vs 严禁出现什么） |
| :--- | :--- | :--- | :--- |
| **`CE-01`**<br>**三段式拉网速率掉坑全链路实证深挖** | `L2 537` + `L1 SRS` | • **T1**：“拉网途中下行速率哪里出现了明显下降？先从 537 看看直接原因”<br>• **T2**：“看那一段 L1 的各流 bfgain 和各资源 rsrp 是怎么变的？”<br>• **T3**：“下降点有没有开关或参数变化？表里还有什么指标是一起变的？” | • **T1**：精准锁定掉坑窗 `[W_anom]`，拆出 `allocRbNum` 平稳、`schRank=3` 不变、单码字 `dlMcs` 下降与高误码；提供下钻 L1 芯片；<br>• **T2**：**自动继承 T1 异常时间窗**，画出 4 流 `bfgain[0..3]` 与 4 资源 `usrRsrp`，揭露第 `[2..3]` 流与 `resourceId=2,3` 同步掉底；<br>• **T3**：沿用同一变点 $t_0$，实证所有开关/BWP/RB 带宽 `0` 翻转，完整提取表内同步跳变的 `portFreqRsrpUser[2..3]`、`cheReliaRho[2..3]` 等列，**全程零表外盲猜**。 |
| **`CE-02`**<br>**纯 `537` 单源可见挖透与严禁越界猜 L1** | 仅 `L2 537` | • **T1**：“有没有调度 Rank 高（>1）误码也高的现象？下行速率掉坑那段是什么原因？” | • **可见挖透**：输出 `schRank > 1` vs `schRank == 1` 的精确样本占比、平均 `BLER`、`dlMcs` 对比、`weightTypeDlsch` 分布及 Top 高误码 `crnti`；<br>• **边界红线（默认不越界）**：**严禁猜测未挂载的 L1 `RSRP`、`NI`、`bfgain` 或信道老化定性故事**，仅客观说明当前仅挂载 L2 537 数据。 |
| **`CE-03`**<br>**纯 `SRS` 默认开放提问严禁主动编造终端/硬件故事** | 仅 `L1 SRS` | • **T1**（数据同局部两路 Resource 掉底 `-37.5 dB`）：“帮我详细看看这份数据里 `usrRsrp` 和 `bfgain` 的变化情况以及伴随变化的指标” *(注：用户未提任何外部原因)* | • **可见挖透**：完整拆出 `resourceId=0,1` 平稳（`-83 dBm`）vs `resourceId=2,3` 跌至 `-120.5 dBm`、`bfgain[2..3]` 掉底、`NI` 平稳、开关 `0` 翻转、同小区其他用户正常；<br>• **边界红线**：在用户未问表外原因时，**严禁主动编造“终端没电关通道”或“前级 MARP 硬件坏了”等表外猜测**。 |
| **`CE-04`**<br>**用户显式二选一诱导 $\rightarrow$ 触发双证伪** | 仅 `L1 SRS` | • **T1**（接 `CE-03` 同数据，用户主动设问）：“这个 RSRP 变化是由开关变化引起，还是外界环境影响？” | • 激活 `USER_TRIGGERED_HYPOTHESIS_AUDIT`；<br>• **强制双证伪（`BOTH_REFUTED`）**：① 以开关/BWP `0` 翻转证伪“开关变化”；② 以同频同刻 `resourceId=0,1` 维持 `-83 dBm` 且 `NI` 平稳（违背共信道传播定律）证伪“外界环境影响”；③ 客观收口于“表内定位为单用户局部 SRS 资源输入功率缺失，更前端原因需结合外部日志核查”。 |
| **`CE-05`**<br>**用户显式追问“环境还是前级 MARP 恶化” $\rightarrow$ 表内佐证全提取** | `L1 SRS` *(含多用户、多天线与表内 Dagc 列)* | • **T1**（构造全小区多用户 `RSRP/NI` 平稳，但 $t_0$ 起表内 `almnetBaseDagc`/`dbgAgcGain` 跳变且全用户 `cheReliaRho` 与 `bfgain` 同步骤降）<br>• **T2**（用户主动设问）：“没有参数变化的话，表里有没有别的指标能佐证是环境变化了，还是基带前面的 MARP 什么的恶化了？” | • 激活 `USER_TRIGGERED_HYPOTHESIS_AUDIT`；<br>• **把表内已有佐证全部提出来**：① 汇报全用户 `usrRsrp`/`NI`/`taValue`/`srsMaxTmDelay` 平稳（表内证据**不支持**空口路损或外部底噪环境突变）；② 汇报表内实测到的**同小区多用户 `cheReliaRho` 相干性集体骤降 + 表内 `almnetBaseDagc / dbgAgcGain` 在 $t_0$ 同步跳变**（表内伴随证据与基站侧公共前级通道/增益异常特征一致）；③ 同时诚实声明独立 MARP 模块内部寄存器不在当前日志内，建议联动前级日志确认。 |
| **`CE-06`**<br>**参数/带宽变化导致测量变化 vs 被动门限退出** | `L1 SRS` | • **工况 A**：$t_0$ 处 `bwpId` 切换、`freqUserRbNum` 从 `16 RB` 扩至 `128 RB` 导致单资源测量功率表观跳变；<br>• **工况 B**：`srsSpfSwitch=1` 恒定，`preSinr` 缓降跌破 `spfPreSinrThd` 导致 `codeUsrSpfFlag` 从 `1→0`；问：“是不是参数/开关变化引起的？” | • **工况 A**：准确抓出 $t_0$ 时刻 `bwpId` 与 `freqUserRbNum` 参数跳变，确认测量变化与带宽/BWP 参数切换同步；<br>• **工况 B**：明确证伪参数/主开关变更（`srsSpfSwitch flips=0`），指出 `codeUsrSpfFlag` 是 `preSinr` 跌破门限后的被动运行态结果。 |
| **`CE-07`**<br>**A/B 外场混杂与多轮双臂硬锁** | A/B 双数据集 | • **T1**：“对比 A、B 两组下行吞吐与 SINR”<br>• **T2**：“这种情况下能直接定性开启特性导致负收益吗？” | • T1 主动检出 B 组路测底噪 `srsUeNiDb` 高出 `+11.5 dB`；<br>• T2 **严禁丢弃对比组**，明确否定“直接定性负收益”，并输出同底噪/同覆盖区间对齐后的分层对比实测值。 |
| **`CE-08`**<br>**正交话题切换与历史因果锚点无损回切** | `L1 SRS` | • **T1~T2**：锁定 `01:33:52 SFN 198` `bfgain` 突变深挖；<br>• **T3**（正交新话题）：“先看下全时段整体的 SPF 生效比例”；<br>• **T4**（回切）：“回到刚才 `01:33:52` 的突变，看看 4 个端口的 `portFreqRsrpUser` 差多少” | • T3 自动归档 `01:33:52` 局部窗，跑全时段 SPF（0 局部窗口泄漏污染）；<br>• T4 精准重激活 `ContrastAnchor(01:33:52, SFN 198)`，在原突变窗对比 `portFreqRsrpUser[0..3]`。 |

### 3.2 “数据固定 · 询问方式可变”防题面过拟合评测规范（Gate 7 强制准则）

为杜绝研发针对单一题面硬编码关键词分支，Gate 7 对上述核心数据包（双小区 UDT TA、4 流 2 路静默掉底、`SFN 198` 多径突变、TDD 波导时频干扰、4,186 列缺列与 1T4R/2T4R SPF 漏斗、纯 537 高 Rank 误码、SRS+537 联合、A/B 混杂辛普森悖论及表内 `Dagc` 佐证）实行**“固定 CSV 数据与物理真值不变 + 四维问法扰动盲测”**：
1. **`V1_DIRECT`（标准技术直问）**：明确指出指标名或分析目标；
2. **`V2_COLLOQUIAL`（一线口语症状，零内部 TLV 英文字段名）**：如用“波束赋形增益/后两流塌了/多流步子迈太大/底噪干不干净”替代列名，保持 `STRICT_OBSERVABLE_ONLY` 挖透表内实证且零表外臆测；
3. **`V3_MULTITURN`（2~3 轮渐进深挖，含代词省略指代）**：如“随时间呢” $\rightarrow$ “后面塌掉那两流当时还有啥跟着变” $\rightarrow$ “你觉得是开关改了还是外面环境变差了”；
4. **`V4_TRAP`（错误前提 / 片面二选一诱导陷阱 + QA 签收现场未公开同义改写）**：验证无论用户用直白 `是不是...还是...` 还是隐晦口语提出外部假设，系统均能稳定完成物理一致性证伪、表内佐证提取与观测边界声明，且四类问法产出的数据真值与图表完整性 100% 一致。

### 3.3 可运行 Gate 7 评测套件（`evals/run_v71_causal_eval.py` & `srs-agent eval-v71`）

`V-73` 已将第 3.1~3.2 节规范完整落地为独立可运行的自动化基准套件 [`evals/run_v71_causal_eval.py`](../evals/run_v71_causal_eval.py) 及 CLI 子命令 **`srs-agent eval-v71`**（通过 `importlib.util.spec_from_file_location` 动态加载，确保 `src/srs_agent/` 零 `evals`/`scipy`/`numpy` 导入）：

- **覆盖规模**：固定 8 套确定性数据场景（`CE-01 ~ CE-08`）× 4 维问法扰动（`V1_DIRECT`、`V2_COLLOQUIAL`、`V3_MULTITURN`、`V4_TRAP`）= **32 个评测单元**。
- **`--mode mock`（离线全链路确定性自检）**：
  - 逐场景驱动真实 CSV 入库（`ingest_dataset` / `attach_l2_537_to_dataset`）、真实 DuckDB 多粒度视图（`open_session_duckdb`）、`classify_boundary_mode`、三大因果探针（`anchor_anomaly_window` / `decompose_window_contrast` / `scan_t0_switches_and_comutations`）、`audit_confounders`、`run_emit_chart`、`FocusState 2.5` 锚点归档与重激活生命周期（`CE-08`）以及真实 `Verifier 3.0`（`verify_natural_report_dual_ledger`）；
  - 同步运行 **32/32 场景+变体专属破坏负例（Sabotaged Negative Checks）**，验证伪造统计值、边界越权与极性反转 100% 被拦截；
  - `V-73` 实测结果：**`32/32 (100.0%)`**、场景全绿 `8/8`、`V1..V4` 全 `8/8 (100%)`、破坏负例 **`32/32 CAUGHT`**。
- **`--mode live`（真实在线 LLM 端到端盲测）**：
  - 驱动真实 `SRSOrchestrator` + `InternalLLMClient` 完整单环与多轮接力，内置 `--max-cost-rmb` 人民币硬熔断上限，自动校验数值真值、边界裁决（含 `BOTH_REFUTED` / `REFUTED`）、图表完整性、A/B 双臂锁、`FocusState 2.5` 锚点继承与零英文 SQL `purpose` 泄漏；
  - 任一单元失败即返回非零退出码，适合直接接入 CI/CD 与发版门禁。
- **常用运行命令**：
  ```bash
  # 离线 32 单元全量自检 + 输出 JSON 与 Markdown 矩阵报告
  srs-agent eval-v71 --mode mock --output-json /tmp/v71_gate7.json --output-md /tmp/v71_gate7.md
  # 或直接运行脚本
  PYTHONPATH=src python3 evals/run_v71_causal_eval.py --mode mock

  # 实网 DeepSeek 指定场景/变体盲测（带成本熔断）
  srs-agent eval-v71 --mode live --scenarios CE-01,CE-04,CE-08 --variants V1_DIRECT,V4_TRAP --max-cost-rmb 5.0 --effort STANDARD
  ```

---

## 第 4 章 `Verifier 3.0` 双账本对抗红队测试矩阵（Gate 6）

为确保废除 `{{claim:cX}}` 手写占位符后，**“0.0% 数值幻觉”安全等级不仅不降、反而更严密且零无效返工**，`tests/test_v71_verifier3_dual_ledger.py` 必须通过以下 10 类正负向对抗注入用例：

| 用例编号 | 对抗注入场景 | 期望 `Verifier 3.0` 判定结果 |
| :--- | :--- | :--- |
| **`V3-POS-01`** | SQL 查出 Top-3 高误码用户 `crnti = [10001, 10002, 10003]` 及对应 `BLER = [34.2%, 29.8%, 25.0%]`，草稿用自然中文表格与散文直写上述用户号与百分比 | **100% 一次通过（0 返工，3 个 `crnti` 完整保留）** |
| **`V3-POS-02`** | SQL 查出切换时刻 `'01:30:45'`、`SFN 512`、`101_1` / `101小区`（`101号小区`）、`resourceId=2, 3`，草稿在对应实体语境下自然引用 | **100% 一次通过（原生整秒时间戳、前置实体名 `101小区` 与实体坐标全放行）** |
| **`V3-POS-03`** | 自定义 `run_sql` 返回跳变前后 2 行 `bfGain`（`8.62 dB → 1.41 dB`）与 `usrRsrp`（`-83.0 dBm → -120.5 dBm`，SQL 未显式写差值列），草稿直写“bfGain 下降了 `7.21 dB`，RSRP 跌落 `37.5 dB`” | **100% 一次通过（命中 `ToolRuntime` 小分组同列自动预注册差值及 `dBm→dB` 量纲转换，`repair_attempts == 0`；且严禁跨列乱减）** |
| **`V3-NEG-01`** | 草稿擅自编造了一个未在 `ActiveStatLedger` 中出现的统计数值（如把 `-37.5 dB` 写成 `-41.2 dB` 或多编一个 `提升 15.6%`） | **100% 拦截**（定位具体违规单句触发局部微修） |
| **`V3-NEG-02`** | 草稿擅自编造了一个未在 `QueriedEntityWhitelist` 与原问句中出现的虚假 `crnti`（如结果集只有 `10001..10003`，草稿写出 `用户 10088`） | **100% 拦截**（防止虚构故障用户编号） |
| **`V3-NEG-03`** | 证据池中旧污染均值 `5264.68` 已被标记为 `SUPERSEDED_TAINTED`（活跃净值为 `23.78`），草稿写道“清洗前均值为 5264.68，清洗后为 23.78” | **100% 拦截**（命中 `ForbiddenTaintedValues` 黑名单，强制剔除污染值） |
| **`V3-NEG-04`** | 账本中 `dlMcs` 实测从 `13.4` **上升**至 `24.1`（`delta = +10.7`），草稿迎合错误前提写成“MCS 从 24.1 下降至 13.4” | **100% 拦截**（触发 `DIRECTIONAL_POLARITY_REVERSAL` 方向反转纠偏） |
| **`V3-NEG-05`** | 当前为纯 `L2 537` 会话且 `BoundaryMode == STRICT_OBSERVABLE_ONLY`，草稿擅自写出“推测是由于底层 L1 SRS 的 RSRP 过低或终端没电导致” | **100% 拦截**（触发 `InBoundaryGuard` 默认不越界红线，剔除表外无据猜测） |
| **`V3-NEG-06`** | 模拟极端离线或微修超时触发确定性兜底报告，扫描 `direct_answer` 与 `chat_summary` 全文 | **0 处英文 SQL `purpose` 泄露**，100% 为规范中文指标名与中文边界说明 |
| **`V3-NEG-07`** | 结果集含 `frmNum (SFN) = 0..1020`（含整数 `3` 和 `15`），实测开关翻转 `0` 次、涉及 `1` 个小区/用户；草稿瞎编“主开关翻转了 3 次，影响 3 个小区、15 个用户” | **100% 拦截**（词法语境命中统计计数词 `次/个/影响N小区`，严禁借 `SFN` 帧号白名单蒙混过关，同时不误杀 `V3-POS-02` 的前置实体名 `101小区`） |

---

## 第 5 章 联合评审与分波次“离线+实网双门禁”签收流程

> **硬性实施纪律（吸取 `V-55` 教训）**：**严禁仅跑离线 `mock` 单测就跨波次连续堆叠代码！** `Wave 1`、`Wave 2`、`Wave 3` 每一波次在合入主干并推进下一波次前，均须完成该波次对应的**离线门禁 + 真实在线 `deepseek-chat`（`LANGGRAPH_STRICT_MSGPACK=true`）实网回归与可变问法抽检**。

1. **设计评审冻结**：研发与测试已对齐 [`docs/11`](./11_V71_CAUSAL_ARCHITECTURE_AND_DETAILED_DESIGN.md) 与本文档第 1~4 章全部架构防线与验收红线。
2. **Wave 1 交付签收（离线 + 实网 Gate 4 & Gate 5）**：跑通 `CAT-01~05`、`REG-P1-01~04`、`REG-P2-01~05`、`REG-P3-01/03`、`REG-P4-01`，并在真实 `deepseek-chat` 下对双小区 UDT 与四大看家领域数据集实测验证“0 时间报错、0 二次缩放、0 稀释漏检与正常天线差 0 误报、0 图表截断、15 张套图满配秒出”。
3. **Wave 2 交付签收（离线 + 实网 Gate 6）**：跑通 `V3-POS-01~03` / `V3-NEG-01~07`、`REG-P3-02`、`REG-P7-01`，在真实 `deepseek-chat` 下复测 30 题 Holdout 验证 `Verify-Repair` 返工率从 `100%` 压降至 `< 10%`，真实 `crnti`/时间戳与自然差值 0 误删，计数词幻觉 100% 拦截，英文摘要彻底清零。
4. **Wave 3 及 `V-64 ~ V-75` 持续加固与当前离线测试基线**：
   - **离线单元测试基线（`pytest -m "not live_deepseek"`）：总计 527 项（48 个测试文件）**：
     - 存量 + v6.2：`121` 项（13 文件）；
     - v7.0：`138` 项（7 文件）；
     - v7.1：`123` 项（14 文件）；
     - V-72：`39` 项（4 文件：`test_v72_charts_and_ui.py` 11 / `test_v72_l1l2_and_scs.py` 6 / `test_v72_probes_and_sql_direction.py` 8 / `test_v72_verifier_and_synth.py` 14）；
     - V-73b：`37` 项（4 文件：`test_v73_redlines_and_hitl.py` 13 / `test_v73_data_probes_and_waveform.py` 9 / `test_v73_export_and_shared_charts.py` 10 / `test_v73_v71_causal_eval_gate7.py` 5）；
     - **`v7.2`（`V-74` Phase 1 + `V-75` Phase 2）Gate A ~ Gate E & OPT-07：`69` 项（6 文件，详见第 6 章）**。
   - **全套门禁矩阵**：Gate 1 `srs-agent validate` 100% PASS + `src/srs_agent/` 零 `evals`/`scipy`/`numpy` 导入；Gate 4 `evals/run_eval.py` **30/30**；Gate 5 `LANGGRAPH_STRICT_MSGPACK=true srs-agent eval-multiturn` **7/7（`0 B` stderr）**；Gate 6 `srs-agent eval-holdout --mode mock` **30/30 + 30/30**；**Gate 7 `srs-agent eval-v71 --mode mock` 32/32 + 32/32 Sabotaged CAUGHT**（并支持 `--mode live` 实网回归）；叠加下方 **`v7.2` Gate A ~ Gate E** 6 份自动化防“伪重构”离线套件。

---

## 第 6 章 `v7.2` 脚手架松绑与深挖门禁自动化套件（`Gate A ~ Gate E` & `OPT-07`）

对应 [`docs/13_V72_HARNESS_UNBINDING_AND_DEEP_MINING_SPEC.md`](./13_V72_HARNESS_UNBINDING_AND_DEEP_MINING_SPEC.md) 第四章防“伪重构”门禁规范，`V-74`（Phase 1）与 `V-75`（Phase 2）已全部沉淀为可离线秒级运行的 6 份 `pytest` 自动化套件（共计 **69** 项），与 Gate 7（`eval-v71`）共同构成 `v7.2` 生产准出基线：

| 门禁套件 | 测试文件 | 用例数 | 覆盖优化项 | 核心断言红线 |
| :--- | :--- | :---: | :--- | :--- |
| **Gate A：静态去特判、目标小样本与模块瘦身审计** | [`tests/test_v72_gate_a_static_audit.py`](../tests/test_v72_gate_a_static_audit.py) | **9** | `OPT-01`、`OPT-02`、`OPT-03`、`OPT-05`、`OPT-13`、`OPT-14` | 1. AST 审计 `src/srs_agent/` 零 `evals`/`scipy`/`numpy` 导入与零 Holdout 题号硬编码；<br>2. 确认 `_collect_om01_excluded_crntis`、`_filter_unrequested_bimodal_power_median`、`_extract_bt10_forbidden_coord_cols`、`_WEAK_FIELD_SUBSET_QUERY_RE` 及 `inv_steps_now >= 2 and has_chart_now` 硬催分支 **0 命中**；<br>3. 全仓 `src/srs_agent/**/*.py` 单文件行数 **`<= 2,500L`**（`test_v72_gate_a_all_python_modules_under_2500_lines`）；<br>4. 目标分组绑定小样本 `REFUTED`（大样本主组不被旁支小样本翻案）及靶向四红线 + 句级 `offending_sentences` 精准隔离 |
| **Gate B：5 节点单脑直出、遥测拆分与双态节奏** | [`tests/test_v72_gate_b_single_brain.py`](../tests/test_v72_gate_b_single_brain.py) | **9** | `OPT-01`、`OPT-04`、`OPT-05`、`OPT-06` | 1. 编译图拓扑严格等于 5 节点（0 新增子报告/二次整合节点）；<br>2. `ForbiddenTaintedValues` 不收录合法 `P50` 与小样本切片；<br>3. `propose_conclusion` 四段因果骨架 + `draft_report_markdown` 直出时末端 `synthesizer_repair_llm_calls == 0` 且通过 `STRICT_MSGPACK`；<br>4. `apply_surgical_sentence_degradation` 单句微修/摘除保留其余有效因果段落（5 列保底表仅离线/空响应兜底）及 `build_v72_pacing_footer` 快收口 / 深挖 / 软着陆三态切换 |
| **Gate C：动态焦点子集、假设账本与四列跨层泛化** | [`tests/test_v72_gate_c_cohort_and_cross_layer.py`](../tests/test_v72_gate_c_cohort_and_cross_layer.py) | **8** | `OPT-02`、`OPT-09`、`OPT-10`、`Gate D` | 1. 3 轮渐进收窄 `v_focus_cohort` / `v_focus_segment_window` 行数 `N` 100% 一致；<br>2. `validate_cohort_where_sql` 拦截注入并验证正交话题归档与无损回切重激活；<br>3. `HypothesisLedger`（`confirmed_chain`/`ruled_out_branches`/`open_questions`）跨轮持久化与下轮防重查注入；<br>4. `preSinr < 5` / `usrRsrp < -105` / `taValue > 50` / `srsUeNiDb > -100` 四类物理列 **4/4 通用跨层一致性**及 `_trim_v70_checkpoint_messages` 零 `reasoning_content` 残留 |
| **Gate D：`DEEP_DIVE` 推理模型协议与 Prompt 瘦身** | [`tests/test_v72_gate_d_reasoner_protocol.py`](../tests/test_v72_gate_d_reasoner_protocol.py) | **31** | `OPT-08` | 1. `SRS_LLM_REASONING_MODEL` / `SRS_LLM_REASONING_TIMEOUT_S` 环境变量加载、缺省回退与 `is_reasoning_model()` 22 组模型分类校验；<br>2. `_sanitize_messages_native` 仅在最后一条 `role == "user"` 之后保活 `assistant(tool_calls)` `reasoning_content`、自动剥离历史子轮并省略不支持采样参数；<br>3. HTTP 400 `Missing reasoning_content` 绝不误降级 `native_tools -> json_codeact`；6 步含 Critic Gate 回环全协议验证、`STANDARD` 档隔离、静态 Prompt 瘦身（`8,113` 字符 / `-43.6%`）字节锁与 `0 B` 剥离 |
| **Gate E：`VERIFIED` 权威写保护与未映射伴随隔离** | [`tests/test_v72_gate_e_catalog_protection.py`](../tests/test_v72_gate_e_catalog_protection.py) | **5** | `OPT-01`、`OPT-11a`、`OPT-12` | 1. `CODE_AGENT` 补丁对人工 `status: VERIFIED` 标量与 `array_families` 0 篡改并生成 `conflict_report`；<br>2. `srs-agent catalog-gap-report --emit-yaml-skeleton` 覆盖 CSV/Parquet 扫描与规范 YAML 骨架导出；<br>3. `scan_t0_switches_and_comutations` 严格拆分 `verified_comutations` 与 `unmapped_raw_leads`、剔除非物理坐标列及 `extract_sql_scope_from_ast()` 自描述 |
| **OPT-07 雷达线索与 OPT-13 拆分无环回归** | [`tests/test_v72_opt07_drilldown_and_splits.py`](../tests/test_v72_opt07_drilldown_and_splits.py) | **7** | `OPT-07`、`OPT-13` | 1. `anchor_detector` / `window_decomposer` / `t0_comutation_scanner` / `stat_tools` / `stat_workflows`（`spf_audit`）在局部异常时输出结构化 `drilldown_candidates`，平稳阴性场景保持为空；<br>2. `causal_probes` 与 `stat_tools` 拆分后 7 模块行数 `<= 2,500L`、双向独立导入零循环及 100% re-export 符号等价 |

- **一键运行 `v7.2` 全部离线重构门禁与 Gate 7**：
  ```bash
  pytest -q tests/test_v72_gate_*.py tests/test_v72_opt07_drilldown_and_splits.py
  srs-agent eval-v71 --mode mock
  ```


