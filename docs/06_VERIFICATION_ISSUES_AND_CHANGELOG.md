# 5G NR SRS Agent（BesaMasterV6）实测验证问题与修改归档

本文档持续记录在真实基带 CSV 实测验证过程中发现的所有领域逻辑、可视化、交互体验与架构问题，以及对应的根因定位、修复方案、提交记录与回归测试用例。

---

## 变更总览索引

| 编号 | 发现日期 | 类别 | 问题摘要 | 修复提交 | 状态 |
| :--- | :--- | :--- | :--- | :--- | :--- |
| **V-01** | 2026-12-08 | 图表可视化 | 多小区散点图混画在同一坐标系，无法跨小区帧级同步对比 | `8cb0028` / `edc04fa` | 已修复并回归通过 |
| **V-02** | 2026-12-08 | 图表可视化 | 工作台 SPA 图表未按小区区分绘制（散点/CDF/热力图） | `edc04fa` | 已修复并回归通过 |
| **V-03** | 2026-12-08 | 图表时间轴 | 图表横轴显示原始 `radio_slot` 数值而非人类可读墙钟时间 | `edc04fa` | 已修复并回归通过 |
| **V-04** | 2026-12-08 | 意图与指标识别 | 指标别名无法识别（问“TA变化”误答 `usrRsrp`） | `edc04fa` | 已修复并回归通过 |
| **V-05** | 2026-12-08 | 知识资产与协作 | `l1_srs/v1.yaml` 缺少配套 README 指导 Code Agent 补全字段 | `e02c65b` | 已修复并回归通过 |
| **V-06** | 2026-12-08 | 工作台交互 | 缺少前端数据导入入口，需支持可视化目录浏览与本地文件上传 | `e02c65b` | 已修复并回归通过 |
| **V-07** | 2026-12-08 | 工作台布局 | 右侧图示与报告区占比过小，阅读与看图空间受限 | `e02c65b` | 已修复并回归通过 |
| **V-08** | 2026-12-08 | 图表交互 | 报告提示“可在图上框选”，但实际 ECharts 未开启横向框选与点击溯源 | `e02c65b` | 已修复并回归通过 |
| **V-09** | 2026-12-08 | 会话状态同步 | 切换会话时报告刷新但图表仍残留旧会话图片 | `649822d` | 已修复并回归通过 |
| **V-10** | 2026-12-08 | 指标提取防护 | 问句中提及 `crnti` 背景说明时把 `crnti` 误当成观测指标 | `3241391` | 已修复并回归通过 |
| **V-11** | 2026-12-08 | 变点算法与结论 | 突变点仅报前后均值差 `delta`，未说明何时（时间/SFN）、哪小区、如何变化及同帧小区对照 | `3241391` | 已修复并回归通过 |
| **V-12** | 2026-12-08 | 多轮对话架构 | 多轮追问缺失会话上下文，追问“时间点是什么时候，变化是怎么样的”回退默认 `usrRsrp` | `3241391` | 已修复并回归通过 |
| **V-13** | 2026-12-08 | 时间过滤与变点鲁棒性 | 问句含时间限定（如“01:32:59 之后有几次突变，分别是什么，怎么变得”）输出空结果或未过滤时间 | `6b04d72` | 已修复并回归通过 |
| **V-14** | 2026-12-08 | 前端视觉与空间配比 | 压缩左侧会话与数据管理栏至 196px，扩大中间对话与右侧图表/报告空间，拆分设计系统 CSS 并支持拖拽分栏、富文本 Markdown 报告与深浅主题切换 | `d43b940` | 已修复并回归通过 |
| **V-15** | 2026-12-09 | `gemini-frontend-design` 深度打磨与浏览器多轮实测验收 | 安装官方 `gemini-frontend-design` skill，按规范重构全屏 1px 线框无嵌套卡片工作台（192px 紧凑侧栏 / 放大对话与右侧证据报告区），并完成 3 轮桌面深色/浅色与 `390×844` 移动端实测验收修复 | `06e7158` | 已修复并回归通过 |
| **V-16** | 2026-12-09 | 多文件入库阻塞与进度可视化 | 多个 CSV 文件同时导入时卡住且前端无进展提示；消除 `ProcessPoolExecutor` fork 死锁，新增非阻塞异步导入任务接口与前端实时进度条、逐文件状态及日志流 | `b0940c0` | 已修复并回归通过 |
| **V-17** | 2026-12-09 | 单数据集跨小区对比误判与同帧差距扫描 | 问“有101小区突变了，但是302小区没有突变的时间吗，或者二者差距较大”误报“A/B对比至少需要2份数据集”；新增跨小区对比意图护栏与同帧最大差距（`cross_cell_divergences`）扫描 | `b0940c0` | 已修复并回归通过 |
| **V-18** | 2026-12-09 | 时间解析鲁棒性（缺省秒补零） | 问“01:32之后”与“01:33之后”因缺少秒导致时间过滤失效并输出相同结果；升级支持 `HH:MM` 秒级可选自动补零 `:00`、全角冒号与中文时间写法 | `c8e46d5` | 已修复并回归通过 |
| **V-19** | 2026-12-09 | 未识别时间显式告警（杜绝静默降级） | 时间限定信息未被理解时直接沉默按全量数据输出；新增 `unparsed_time_warning` 与数据集覆盖时间提示，杜绝静默忽略时间条件 | `c8e46d5` | 已修复并回归通过 |
| **V-20** | 2026-12-09 | SPF 生效分析全链路漏斗可读性增强 | 存在流控且 `codeUsrSpfFlag` 部分为空时，问“这份数据的spf生效情况怎么样”仅报孤立生效条数；补充原始总行数、流控过滤数、有效行数、ON/OFF/NULL 空值行数、开关态与去重口径完整漏斗 | `6492137` | 已修复并回归通过 |
| **V-21** | 2026-12-09 | 大文件多份上传 `WinError 64` 与前端状态同步 | Windows 在线上传 10×200MB（2GB）报 `WinError 64` 且界面不见新数据需重启才见；改为 16MB 幂等分片直写上传（3 次重试）、加固 uvicorn 与前端断线自愈自动刷新 | `6e68626` | 已修复并回归通过 |
| **V-22** | 2026-12-09 | 变点打分排位与全局截断丢平台阶跃 | 强震荡单点 ±80 尖峰霸占全局 Top-8 挤掉 `01:34:56` 平台阶跃（18→74→20→58）；升级局部平稳平台突变加权、后续 160ms 快速震荡追踪、全量分时段计数与分桶轮询保底选取 | `b7ccb4b` | 已修复并回归通过 |
| **V-23** | 2026-12-09 | 跨小区同帧分歧与对端核查截断丢失 | `peer_cells_same_frame` 基于截断集合核查且 `cross_cell_divergences` 被前段尖峰占满 Top-3/claim 截断；改为全量未截断双轨对齐计算、按分钟分桶保留与优先配额注册 | `b7ccb4b` | 已修复并回归通过 |
| **V-24** | 2026-12-09 | Post-LLM 护栏缺口与同类截断/缓存排查 | 追问“01:34之后有几次突变…”被 LLM 改判 `MICRO_DRILLDOWN` 跳过继承护栏致输出空；全套后置硬护栏移至 LLM 之后并同步修复 `drilldown/safe_sql` 缺 scope 缓存键及散点图 `LIMIT` 尾部截断 | `b7ccb4b` | 已修复并回归通过 |
| **V-25** | 2026-12-09 | 全意图 Post-LLM 双向护栏与 SPF 环形图字段绑定 | DeepSeek V4 将“这份数据中的spf生效情况”从 `FEATURE_AUDIT` 误改判为 `METRIC_OBSERVE` 导致画出 `usrRsrp` 时序散点图；建立覆盖全部 10 类意图的 Post-LLM 双向护栏与日志审计字段，并修复 `FEATURE_AUDIT` 环形图未传 `category_field="codeUsrSpfFlag"` 的同源缺陷 | `9934507` | 已修复并回归通过 |
| **V-26** | 2026-12-10 | SPF 未生效原因固化拆解、饼图占比显示与追问继承修复 | 轮 1 SPF 饼图仅显示数值无占比，轮 2 追问“未生效原因和占比”因词表缺口+继承阻断+反向护栏误打回返回空结果；固化 `features/spf.md` 5 条件 OFF 多因拆解与横向条形图、饼图/条形图同步显示数值与百分比，并打通 `FEATURE_AUDIT` 多轮继承与反向护栏豁免 | `e05b2ee` | 已修复并回归通过 |
| **V-27** | 2026-12-10 | 1-to-N 全表伴随指标联动扫描执行体与耦合词表升级 | 轮 4 追问“18突变到74这个时间点有没有什么指标跟随一起变化，这个突变可能是什么引起的”被打回 `ANOMALY_DIAGNOSE` 且耦合轨道仅支持固定 2 指标；扩展跟随/成因词表与护栏优先级，新增 `scan_co_moving_metrics` 1-to-N 事件窗口全表扫描与专属报告合成 | `e05b2ee` | 已修复并回归通过 |
| **V-28** | 2026-12-10 | 历史事件指代解析与跨轮 `wall_time_range` 继承（消除答案回转） | 轮 3 细化 `01:34` 窗口后，轮 4 含事件指代“18突变到74这个时间点”因无事件解析且时间窗未跨轮继承导致回转成轮 2 全时段逐字答复；建立 `known_events` 历史事件库、数值跳变/SFN/回指解析器与 `wall_time_range` 跨轮继承通道 | `e05b2ee` | 已修复并回归通过 |
| **V-29** | 2026-12-10 | 固化 L2 537 + L1 SRS 基于 AMBR 拉齐的 5 步联合对照分析流程与工具 | 按无线外场/实验室专家联合排障 SOP 固化 5 步分析内核（AMBR↔多CRNTI 映射、537 谱效/权值/SU·MU 占比、537 Rank/MCS 双时序图、SRS 统计与带 BWP 切换/重配竖虚线及特性标志位叠加的 3 组时序图、A/B 相同 AMBR 拉齐对照），补全知识资产、原子工具、Playbook、图表引擎、API 与 CLI | `aeebfa3` / `8d87792` | 已实现并回归通过 |
| **V-30** | 2026-12-10 | 真实工作台接入 V-29 联合看板 + `gemini-frontend-design` 文本排版重构 + Pie/Bar 渲染修复 | 消除真实工作台与示例看板差距：前端新增 `+537` 浏览/上传挂载、快捷 5 步入口与 AMBR 联动联合看板；全面改造结论文本为分段分点 Markdown，重构中间对话流（问题块+折叠展开）与右侧阅读视图（核心结论引导块+可折叠证据链）；浏览器实测顺带发现并根治了工作台 `pie/bar` 图表未定义 `textColor` 空白回归缺陷 | `2756665` | 已修复并回归通过 |
| **V-31** | 2026-12-10 | 537 数据读取卡住根治：表头自动分流 + 零窗口流式入库 + `+537` 非阻塞分片进度条 | 实测读取 L2 537 CSV 卡住，定位出两层根因：① `+ 导入数据` 默认一律走重型 L1 SRS Pass1/流控/时间对齐流程；② `etl_l2_537` 存在 `ROW_NUMBER() OVER ()` 全表窗口物化、`auto_detect=true` 宽表嗅探与前端同步阻塞上传。全面改为 `<1ms` 表头自动识别分流、`CREATE TEMP SEQUENCE` 单趟流式入库（10 万行仅 ~0.37s），并将 `+537` 升级为后台异步任务 + 16MB 分片上传 + 实时进度条 | `73278db` | 已修复并回归通过 |
| **V-32** | 2026-12-10 | 全链路取消控制与同类卡滞/残留治理：导入取消、上传中止、停止分析、数据/会话清理与重启自愈 | 针对异常数据导入无法终止及同类长耗时/残留场景，新增 `CancellationToken` + DuckDB 原生 `con.interrupt()` 强中断机制，补齐后台导入/挂载取消（自动清理半成品 Parquet 与僵尸记录）、16MB 分片上传中止清理、诊断轮次“停止”中断、侧栏数据集/会话删除以及服务重启僵尸 `INGESTING` 自愈 | `0a0e07d` | 已修复并回归通过 |
| **V-33** | 2026-12-10 | 数据导入支持配置文件夹路径与按文件名前缀分流（`NR_SRS*`→SRS、`Dest_T537*`→L2 537） | 工作台导入弹窗新增文件夹路径配置（支持浏览勾选子文件夹、手动输入/粘贴本地或 UNC 文件夹路径点击 `+ 添加此文件夹` 递归入库，以及本地文件夹选择器）；后端优先按文件名前缀确定性分流（`NR_SRS*` 走 L1 SRS 管道，`Dest_T537*` 走 L2 537 流式管道，未命中前缀再回退表头探测），整目录导入自动默认以文件夹名命名并可直接执行 5 步联合分析 | `64dbed5` | 已实现并回归通过 |
| **V-34** | 2026-12-10 | 数据字段与数组族 `dtype` 白名单扩展支持 `uint8 / uint16 / uint32` | 在 `validator.py` 的标量字段与数组族 `dtype` 白名单及 `etl_srs.py::load_catalog_dtypes()`、`prototypes/etl_benchmark.py` 与 `l1_srs/README.md` 同步新增无符号整型 `uint8 / uint16 / uint32`（及 `uint64 / bool`），ETL 统一安全映射为 DuckDB `BIGINT`（无符号差值运算不溢出） | `64dbed5` | 已实现并回归通过 |
| **V-45** | 2026-12-14 | 双层结论输出契约（`chat_summary` 精简直答 + 右栏 `gemini-frontend-design` 详尽报告） | 中栏对话区与右栏证据报告区此前共用长篇 `direct_answer`，阅读密度失衡；在 `FinalReport` 新增独立经过零幻觉核验的精简 `chat_summary`（无破折号、严格短于 `direct_answer`/`rendered_markdown`，LLM 违规时可单独安全回退而不丢弃合规主报告），同步打磨工作台双层阅读体验 | `372430e`+ | 已实现并回归通过 |
| **V-46** | 2026-12-15 | **BesaMaster v6.2 架构升级**：四层持久化工作记忆、多计划与跨计划关联、LangGraph 5 节点环图 Harness（Tier-1 增量复用 + Verifier 自修复）、双模异步 SSE 与工作台记忆条 | 根治多轮对话补充射频背景（如 T4 `101是4.9G，302是2.6G`）丢失 `SFN 151` 焦点退化回全局统计、话题切换串味与伪静态 SSE 三大痛点：落地 4 层 `SessionWorkingMemory`（M1 `superseded_by` 纠错链 + M2 单调 `FocusFrame`/`HypothesisLedger` + M3 归档重激活与 `CROSS_PLAN_CORRELATE`）、双 SQLite 隔离 LangGraph 5 节点有状态环图（Tier-0/Tier-1 `REUSE_PLUS_DELTA` 产物复用 + Closure Gate 回环补证 + RF 频段豁免 Verifier `<=2` 轮自修复）、`TurnExecutionHub` 双模（`sync`/`async`）256 帧 `Last-Event-ID` 实时 11 事件 SSE、工作台发丝线 `#contextPlanStrip` 与 `eval-multiturn`（`MT01`~`MT07`）评测门禁 | 当前提交 | 已实现并回归通过 |
| **V-47** | 2026-12-15 | **专家红队对抗、5G NR 无线物理边界、严格 Msgpack 与超宽表入库加固**（`BUG-01~15`、`RISK-16`、`PERF-17`） | 完成全栈红队与无线边界专项排查与闭环加固：SafeSQL 单趟有限状态词法器 + DuckDB 原生 C++ `json_serialize_sql` AST 白名单 + 单语句引擎门禁（`BUG-01~02`）；SFN 回绕微乱序单调高水位与跨午夜日期滞后容错（`BUG-03~04`）；全仓 4 处 `POW(10, ...)` 物理量程防 `32767` 溢出与数组族线性功率均值泛化（`BUG-05~06`）；L2+L1 全量 C-RNTI 活跃时间窗防串户与 Rank>4 双码字 `tb0+tb1` 谱效（`BUG-07~08`）；Verifier 堵死 `ms/s`、计数词、`×100` 非百分比与小量纲容差 4 类绕过并同步模板断言化（`BUG-09~12`）；`SemanticDedupGuard` 区间 IoU 平移窗放行（`BUG-13`）；RL-3 OOS L1/L2 锚点防误杀与边界声明（`BUG-14`）；SSE 环形缓冲溢出 `resync_required` 缺口帧与工作台异步自愈（`BUG-15`）；`LANGGRAPH_STRICT_MSGPACK=true` 零告警 JSON 化状态与白名单反序列化（`RISK-16`）；4,000 列超宽稀疏 CSV 8–9× 极速入库优化（`PERF-17`） | `316ddb8` / `cfe9341` | 已修复并回归通过 |
| **V-48** | 2026-12-15 | **真实 LLM（DeepSeek-Chat）在线评测 6 项生产级缺陷闭环修复**（`LIVE-01~06`） | 根治真实在线大模型直连评测暴露的 6 项生产级问题：正交诊断域切换（如 TA → SPF `FEATURE_AUDIT`）强制 `INIT_OR_SWITCH_PLAN` 归档旧计划并清空泄漏的局部 25s 时间窗（`LIVE-01`）；加固 RL-5 后置护栏，3 份数据横向对比强锁 `MULTI_BENCHMARK` 不卡 HITL、含控制指令与指标观测追问强锁 `METRIC_OBSERVE` 不丢图（`LIVE-02`）；统一 `extract_cell_display_id()` 同时兼容 ETL `{logicCellId}_{l2PhyCellInst}` 与旧桩 `{inst}_{logicCell}` 消除 `1=4.9GHz` 展示反转（`LIVE-03`）；`_render_claim_placeholders()` 折叠尾随重复单位并保护中文复合词与英文前缀（`LIVE-04`）；Verify-Repair 升级为差量精简载荷与单层局部修复，大幅削减修复轮 Token 并收紧首轮零裸数字 Prompt（`LIVE-05`）；全局 `OBSERVE` 首次引入局部时间窗强制收敛至 `NARROW_SCOPE` / `LOCALIZE`（`LIVE-06`） | `e4a3ac2` | 已修复并回归通过 |
| **V-49** | 2026-12-15 | **MT02 T6 归档重激活防 `CROSS_PLAN_CORRELATE` 误判与焦点时间窗一致性加固**（`LIVE-07`） | 真实 DeepSeek 复测 MT02 T6（`"回到刚才SFN 151的TA突变，如果101改成3.5G小区呢"`）将显式回切误判为 `CROSS_PLAN_CORRELATE`，导致停留在 SPF 计划沿用 `wall_time_range=None` 形成 `sfn=151` 与 `wtr=None` 矛盾态；新增 `should_force_archived_plan_reactivation()` 在在线解释器与记忆归约器双层强锁回切重激活至 `INIT_OR_SWITCH_PLAN`（恢复原 `wall_time_range` 与 `event_anchor` 并清空误判 `linked_plan_ids`），同时明晰在线 Prompt 边界并保持 MT03 真实跨计划关联不受影响 | `a0d7ed8` | 已修复并回归通过 |
| **V-50** | 2026-12-16 | **真实在线意图盲区、无线高级排障与纯 L2 537 全链路 0 崩溃修复**（`IB-01`~`IB-08`） | 针对生产实测暴露的 8 项意图盲区与纯 L2 537 崩溃问题完成闭环修复：纯 L2 537 全工具无缝视图绑定 `bind_primary_metric_view()`（补齐 `bler`/`harqNackFlag` 字典与 ETL 数值转型、`rank>1` 误码分组交叉只读 SQL、`schRank↔bler` 同轴相关性与双面板图、SPF 缺失诚实边界、`record_id` 回查，全链路 0 崩溃，`IB-08`）；补全 `bfgain`/`postSinr` 数组别名、首轮 `sfn` 精确锚定与单秒 `[-15s,+10s]` 自动展宽、新增 `SWITCH_DRIVEN` vs `MEASUREMENT_DRIVEN` 开关/测量双工况归因（`IB-03`）；开放式单指标相关性探索保留 `METRIC_COUPLING` 1-to-N 扫描不降级（`IB-02`）；时频域干扰分布产出 `symIdx` 子群排行 + `freqAntNi[*]` 频域极差 + `SYM_RB` 热力图（`IB-01`）；全量硬词锁接入否定前缀感知 `_has_non_negated_match()` 消除否定前置句劫持（`IB-04`）；扩展 L1×L2 跨层吞吐/权值触发与按 AMBR 兼看特性+rank/MCS `full` 模式（`IB-05`）；多数据集模糊指代触发 `WAITING_HITL` 且双集单跑显式声明作用域与排除组（`IB-06`）；单轮多意图复合问句并发执行并完整呈现全部子任务结论（`IB-07`） | `2cdb764` | 已修复并回归通过 |
| **V-51** | 2026-12-16 | **系统级鲁棒性总收口 3 项隐蔽缺陷修复**（`ROB-01`、`POL-01`、`ROB-02`） | 针对 4 大系统级压测与真 LLM 人工审读发现的最后 3 项收口缺陷完成闭环治理：在 `render_chart.py` 为全 NULL 被稀疏裁剪的缺失指标增加前置守卫，返回合法空图 Spec 与友好边界说明彻底根治 `BinderException`（`ROB-01`）；在 `verifier.py` 新增确定性方向极性核验 `_check_directional_polarity()`（拦截「从低值降至高值」「从高值升至低值」「大小关系反转」及有符号差值方向矛盾并触发 Loop 3 自修复），并在 `synthesizer.py` 新增规则 5 严禁迎合用户错误前提（`POL-01`）；为 `langgraph_checkpoints.sqlite` 启用 `PRAGMA auto_vacuum=INCREMENTAL` 并新增 `prune_session_checkpoints()`，轮末压缩当前线程中间 superstep/writes 并按每会话最近 3 轮滑窗清理历史已完结线程（100% 保护 `WAITING_HITL` 断点），消除 20 轮长会话 11.4 MB 存储膨胀（`ROB-02`） | `ea50efc` | 已修复并回归通过 |
| **V-52** | 2026-12-16 | **真实场测实用性与 Web 工作台可用性 13 项缺陷闭环**（`UAT-01~06`、`UX-01~07`） | 修复 L2 537 字符串 `ambr`/`tb0AckNack` 转型抹空与自然排序、平稳白噪声伪变点与大气波导机理召回、因果图剥离被动 `codeUsrSpfFlag` 防 `H4` 反超 `H1`、多源字段校验、多指标补采与 `Slot×Sym×Ktc×RB` 四维干扰热力图，并完成左侧双源勾选补挂、多面板防截断与紧凑回查表等 7 项前端体验升级 | `b40c20e` | 已修复并回归通过 |
| **V-53** | 2026-12-16 | **双源下“按 AMBR 查 L1 指标变化与分布”防误劫持** | 隔离仅以 `ambr` 作为分组维度查看 L1 指标（干扰/RSRP/SINR/TA）与固化 5 步跨层联合分析，在 DuckDB `v_l1_srs_valid`/`raw` 零膨胀投影 `crnti→ambr` 并支持分 AMBR 统计、散点与时频热力图分面 | `97d9676` | 已修复并回归通过 |
| **V-54** | 2026-12-16 | **外场泛化盲区、防偏差与系统内存/时延问题基线归档及 `v7.0-Lean` 架构定稿**（`GEN-01`、`SOL-01`、`BIAS-01~03`、`SYS-01~03`） | 系统性归档 `97d9676` 基线实测与研发×测试联合评审识别的 **5 大业务/无线防偏差问题**（`G2~G5` 未见长尾组合泛化撞墙、多轮追问 A/B 双臂隐式丢 B 组、`dBm` 裸算术 `AVG` 与正哨兵指数溢出、`G4` 禁口算差值失真与手填 Claim 伪造风险、区分描述与因果的混杂/反迎合/残余深挖门禁）与 **3 大系统/安全/时延问题**（现网 `run_safe_sql_tool` 锁盘前 5 视图 `SELECT *` 全表物化 4,000 列 OOM 隐患、本地 Windows 子进程逃逸/冷启与 `where_sql` 旁路注入防护、串行多轮 LLM 时延膨胀与多轨状态割裂），收敛输出 `v7.0-Lean` 架构与 30 题 Holdout 盲测详设定稿（`docs/09`、`docs/10`） | `fba8ed2`+ | 基线已立项定稿（已由 V-55 落地） |
| **V-55** | 2026-12-16 | **`BesaMaster v7.0-Lean` SQL-First CodeAgent 架构重构落地**（Phase 0–2 + 30 题 Holdout 评测框架） | 落地 `v7.0-Lean` 全栈架构：30 题 Holdout（`OM-01~20` + `BT-01~10`）基准与 4 支柱评测器、列裁剪与 `defer_views` 只读安全 SQL、6 算子纯 Python 统计工具库、2 层反偏差 Critic Gate（`INV-1~6` + Layer B Skeptic）、字节锁定静态 System Prompt 在线调查器与 Provenance 2.0 Web 工作台升级 | `9a1a10e` | 已实现并回归通过 |
| **V-56** | 2026-12-17 | **`v7.0-Lean` 真实 DeepSeek 实网退化 7 大根因全面修复**（`P0-1~P0-4`、`P1-1~P1-3` 与 `INV-6` 误匹配加固） | 修复实网 DeepSeek 暴露的 7 项根因缺陷（动态真实列名注入与 `load_skill` 缺列标注、并行 SQL 按推理轮次计熔断、`claim_registry` 按 `artifact_id` 隔离、`STANDARD` 预算收敛与 `PARTIAL_BUDGET` 误标治理、`*_pct` 单位护栏与计数列防误杀、可视化纪律与 `Tier-0` 事实复用），14 轮实景 `COMPLETED` 率从 `7.1%` 跃升至 `92.9%`、SQL 报错 `-95.8%` | `474acc7` | 已修复并实网复测验证 |
| **V-57** | 2026-12-17 | **Gate 5 签收前 5 项精准收口 + Web UI Provenance 2.0 超过 12 项默认折叠** | 针对 `V-56` 实网与 30 题 Holdout 首次真模型盲测暴露的最后 5 项收口问题与 1 项轻量 UI 建议完成闭环：① Verifier 豁免 AMBR 档位（`1000M/500M/200M`）、`rank=1~4`/`BWP`/`RB 起点` 及原问句受控筛选阈值/窗口字面量，合成 Prompt 透传 `has_unit`/`renders_as`，确定性保底表 `direct_answer_template` 严格改用 `{{claim:<id>}}` 消除 `OM-01` 478 处裸数字误报并按 Top-K 裁剪杜绝泄露第 4 名 `crnti=10006`；② 扩展 `INV-6` 覆盖 `BT-03/05/06/09` 质疑句式与辛普森反转 `REFUTED` 强锁，反迎合横幅首句必含显式否定（“未下降，反而上升”/“并未退化”/“零翻转”）；③ `INV-2` 拦截 `AVG(CASE WHEN ... dBm ...)` 及同查询输出污染旧均值（`BT-01/07`）并在主脑与合成器双端禁报污染/算术旧口径；④ `decision_stump_scan` 补齐高纯度规则 `95%+` 共现必要协同条件挖掘（`OM-07` 自动检出 `freqUserRbNum = 24 AND ktcIdx = 2`，`Lift=6.67x`），主脑禁 `ORDER BY uwTime LIMIT 12` 并新增子问完备性自检清单；⑤ `graph.py` 直出 `turn_metrics` 且 `evals/run_v70_holdout.py` 合并读取 SQLite `get_turn_metrics()` 修复遥测/费用读 0 与 `--max-cost-rmb` 硬熔断失效；⑥ 工作台 `#reportProvenanceStrip` 超过 12 项默认折叠为 `+N 项展开 / 收起` | `1d2ee46` | 已修复并回归通过 |
| **V-58** | 2026-12-18 | **实网对测 8 大问题复盘与 BesaMaster `v7.1` 架构及测试基线定稿** | 对标 `v6.2` 与 `v7.0-Lean @ 1d2ee46` 实网对测结果归档 8 大架构痛点，正式定稿 [`docs/11`](./11_V71_CAUSAL_ARCHITECTURE_AND_DETAILED_DESIGN.md)（分段因果深挖 × 多粒度确定性底座 × 双模边界门控 × Verifier 3.0）与 [`docs/12`](./12_V71_CAUSAL_TEST_AND_EVAL_DESIGN.md)（7 道门禁、`REG-P1~P8`、`CAT-01~05`、`CE-01~08`、四维可变问法与分波次双门禁签收规程） | `101206c` | 基线已冻结 |
| **V-59** | 2026-12-18 | **`BesaMaster v7.1` Wave 1 全面落地**：多物理粒度防稀释底座、`v1.yaml` 零断层消费、无损数图双通道与四大领域套图回归 | 按 `docs/11` & `docs/12` 落地 Wave 1 全部交付物：标准时间四元组（`ts_epoch_ms`/`ts_rel_sec`/`wall_time_hms`/`radio_time_label`）及 `SafeSqlUwTimeError` 非熔断改写护栏；`v1.yaml` 默认激活 `CODE_AGENT` 哨兵、标量/`main_flat` 与 `v_l1_srs_arrays`（`list_transform`）先掩码再缩放、全仓清理 `cheReliaRho / 32767.0` 与硬编码 `255`/`scale=null`、`validator.py` 对 `CODE_VERIFIED` 等同强校验、`crystallizer.py` 支持 `array_families`、残余 `UNMAPPED_FIELD` `>=16-bit` 双峰哨兵自动兜底（零误杀 `-1`/`255`）；`etl_srs.py` 物化 `sounding_round_id` + 4 张多粒度语义视图（`v_l1_ue_sounding_round`、`v_l1_srs_resource`、`v_l1_timefreq_ni`、`v_l2_537_tti`）+ `[0..K-1]` 动态全流感知 + 真机防误报 `INV-7_SUBENTITY_DISPERSION_GUARD`；`emit_chart` 绕开 50 行截断（每序列独立 `2,500` 点 4 元组保极值直出、4 流 `[*]` 展开、双面板联动 + `<400 Tokens` 体制分段摘要）；`domain_workflow` 100% 无损透传 SPF（含 4,186 列缺列防误判）/ 2D 时频热力图 / 15 张 L1+L2 套图；新增 `CAT-01~05` 与 `REG-P1~P4` 17 项验收测试，全量离线门禁 276/276 全绿 | 本次提交 | 已落地（离线门禁全绿，待实网抽检签收） |

---

## 详细问题与修复记录

### V-01 & V-02：证据图未按小区区分绘制（含帧级对齐）
- **复现现象**：多小区数据（如 `1_101` 与 `2_302`）被绘制在同一个坐标系中，不同小区基线重叠遮挡；工作台前端 `index.html` 未消费 `facet_cells` 与 `grid_index`。
- **根因定位**：
  1. `reporting/chart_spec.py` 的 CDF 与热力图未按 `cell_key` 拆分子图；
  2. `app/static/index.html` 的 `renderChartArtifact()` 仅初始化单坐标系 `xAxis/yAxis`。
- **修复方案**：
  1. `reporting/chart_spec.py` 的 `build_scatter_chart_spec`、`build_cdf_chart_spec`、`build_heatmap_chart_spec` 均按 `cell_key` 拆分独立 `grid_index` 子图；散点图锁定帧级共享横轴 `shared_x_frame_bounds`（30kHz 下按 20 slot/帧对齐）。
  2. `app/static/index.html` 与 `reporting/chart_html.py` 统一采用多小区堆叠 `grid` 布局、跨小区 `axisPointer.link` 同步十字准线与同步 `dataZoom`，哨兵通道（如 `taValue=32767`）独立置顶渲染不压扁主图量程。
- **回归用例**：`tests/test_real_data_e2e.py::test_alias_extraction_multicell_and_human_time_axis`。

---

### V-03：图表横轴不是人类可读的时间维度
- **复现现象**：散点图横轴显示 `radio_slot` 原始整数（如 `752..2627`）或裸帧号，不直观。
- **根因定位**：`ChartSpec` 未携带 CSV 墙钟时间锚点（`uwDate` / `uwTime`）。
- **修复方案**：
  1. `schemas.py` 在 `ChartSpec` 新增 `time_anchor_slot` 与 `time_anchor_epoch_ms`（UTC 毫秒锚定，避免浏览器跨时区偏移）；
  2. `reporting/chart_spec.py` 从 `uwDate/uwTime` 换算帧边界墙钟锚点并输出副标题（如 `2026/10/11 10:11:21.000 ~ 10:11:21.960 · SFN 37~133 · 30kHz`）；无墙钟列时自动降级为相对时间 `+0.000s`；
  3. 前端与离线 HTML 统一将 X 轴刻度、缩放滑块格式化为 `HH:MM:SS.mmm`，Tooltip 同时给出墙钟时间与 `(SFN, slot)` 精确坐标。
- **回归用例**：`tests/test_real_data_e2e.py::test_alias_extraction_multicell_and_human_time_axis`。

---

### V-04：指标别名无法识别（问“TA变化”答 `usrRsrp`）
- **复现现象**：用户输入“看看TA变化”，系统返回 `usrRsrp` 的报告和图表。
- **根因定位**：Python 正则中 `\w` 包含中文字符，原代码 `\bTA\b` 在 `"TA变化"` 中因 `A` 与 `变` 之间无单词边界导致匹配失败，进而回退默认指标 `["usrRsrp", "srsUeNiDb", "preSinr"]`。
- **修复方案**：在 `knowledge/catalog.py` 新增权威字典驱动的 `KnowledgeCatalog.extract_metrics_from_text()`，纯 ASCII 别名使用 `(?<![A-Za-z0-9_])...(?![A-Za-z0-9_])` 边界，中文别名直接子串匹配；同步修复 `agent/intent_router.py` 哨兵控制指令正则。
- **回归用例**：`tests/test_real_data_e2e.py::test_alias_extraction_multicell_and_human_time_axis`。

---

### V-05：`l1_srs/v1.yaml` 缺少 Code Agent 字段补充指导文档
- **修复方案**：新增 `knowledge_assets/field_catalog/l1_srs/README.md`，明确字段状态机（`UNMAPPED_FIELD → CODE_VERIFIED → VERIFIED`）、`data_level` / `physical_role` 白名单、`source: HUMAN` 不可覆盖红线、稀疏数组规范、`/api/crystallize` 提交流程及 `srs-agent validate` 校验要求。

---

### V-06 & V-07 & V-08：工作台文件浏览/上传导入、放大右侧占比与真实框选深挖
- **修复方案**：
  1. **数据导入**：`app/api_server.py` 新增 `GET /api/fs/browse`（服务器目录可视化浏览）与 `POST /api/datasets/upload`（本地多文件直传入库）；`pyproject.toml` 补齐 `python-multipart`；前端左侧栏新增 `+ 导入数据` 按钮与双页签导入弹窗（支持自动挂载至当前会话）。
  2. **界面配比**：三栏宽度调整为 `230px / 0.68fr / 1.55fr`（放大右侧证据与报告占比至 ~60%），顶部新增 `宽屏证据视图` 折叠左栏，右栏提供 `图文并排 / 大图模式 / 纯报告` 快捷切换。
  3. **真实框选与溯源**：工作台与离线 HTML 均接入 ECharts 5 `toolbox.brush` 与 `brush: { xAxisIndex: allXIdx, brushType: 'lineX' }`，默认开启横向框选；框选后弹出操作条支持 `发起区间定向深挖` 与 `直连回查原始行`，点击任意散点毫秒回查原始 CSV 行号。
- **回归用例**：`tests/test_real_data_e2e.py::test_workbench_browse_upload_brush_and_readme`。

---

### V-09：切换会话时报告刷新但图片未更新
- **复现现象**：在会话 A 查看图表后切到会话 B，右侧报告更新但图表仍显示会话 A 的旧图。
- **根因定位**：
  1. SQLite `analysis_turns` 表未持久化每轮产出的 `artifacts` 列表；
  2. 前端 `loadTurns()` 与 `showTurnReport()` 未销毁/重绘 `#chartBox`。
- **修复方案**：
  1. `data/metadata_db.py` 为 `analysis_turns` 新增 `artifacts_json` 列并提供 `PRAGMA table_info` 自动平滑迁移；`agent/graph.py` 在 `_persist_completed_turn` 同步落盘 `ArtifactRef` 列表；
  2. `app/static/index.html` 新增 `resetChartPanel()`、`displayTurn()`、`#chartTabs` 与防并发竞态计数器 `turnLoadSeq`，确保切换会话、点击历史轮次、切至空会话/无图轮次时图表与报告严格同步刷新或清空。
- **回归用例**：`tests/test_real_data_e2e.py::test_workbench_browse_upload_brush_and_readme`。

---

### V-10：问句提及 `crnti` 背景前提时把 `crnti` 误当成观测指标
- **复现提问**：`"这份数据中的所有crnti均为一个用户在拉网过程中重新接入的结果，这个用户在这个过程中的taValue变化怎么样"`。
- **根因定位**：`knowledge/catalog.py` 中对 `status == VERIFIED` 且长度 ≥ 4 的英文列名无条件加入指标候选，导致 `physical_role = IDENTITY` 的 `crnti` 被提前命中并排在 `taValue` 之前，最终以 `crnti` 绘图分析。
- **修复方案**：
  1. `knowledge/catalog.py` 在 `extract_metrics_from_text()` 中严格屏蔽 `IDENTITY / TIME_COORD / SERVING_STATE` 及 `bwpId / resourceId / resNum / ueAntBitMap` 等分组坐标列，仅允许真实观测指标与特性标志进入指标列表；
  2. `agent/intent_router.py` 与 `agent/graph.py` 新增业务前提提取（`_extract_subject_assertion`），将用户声明的 `"所有crnti均为一个用户在拉网过程中重新接入的结果"` 自动持久化至会话级 `subject_assertion` 并在报告中显式沿用。
- **回归用例**：`tests/test_real_data_e2e.py::test_crnti_premise_changepoint_time_and_multiturn_followup`。

---

### V-11：突变点识别仅给前后均值差，缺少精确时间点、变化过程与跨小区同帧对照
- **复现现象**：突变扫描只输出一条 `显著变点前后均值跳变 delta`，用户无法直接获知突变发生在什么时候（墙钟时间 / SFN）、哪个小区变了、从多少变成多少、以及同帧期其他小区是否平稳。
- **根因定位**：
  1. `data/waveform.py` 的 `scan_changepoints()` 未查询 `uwDate/uwTime/frmNum`，且仅用长滑动窗取每个 domain 单一峰值，抹平了精确阶跃边界、遗漏二次回落跳变且无跨小区同帧对照；
  2. `tools/analyze_series.py` 仅注册 `delta` 单个 `ClaimableMetric`；
  3. `agent/graph.py` 未将变点竖线叠加回散点图，也未为变点构造时间+形态直答模板。
- **修复方案**：
  1. 重构 `data/waveform.py::scan_changepoints()`：
     - 与 `chart_spec.py` 同源计算墙钟时间锚点，输出精确 `wall_time (HH:MM:SS.mmm)`、`sfn`、`radio_slot`；
     - 采用“逐点阶跃精确边界检测（支持多变点 NMS）+ 滑窗兜底”双阶段算法，精准锁定首个跳变采样点并输出 `value_before → value_after`、`step_delta` 与形态（`阶跃抬升 / 阶跃回落 / 正向尖峰 / 负向掉坑`），按时间升序排列；
     - 增加跨小区同帧（±2 帧）对照（`peer_cells_same_frame`、`cell_summaries`、`has_same_frame_asymmetric_changepoint`）。
  2. `tools/analyze_series.py` 为前 3 处变点注册 `value_before / value_after / step_delta` 完整 `ClaimableMetric`；
  3. `reporting/chart_spec.py` 与 `tools/render_chart.py` 支持将检出变点直接绘制为对应小区子图的 `changepoint` 竖向标注线；
  4. `agent/graph.py` 针对 `CHANGEPOINT_SCAN` 自动合成“何时 + 哪小区 + 怎么变 + 同帧对照小区”且通过 `verifier.py` 100% 核验的结论。
- **回归用例**：`tests/test_real_data_e2e.py::test_crnti_premise_changepoint_time_and_multiturn_followup`。

---

### V-12：架构缺陷 — 多轮追问丢失上下文并回退默认 `usrRsrp`
- **复现场景**：
  - Turn 1：`"是否存在相同帧一个小区的taValue突变了，另外一个小区没有"`
  - Turn 2：`"时间点是什么时候，变化是怎么样的"`
  - 旧版本 Turn 2 因无显式指标名，回退到默认 `usrRsrp` 并退化为 `METRIC_OBSERVE`。
- **根因定位**：
  1. `SRSOrchestrator.run_turn()` 未读取本会话的历史轮次，也未构造并传递 `InheritedSessionContext`；
  2. `parse_intent_two_stage()` 无历史上下文入口，无法区分“同主题追问”与“开启新指标”。
- **修复方案（会话级锚定 + 叠加记忆架构）**：
  1. `schemas.py` 扩展 `InheritedSessionContext`（新增 `root_question` 会话核心主线问题、`subject_assertion` 用户既定前提、`active_metrics` 当前活跃指标、`active_intent` 上一轮意图、`stacked_history` 历史对话轨迹）与 `IntentParseResult`（新增 `target_metrics`、`inherited_from_context`、`detected_subject_assertion`）；
  2. `agent/graph.py` 新增 `_build_inherited_context()`，每轮从 SQLite 加载本会话历史轮次并叠加首轮主线问题、前提假设与最新指标/意图；
  3. `agent/intent_router.py` 实现两级追问继承：
     - 离线/规则层：追问未提及新指标时自动继承 `active_metrics`（如 `taValue`），追问异常细节/时间点/变化过程时保持 `ANOMALY_DIAGNOSE` 不断链；一旦用户显式提及新指标（如“再看看 NI 变化”）立即干净切换话题；
     - 在线 LLM 层：通过 `_build_stacked_context_prompt()` 将 `root_question + subject_assertion + stacked_history` 自动注入 `system_prompt`，使后续对话稳步叠加在原始问题主线上。
- **回归用例**：`tests/test_real_data_e2e.py::test_crnti_premise_changepoint_time_and_multiturn_followup`。

---

### V-13：含时间限定追问（`01:32:59 之后有几次突变，分别是什么，怎么变得`）输出空结果
- **复现问句**：`"01:32:59 之后有几次突变，分别是什么，怎么变得"`。
- **根因定位**：
  1. `ScopeFilter` 与 `intent_router.py` 此前未解析自然语言墙钟时间范围（`HH:MM:SS 之后/之前/起止`），无法按 `uwTime` 下推 SQL 过滤；
  2. `waveform.py::scan_changepoints()` 未做同 `radio_slot` 多资源去重（同 slot 多 `resourceId` 抖动抬高阈值），且仅锚定首行 `uwTime` 在跨多分钟/多 `domain_id` 数据上容易漂移；同时当 `uwDate` 为空时解析失败；
  3. 变点为 0 或时间窗口命中 0 条样本时，报告模板未显式说明观测样本数与数据集实际覆盖时间范围；
  4. 前端 `index.html` 的 `sendQuestion()` 缺少 `try/catch` 错误展示与加载态，后端 `create_turn()` 未兜底捕获非 `ValueError` 异常，一旦执行报错前端直接呈现空白。
- **修复方案**：
  1. **墙钟时间解析与 SQL 下推**：`schemas.py` 在 `ScopeFilter` 新增 `wall_time_range`，`intent_router.py` 解析 `HH:MM:SS 之后/之前/~` 作为本轮生效的时间过滤，`duckdb_session.py` 兼容 `VARCHAR/TIME` 与单小时位做精确 `uwTime` 过滤并记录全量 `actual_time_range`；
  2. **高鲁棒性多变点检测与零漂移时间戳**：`waveform.py` 先按 `(cell_key, domain_id, radio_slot)` 取中位数去重，采用逐秒真实 `uwTime` 锚定（兼容 `uwDate=NULL`）与局部四分位差分阈值，支持最多 8 处变点并全量注册 `ClaimableMetric`；
  3. **零结果显式可解释诊断 + 前端异常兜底**：`graph.py` 针对 0 样本/0 突变明确报告实际时间范围或平稳结论；`api_server.py` 与 `index.html` 补齐结构化异常捕获、分析中提示与界面错误卡片，彻底杜绝静默空结果。
- **回归用例**：`tests/test_real_data_e2e.py::test_wall_time_filter_changepoint_and_zero_hit_diagnostics`。

---

### V-14 & V-15：安装官方 `gemini-frontend-design` Skill 并按规范重构与视觉实测验收工作台
- **用户诉求**：安装 `gemini-frontend-design` skill，用其全面优化工具台前端视觉与交互——压缩左侧数据和会话管理栏，将更多空间留给中间对话流和右侧证据图表/核验报告区。
- **实施与改造**：
  1. **Skill 安装**：从 Google 官方 `google-gemini/demolab` 拉取并安装 `gemini-frontend-design` skill；
  2. **架构级空间配比与视觉系统重构（`styles.css` + `index.html`）**：
     - 采用 **Architectural Marine-Ink + Signal Cyan** 深色/浅色双主题与全屏 edge-to-edge 1px 细线分栏，消除冗余嵌套卡片盒，去除装饰性徽章/胶囊标签；
     - 严格收敛为双字体族（`IBM Plex Sans` + `Noto Sans SC` + `tabular-nums`）与三档清晰正文阶梯（`16px` / `14px` / `13px`，首屏无 `<13px` 微字），保留原生拨动开关（`侧栏` / `浅色` / `框选`）、显式 CSS 过渡与 `prefers-reduced-motion` 支持；
     - 压缩左侧数据与会话管理栏至 **`192px`**（且可一键折叠），显著放大中间诊断对话区（`minmax(360px, 0.92fr)`）与右侧证据画布+核验报告区（`minmax(560px, 1.52fr)`），支持垂直拖拽调节图/文比例及 `图文分栏 / 大图 / 报告` 三模式切换。
  3. **真实数据浏览器 3 轮视觉实测验收与修复（桌面深色 `1440×900` / 桌面浅色 `1440×900` / 移动端 `390×844`）**：
     - 修复底部输入框长占位文案纵向截断与移动端标题截断；
     - 重构 `renderChartFromSpec()` 与 `scheduleChartReflow()`，采用像素级无重叠多小区子图计算、水平错位变点标注（`rotate: 0` + `insideEndTop / insideEndBottom`）与 `hideOverlap + showMaxLabel: false`，消除图例与子图 Y 轴标题重叠、变点标签互撞及右侧时间刻度裁切；
     - 为 Markdown 报告表格补齐 `.table-wrap` 横向滚动容器与首列 `nowrap`，消除宽表在桌面与移动端的裁切及单字折行；
     - 浅色模式切换时同步重绘 ECharts 画布、坐标网格、图例与 `dataZoom` 滑块，确保深浅主题视觉高度统一。
- **回归用例**：`tests/test_real_data_e2e.py::test_workbench_browse_upload_brush_and_readme`。

---

### V-16：多数据文件导入时卡住且前端无进展可视化
- **复现现象**：前端一次选择多个 CSV 文件入库时界面长时间静止卡住，无法知晓当前执行阶段或已完成多少文件（仅后台日志可见）。
- **根因定位**：
  1. `data/etl_srs.py::ingest_dataset()` 在多文件分支使用 `concurrent.futures.ProcessPoolExecutor`；在 FastAPI/uvicorn 已加载 DuckDB/SQLite 锁的进程中 `fork()` 子进程极易发生死锁卡住，且 `pool.map()` 无法向前端流式回传逐文件进度；
  2. `app/api_server.py` 的 `POST /api/datasets` 与 `POST /api/datasets/upload` 为同步阻塞式接口（其中 `async def upload_and_ingest_dataset` 直接同步调用 `ingest_dataset()` 更会卡死整个事件循环）；
  3. 前端 `submitImport()` 缺少异步任务轮询、上传百分比以及逐文件/逐阶段进度可视化面板。
- **修复方案**：
  1. **消除 fork 死锁 + 细粒度回调（`data/etl_srs.py`）**：将多文件并发改用 `ThreadPoolExecutor`（DuckDB C++ 核心释放 GIL 且按文件隔离临时目录），并在 `ingest_single_srs_file()` 与 `ingest_dataset()` 增加线程安全的 `progress_callback`，实时上报 `HEADER_DETECT → PRESCAN → PASS1 → PASS2_MAIN → PASS2_ARRAYS → FILE_DONE → COMMITTING → COMPLETED` 逐阶段与逐文件状态；
  2. **非阻塞异步导入任务 API（`app/api_server.py`）**：新增 `_ImportJobStore` 与 `POST /api/datasets/import-jobs`、`POST /api/datasets/upload-jobs`、`GET /api/datasets/import-jobs/{job_id}`，同时将兼容接口 `/api/datasets/upload` 放入 `run_in_threadpool` 杜绝阻塞事件循环；
  3. **前端实时进度可视化（`app/static/index.html` + `styles.css`）**：导入弹窗新增实时进度条、百分比（`tabular-nums`）、逐文件状态清单与可滚动实时日志流；本地上传使用 `XMLHttpRequest` 上报真实传输进度，并在关闭弹窗时于左侧数据集顶部显示后台导入状态条。
- **回归用例**：`tests/test_real_data_e2e.py::test_multifile_import_job_progress_and_cross_cell_comparison`。

---

### V-17：单份数据集内跨小区对比（`101小区` vs `302小区`）误判为 `AB_COMPARISON`
- **复现问句**：`"有101小区突变了，但是302小区没有突变的时间吗，或者二者差距较大"`（当前会话仅挂载 1 份包含多个小区的数据集）。
- **复现现象**：返回 `A/B 对比至少需要 2 份已启用数据集，当前仅挂载 1 份，严禁静默降级为单份分析，请补充对照组数据集`。
- **根因定位**：
  1. 在线 LLM 意图路由器（及规则层含“对比/对照”关键词时）未明确区分“**跨数据集 A/B 组对比**”与“**同一份数据集内部不同小区对比**”，将“101小区 vs 302小区 / 二者差距较大”误判为 `AB_COMPARISON` 并触发 2 份数据集硬门禁；
  2. `waveform.py::scan_changepoints()` 虽已支持同帧非对称突变对照，但尚未输出“二者同帧差值显著偏大（`cross_cell_divergences`）”的量化峰值时刻。
- **修复方案**：
  1. **跨小区对比识别与 Post-LLM 护栏（`agent/intent_router.py`）**：新增 `_is_intra_dataset_cell_comparison()` 与 `_MULTI_DATASET_AB_RE` / `_ANOMALY_OR_GAP_RE`，在规则层、LLM 系统提示词及 LLM 返回后的后置护栏三重把关——同一数据集内比较不同小区（如 101 小区 vs 302 小区、二者差距较大）路由至 `ANOMALY_DIAGNOSE` 或 `METRIC_OBSERVE`，绝不误触发 `AB_COMPARISON` 门禁（同时保留真正多数据集 A/B 对比的 2 份门禁）；
  2. **跨小区同帧最大差距扫描（`data/waveform.py` + `tools/analyze_series.py` + `agent/graph.py`）**：在 `scan_changepoints()` 中新增 `cross_cell_divergences`，按帧配对计算小区对同帧绝对差值、全时段中位差及 Top 3 峰值时刻，全量注册 `ClaimableMetric` 并在直答结论中走 `{{claim:...}}` 零幻觉输出。
- **回归用例**：`tests/test_real_data_e2e.py::test_multifile_import_job_progress_and_cross_cell_comparison`。

---

### V-18 & V-19：时间过滤支持秒级可选自动补零 + 未识别时间显式告警（杜绝静默忽略）
- **复现现象**：
  1. 先问 `"01:32之后的变化情况"`，再问 `"01:33之后的变化情况"`，两次返回完全相同的结果；
  2. 当问句中的时间信息未能被系统解析时，界面不给任何提示直接按全量数据静默输出，严重误导分析结论。
- **根因定位**：
  1. `agent/intent_router.py` 原正则 `_TIME_TOKEN` 强制要求 `HH:MM:SS` 三段，`01:32` / `01:33` 省略秒时直接匹配失败（`detected_time_range=None`）；且 `data/duckdb_session.py::_normalize_hms_8()` 对两段 `HH:MM` 未补 `:00`；
  2. 系统未检测“问句含时间线索但解析失败”的场景，也未在 `IntentParseResult` / `FinalReport` 中向上游与前端暴露解析说明或告警；
  3. `METRIC_OBSERVE` 路径在时间过滤命中 0 样本时缺少与 `CHANGEPOINT_SCAN` 同等的 0 样本 + 数据集覆盖时间范围诊断。
- **修复方案**：
  1. **秒级可选 + 默认补零 `:00`（`agent/intent_router.py` + `data/duckdb_session.py`）**：升级 `_parse_wall_time_expression()` 支持 `HH:MM`（默认补零 `:00` 并记录 `time_parse_note`）、`HH:MM:SS(.mmm)`、全角冒号 `：` 及中文写法（`1点33分`、`1点半`、`1点之后`），同步在 `_normalize_hms_8()` 对 `HH:MM` 防御性补 `:00`；
  2. **杜绝静默丢弃（`schemas.py` + `agent/intent_router.py` + `agent/graph.py` + `verifier.py`）**：
     - 对超界时钟（如 `25:99`、`01:75`）、未识别相对时间（如 `第3分钟之后`、`前半段`、`13259之后`）统一生成 `unparsed_time_warning`；
     - 在 `compute_stats` / `analyze_series` 产物中透传 `actual_time_range`，`graph.py` 在直答开头与 `boundary_and_gaps` 显式输出 `【时间未识别提示：...；当前数据集实际覆盖时间范围：...】`，并补齐全意图 0 样本时间诊断；
     - `verifier.py` 豁免 `HH:MM`、`:00`、中文时钟与系统告警块，避免核验误杀。
- **回归用例**：`tests/test_real_data_e2e.py::test_optional_seconds_time_filter_and_unparsed_time_warning`。

---

### V-20：流控与空标志位场景下 SPF 生效分析缺少完整数据漏斗，可读性不足
- **复现问句**：`"这份数据的spf生效情况怎么样"`（数据同时存在流控截断 `partial` 与 `codeUsrSpfFlag` 部分行为空 `NULL`）。
- **复现现象**：仅零散输出 `record 生效条数`、`sounding_round 生效条数` 等孤立数字，未展示原始总行数、流控过滤数、流控后有效行数以及 `codeUsrSpfFlag` 为空（`NULL`）与未生效（`OFF`）行数，无法快速理解全貌。
- **根因定位**：
  1. `data/metrics.py::compute_activation_ratios_three_tier()` 未查询 `v_l1_srs_raw` 总行数、流控过滤数与 DTX 剔除数，且把 `IS NULL` 与非法枚举值合并在 `unknown_cnt` 中未单独拆出；
  2. `tools/compute_stats.py` 的 `ACTIVATION_RATIO` 分支仅向 `claimable_metrics` 注册了 `on_ratio`（在 `partial` 模式下被规范屏蔽）和 `on_cnt`；
  3. `agent/graph.py` 对 `ACTIVATION_RATIO` 缺少专属漏斗合成模板，落入通用 `claims[:4]` 拼接分支。
- **修复方案**：
  1. **全链路数据漏斗（`data/metrics.py`）**：在 `compute_activation_ratios_three_tier()` 中新增 `funnel`（`raw_total_rows`、`dropped_flow_rows`、`valid_flow_rows`、`dtx_excluded_rows`、`evaluated_rows`、`flag_on_cnt`、`flag_off_cnt`、`flag_null_cnt`、`flag_other_cnt`）以及 `switch_summary`（`srsSpfSwitch` 开/关/空行数）；
  2. **全量可核验断言注册（`tools/compute_stats.py`）**：将完整漏斗计数、开关态分布与三层粒度（`record / sounding_round / segment`）总数/ON/OFF/空混态全部注册为 `ClaimableMetric`，保留 `partial` 覆盖下禁报精确比率的强约束；
  3. **专属高可读性结论合成（`agent/graph.py`）**：为 `ACTIVATION_RATIO` 构建结构化中文漏斗结论（原始总数据 → 流控/异常过滤 → 流控处理后有效数据 → `codeUsrSpfFlag` ON/OFF/NULL 空值分布 → `srsSpfSwitch` 开关状态 → 轮发级/连接段级去重口径 + `partial` 覆盖说明），全数字走 `{{claim:...}}` 零幻觉核验。
- **回归用例**：`tests/test_real_data_e2e.py::test_spf_activation_funnel_with_flow_ctrl_and_null_flags`。

---

### V-21：Windows 在线上传 10×200MB（2GB）出现 `WinError 64` 且界面不见新数据（重启后可见）
- **复现现象**：在 Windows 本地工作台一次性上传 10 份 200MB CSV（共 2GB）后，后台/连接出现 `WinError 64（指定的网络名不再可用）`，前端报错且左侧数据集列表看不到新加入的数据；重启工作台后新数据才显现。
- **根因定位**：
  1. **单次 2GB 大 multipart 请求与双倍磁盘拷贝**：旧上传接口将 2GB 打包进单次 `POST /api/datasets/upload-jobs`，Starlette 先写入系统 Temp `SpooledTemporaryFile`，再在 HTTP 响应前同步执行 `shutil.copyfileobj` 二次拷贝 2GB 到 `uploads/`；在长达数十秒的无响应字节拷贝窗口内，Windows `ProactorEventLoop` / 浏览器连接重置触发 `WinError 64`；
  2. **前端断线后丢失 `job_id` 且缺少自动恢复/刷新**：后端虽已启动后台 ETL 并在几分钟后成功写入 SQLite（故重启后可见），但前端 XHR 报错退出后既未接管 `/api/datasets/import-jobs` 活跃任务，也未轮询刷新 `/api/datasets` 列表。
- **修复方案**：
  1. **16MB 幂等分片直写协议（`app/api_server.py`）**：新增 `_UploadBatchStore` 与 `POST /api/datasets/upload-sessions` → `POST /api/datasets/upload-sessions/{batch_id}/chunks`（直接读取 `request.stream()` 按 `offset` 幂等直写目标文件，彻底免去 Starlette 临时盘与双倍拷贝）→ `POST /api/datasets/upload-sessions/{batch_id}/commit`（幂等提交后台 ETL）；同时将旧 `/api/datasets/upload-jobs` 升级为 4MB 异步流式写盘，并在 `app/cli.py` 加固 `uvicorn.run(timeout_keep_alive=120, h11_max_incomplete_event_size=64MB)`；
  2. **前端分片上传 + 单片重试 + 断线自愈与实时同步（`app/static/index.html`）**：
     - `uploadFilesChunked()` 将大文件按 16MB 切片逐片上传，单片支持 3 次指数退避自动重试并实时展示逐文件、逐分片与吞吐率（MB/s）进度；
     - 新增 `syncBackgroundImports()`、`refreshDatasetsOnly()`、`scheduleIngestingSync()` 与左侧手动 `刷新` 按钮：页面加载、轮询推进、上传波动或存在 `INGESTING` 数据集时自动接管后台任务并实时刷新数据集列表，杜绝“重启才可见”。
- **回归用例**：`tests/test_real_data_e2e.py::test_chunked_upload_session_idempotent_retry_and_auto_sync`。

---

### V-22 / V-23 / V-24：单用户双小区拉网实测暴露的 3 类算法/路由截断缺陷与同类全链路排查
- **复现场景**：单用户 UDT 拉网数据（`01:31:59 ~ 01:35:08`，`101` 与 `302` 双小区）：
  - `101` 小区：`01:32~01:34` 剧烈震荡夹杂大量 `±80` 单点尖峰，至 `01:34:44` 进入 `ta=18` 平稳平台；`01:34:56 frm151` 从 `18` 跳到 `74` 并于 100ms 内快速震荡回落 `74→20→58`；
  - `302` 小区：同时段平稳在 `16`，无同步跳变。
  - 第 1 轮问“这是一份udt数据，这个用户在不同小区的ta变化怎么样”仅答出 `01:32~01:34` 内的 8 次尖峰；第 2 轮追问“01:34之后有几次突变，分别在什么时候，是什么现象”输出空。
- **根因定位（含同类排查）**：
  1. **打分排位与全局 Top-8 截断（V-22）**：`waveform.py::scan_changepoints()` 仅按裸 `abs(step_delta)/global_std` 排全球 Top-8，大量 `±80` 单点尖峰把 `01:34:56` 真正从平稳平台爆发的 `18→74` 平台阶跃挤掉，且不报全量真实总数；
  2. **跨小区同帧分歧与对端核查受截断污染（V-23）**：`peer_cells_same_frame` 在截断后 `events` 上查对端是否突变；`cross_cell_divergences` 全局 Top-3 截断与 `analyze_series.py`/`graph.py` 32 条 claim 上限将 `01:34:56`（`101=74 vs 302=16`）的跨小区同帧分歧吞没；
  3. **Post-LLM 护栏缺口导致 `MICRO_DRILLDOWN` 劫持（V-24）**：`intent_router.py` 多轮继承逻辑写在 LLM 调用**之前**，LLM 把带时间范围的追问改判为 `MICRO_DRILLDOWN` 绕过护栏并走向 `run_explain_result`（无变点无图表无 claims），呈现空答复；
  4. **同类排查同步发现的 2 处隐藏同源坑**：
     - `tools/drilldown_and_sql.py` 的 `run_explain_result` 与 `run_safe_sql_tool` 缓存指纹 `qfp` 遗漏 `scope`（含 `wall_time_range`）；
     - `reporting/chart_spec.py::build_scatter_chart_spec()` 对超 10 万行大图使用 `ORDER BY radio_slot LIMIT 100000` 头部硬截断，会把 `01:34~01:35` 尾部数据直接从散点图裁掉。
- **修复方案**：
  1. **局部平台突破加权 + 160ms 震荡追踪 + 分时段轮询保底（`data/waveform.py`）**：新增局部平稳背景检测与平台阶跃加权评分、后续 160ms 快速震荡轨迹追踪（`post_oscillation`）、全量未截断总数（`total_detected_changepoints`）与按分钟分布（`time_bucket_summary`），采用分钟分桶轮询选取（上限 12 处），确保任何活跃分钟段的关键突变都不被高噪尖峰挤掉；
  2. **全量未截断跨小区同帧对照与分歧保留（`data/waveform.py` + `tools/analyze_series.py` + `agent/graph.py`）**：`peer_cells_same_frame` 基于全量 `all_events` 判定；`cross_cell_divergences` 基于全量未截断配对集合（优先 `(uw_sec, sfn)` 对齐 + `radio_slot // spf` 兜底）按分钟分桶保留最多 6 处，并在 `analyze_series.py` 优先注册分歧 claims、`graph.py` 提额至 60 条且展示多时段代表分歧；
  3. **不可绕过的 Post-LLM 护栏体系（`agent/intent_router.py`）**：在 LLM 返回之后强制拦截无凭证 `MICRO_DRILLDOWN` / `SESSION_CONTROL` / `EXPLORATORY_OR_OOS` 误判，强制锁定含突变/时间范围追问至 `ANOMALY_DIAGNOSE` 并二次复核多轮指标继承；
  4. **同类隐患清零**：补齐 `drilldown_and_sql.py` 的 `scope` 缓存指纹；将 `chart_spec.py` 超 10 万点散点图改为全时段分小区均匀步长抽样（杜绝尾部裁切）。
- **回归用例**：`tests/test_real_data_e2e.py::test_udt_spike_plateau_stratified_changepoint_divergence_and_llm_micro_guardrail`。

---

### V-25：DeepSeek V4 覆盖规则意图无护栏（`FEATURE_AUDIT → METRIC_OBSERVE`）及 SPF 环形图字段绑定缺陷
- **复现场景**：使用 DeepSeek V4 作为在线 LLM 运行时，询问 `"这份数据中的spf生效情况"`。
- **复现现象**：日志显示规则层已正确命中 `FEATURE_AUDIT`，但在线 LLM 将主意图改判为 `METRIC_OBSERVE`，最终因问句未提及 `usrRsrp` 而回退默认指标 `["usrRsrp", "srsUeNiDb", "preSinr"]`，产出 `usrRsrp` 时序散点图而非 SPF 生效漏斗与环形图。
- **根因定位（含同类排查）**：
  1. **Post-LLM 意图护栏覆盖不全（核心根因）**：`agent/intent_router.py` 在 V-24 中仅对 `MICRO_DRILLDOWN`、`SESSION_CONTROL`、`EXPLORATORY_OR_OOS`、`AB_COMPARISON` 与 `ANOMALY_DIAGNOSE` 建立了后置护栏，尚未覆盖 `FEATURE_AUDIT`、`METRIC_COUPLING`、`DATA_AUDIT`、`MULTI_BENCHMARK` 的防降级保护，也缺少防止 LLM 将普通趋势问句误升格为 `FEATURE_AUDIT`/`METRIC_COUPLING`/`AB_COMPARISON`/`MULTI_BENCHMARK` 的反向护栏；同时 LLM 系统提示词未显式约束 `FEATURE_AUDIT` / `METRIC_COUPLING` / `DATA_AUDIT` 边界；
  2. **同类深挖发现 `FEATURE_AUDIT` 环形图未传 `category_field`**：`agent/graph.py::_dispatch_evidence_step()` 派发 `PIE_CHART` 时未传入 `category_field="codeUsrSpfFlag"`，导致 `tools/render_chart.py` 回退为 `ueLayerNum` 或 `cell_key`，且当 ETL 因 `codeUsrSpfFlag` 全空将其裁剪时无法正确渲染“标志位为空 (NULL)”构成图。
- **修复方案**：
  1. **全 10 类意图 Post-LLM 双向护栏矩阵 + 审计可观测性（`schemas.py` + `agent/intent_router.py`）**：
     - 抽取共享强信号正则（`_FEATURE_AUDIT_RE`、`_COUPLING_RE`、`_DATA_AUDIT_RE`、`_MULTI_BENCHMARK_RE`、`_AB_VERB_RE`）作为规则层与后置护栏的单一事实源；
     - 强化 LLM 路由系统提示词，明确 `FEATURE_AUDIT` / `METRIC_COUPLING` / `DATA_AUDIT` 判别边界；
     - 在 LLM 返回后建立覆盖全部 10 类 `PrimaryIntent` 的双向硬护栏（既防止 LLM 将强信号问句降级为 `METRIC_OBSERVE`/`DATA_AUDIT`，也防止无信号误升格为 `FEATURE_AUDIT`/`METRIC_COUPLING`/`AB_COMPARISON`/`MULTI_BENCHMARK`/`MICRO_DRILLDOWN`/`SESSION_CONTROL`/`OOS`）；
     - 在 `IntentParseResult` 新增 `rule_intent`、`llm_raw_intent`、`guardrail_override_reason` 三个审计字段，直接落盘至 `agent_trace` 的 `intent_parsed` 日志，便于一线排障一目了然；
  2. **`FEATURE_AUDIT` 环形图字段绑定与全空兜底（`agent/graph.py` + `tools/render_chart.py`）**：
     - `FEATURE_AUDIT`（主/副意图）派发 `PIE_CHART`/`BAR_CHART` 时显式传入 `category_field="codeUsrSpfFlag"`；
     - `render_chart.py` 将 `codeUsrSpfFlag` 映射为人类可读的互斥分类（`生效 (ON=1)` / `未生效 (OFF=0)` / `标志位为空 (NULL)` / `DTX 排除 (resourceDtxStatus≠0)`），并在全空被 ETL 裁剪场景下依然精准渲染“标志位为空 (NULL)”环形图并标记 `coverage_status="partial"`。
- **回归用例**：`tests/test_real_data_e2e.py::test_post_llm_guardrails_protect_feature_audit_coupling_and_data_audit`。

---

### V-26：SPF 饼图缺占比、追问“未生效原因和占比”返回空结果，以及固化 OFF 5 条件拆解
- **复现场景**：轮 1 询问 `"这份数据中的spf生效情况"` 输出正常但饼图仅见数值未显占比；轮 2 追问 `"未生效原因和占比"` 返回空结果。
- **根因定位**：
  1. **规则词表 + 继承阻断 + 反向护栏三重叠加**：`"未生效原因和占比"` 不含 `SPF` 关键字未命中 `_FEATURE_AUDIT_RE`，规则层落入兜底 `DATA_AUDIT`；`_apply_context_inheritance()` 又将 `DATA_AUDIT` 直接排除在继承之外，且未实现 `FEATURE_AUDIT` 追问延续；当在线 LLM 正确判回 `FEATURE_AUDIT` 时，反被 V-25 反向护栏 `unjustified_feature_audit` 打回 `DATA_AUDIT`；
  2. **缺少固化的 SPF OFF 多因拆解引擎**：`data/metrics.py` 此前未固化执行 `knowledge_assets/features/spf.md` 定义的 5 必要条件（`c1..c5`）三值判定、Layer-2 共现核查与残余待查异常象限；
  3. **饼图渲染未配置百分比格式化器**：`app/static/index.html` 与 `reporting/chart_html.py` 的 `pie` 系列未设置 `label.formatter` 与 `tooltip.formatter`，仅见名称/数值不见 `%`。
- **修复方案**：
  1. **固化 SPF 5 条件 OFF 多因拆解与条件步条形图（`data/metrics.py` + `tools/compute_stats.py` + `tools/render_chart.py` + `agent/graph.py`）**：
     - 在 `compute_activation_ratios_three_tier()` 中固化 `_compute_spf_off_breakdown()`，对 `codeUsrSpfFlag=0` 样本自动按 `c1(srsSpfSwitch=0)`、`c2(isAiranActInd=0)`、`c3(preSinr>spfPreSinrThd)`、`c4(codeUsrSpfSw=0)`、`c5(preSinrUeCurr>spfPreSinrThd)` 执行三值判定，统计非互斥命中条数与占 OFF 内部 `%`、残余待查（`residual_off_anomaly` + `spfFreqEnFlag=0`/`spfFreqCdtEnFlag=0`）、缺列/空值未明原因，以及 `c4` 的 Layer-2 共现（非 1T4R/2T4R 终端形态、`compFlag!=0`），全量注册 `ClaimableMetric`；
     - 存在 `OFF > 0` 时自动追加 `BAR_CHART`（`category_field="spf_off_reasons"`）展示未生效原因条形图，并在 `graph.py` 报告合成中完整呈现（追问未生效原因时自动置顶）；
  2. **饼图与条形图双显数值 + 占比（`index.html` + `chart_html.py` + `render_chart.py`）**：`pie` 配置 `label.formatter: "{b}\n{c} ({d}%)"` 与 `tooltip.formatter: "{b}: {c} ({d}%)"`，并在 ChartSpec 扇区数据中直接写入 `pct`；`bar` 配置自适应中文左侧边距与右侧 `数值 (占比%)` 标签；
  3. **修复 `FEATURE_AUDIT` 词表、继承与反向护栏（`agent/intent_router.py`）**：扩展 `_FEATURE_AUDIT_RE` 涵盖 `未生效/不生效/OFF原因/生效原因`；区分显式 `DATA_AUDIT` 与兜底 `DATA_AUDIT`，在 `_apply_context_inheritance()` 打通 `FEATURE_AUDIT` 追问延续；反向护栏 `unjustified_feature_audit` 充分尊重 `FEATURE_AUDIT` 会话上下文。
- **回归用例**：`tests/test_real_data_e2e.py::test_spf_off_reason_breakdown_followup_and_pie_percentages`。

---

### V-27 & V-28：1-to-N 伴随指标联动扫描执行体、历史事件指代解析与跨轮时间窗继承（消除答案回转）
- **复现场景（4 轮实测对话）**：
  - 轮 1：`"ta在不同小区变化"` → `METRIC_OBSERVE` 正常；
  - 轮 2：`"存在相同时间一个小区ta突变另一个没突变的时间吗"` → `ANOMALY_DIAGNOSE` 全时段 294 处变点；
  - 轮 3：`"01:34这个时间内的变化是怎么样"` → `01:34` 窗口内细化出 `01:34:56 (SFN 151)` 小区 `101_1` `18→74` 突变；
  - 轮 4：`"从数据上看18突变到74这个时间点有没有什么指标跟随一起变化，这个突变可能是什么引起的"` → 被打回 `ANOMALY_DIAGNOSE` 无任何耦合分析，且返回与轮 2 **逐字相同**的全时段答复（答案回转）。
- **根因定位**：
  1. **耦合词表、护栏与执行体三重缺失（V-27）**：`_COUPLING_RE` 缺少“跟随/一起变化/伴随/可能是什么引起”类措辞，被“突变”抢走给 `ANOMALY_DIAGNOSE`；更核心的是 `graph.py` 与 `analyze_series.py` 原来只支持固定 2 指标（缺省硬编码 `["taValue", "srsUeNiDb"]`），没有 1-to-N 全表伴随指标扫描执行体，也缺少 `METRIC_COUPLING` 专属报告合成模板；
  2. **无事件指代解析机制且 `wall_time_range` 无跨轮继承通道（V-28）**：轮 3 检出的变点事件与 `01:34` 时间窗均未保存在 `InheritedSessionContext` 中，轮 4 说 `"18突变到74这个时间点"` 时无法映射到 `01:34:56 (SFN 151)`，时间范围重置为 `None`（全时段），叠加上意图回退 `ANOMALY_DIAGNOSE`，直接命中轮 2 同口径查询导致答案逐字回转。
- **修复方案**：
  1. **1-to-N 全表伴随变化/耦合扫描引擎（`data/waveform.py` + `tools/analyze_series.py` + `agent/graph.py`）**：
     - 新增 `scan_co_moving_metrics()`：以锚点指标（如继承的 `taValue`）与锚定事件（如 `小区 101_1, 01:34:56, SFN 151`）为中心，自动扫描 `v_l1_srs_valid` 全表数值观测指标（排除 ID/坐标列），同时计算全窗 Spearman $\rho$ / Pearson $r$ 与事件前后瞬态跳变（`val_before → val_after`、`delta`、`z_shift`），区分**显著跟随变化指标**与**保持平稳的关键排除参考指标**，输出基于观测数据的物理成因假设线索并支持 `taValue/srsMaxTmDelay` `code_handoff_payload`；
     - 在 `graph.py::_synthesize_verified_report()` 新增 `EvidenceType.METRIC_COUPLING` 专属零幻觉报告模板，并在 `verifier.py` 补齐描述性中文指标计数豁免；
  2. **历史事件库 + 事件指代解析 + 跨轮时间窗继承（`schemas.py` + `agent/graph.py` + `agent/intent_router.py`）**：
     - `InheritedSessionContext` 新增 `active_time_range` 与 `known_events`（`_build_inherited_context()` 自动从历史 `changepoint_scan` 产物按最新轮次优先提取结构化变点）；
     - `IntentParseResult` 新增 `resolved_event_anchor` 与 `time_range_source`（`explicit / event_anchor / inherited_turn / none`）；
     - 新增 `_resolve_event_reference()`：支持数值跳变指代（`18突变到74` / `从18跳到74`）、SFN 指代（`SFN 151` / `frm151`）与回指代词（`这个时间点/这个突变/刚才的突变`），命中后自动生成事件局部时间窗 `[t-15s, t+10s]` 并清除误触发的未识别时间告警；
     - 建立 `wall_time_range` 跨轮继承通道（聚焦追问自动沿用上一轮时间窗，显式说“全时段/全局”时重置），同时扩展 `_TIME_AT_RE` 直接匹配 `01:34这个时间内`；
  3. **耦合意图词表与 Post-LLM 护栏优先级修复（`agent/intent_router.py`）**：扩展 `_COUPLING_RE` 覆盖跟随/一起变化/伴随/什么引起类措辞，强化 LLM 提示词，并确保有耦合伴随信号时 `METRIC_COUPLING` 优先于 `ANOMALY_DIAGNOSE`（不被打回变点扫描）。
- **回归用例**：`tests/test_real_data_e2e.py::test_four_turn_event_reference_comoving_coupling_and_no_rollback`。

---

### V-29：固化 L2 537 + L1 SRS 基于 AMBR 拉齐的 5 步联合对照分析流程与工具
- **业务背景与前提**：实验室或外场特性对比测试中，同一测试用户的 `ambr` 在两组测试间保持不变，但单次测试过程中由于重接入/切换，一个 `ambr` 可能先后对应多个 `crnti`。此前 `l2_537/v1.yaml` 仅包含基础关联列，且 `cross_layer_l1_l2.yaml` 仅定义了按 `crnti` 的通用关联，尚未将无线专家日常的 5 步 L2 537 + L1 SRS 联合分析 SOP 固化为开箱即用的工具与标准化图表流。
- **固化实现方案**：
  1. **知识资产补全与 Playbook 固化**：
     - `knowledge_assets/field_catalog/l2_537/v1.yaml` 补全 `ambr / tti / uwDate / uwTime / schErrCode / schType / tb0TbByteLength / allocRbNum / weightTypeDlsch / suOrMuFlag / suRank / schRank / cw0SuMcs / tb0SchMcs` 全部 `VERIFIED` 字段定义；
     - `knowledge_assets/field_catalog/l1_srs/v1.yaml` 将 `cheReliaRho` 升级为 `VERIFIED`（`CHANNEL_DISPERSION`、`scale: 1/32767`）；
     - `knowledge_assets/playbooks/cross_layer_l1_l2.yaml` 固化为 5 步 `JOINT_L1_L2_ANALYSIS` 剧本，并新增操作手册 `docs/07_JOINT_L2_537_L1_SRS_WORKFLOW.md`。
  2. **5 步核心计算内核（`src/srs_agent/data/joint_l1_l2.py` + `src/srs_agent/data/etl_l2_537.py`）**：
     - **步骤 1（`extract_ambr_crnti_mapping`）**：从 L2 537 提取 `ambr ↔ 多 crnti` 映射、各 `crnti` 起止时间段，并检测跨 AMBR 复用同一 `crnti` 的潜在冲突以启用时间窗消歧；
     - **步骤 2（`compute_l2_537_user_kpis`）**：严格按 `schErrCode == 0x0 AND schType == DRB` 过滤，精确计算 `谱效 = SUM(tb0TbByteLength)/SUM(allocRbNum)`、`SRS/PMI/开环权占比`、`SU/MU 占比` 及均值 Rank/MCS；
     - **步骤 3（`extract_l2_537_user_series`）**：按 `tti` 升序提取每个 AMBR 的 `suRank / schRank` 与 `cw0SuMcs / tb0SchMcs` 墙钟（`HH:MM:SS`）时序序列；
     - **步骤 4（`compute_l1_srs_user_summary_and_series`）**：按 AMBR 关联其全部 `crnti`（必要时叠加时间窗）统计特性生效比例、均值 `usrRsrp / preSinr / srsUeNiDb`，抽取 `cheReliaRho[0..1]/32767`、`instBfSinrGain[0..1]`、`portFreqRsrpUser[0..3]` 与特性标志位序列，并自动扫描 `bwpId` 切换点及 `bwpReConfigFlag == 1` 生成竖虚线标注；
     - **步骤 5（`compare_joint_ambr_ab`）**：双组 A/B 模式下自动取共有 `ambr` 交集拉齐，计算全量 L2/L1 绝对差值与相对变化率、输出底噪/RSRP 环境一致性核验及 L1→L2 增益归因链。
  3. **标准化 5 图可视化、原子工具、编排、API 与 CLI**：
     - `schemas.py` + `reporting/chart_spec.py` + `reporting/chart_html.py` + `app/static/index.html` 支持 `x_unit="epoch_ms"`（`HH:MM:SS` 墙钟轴）、连续指标折线 `line_metric`、右侧独立 `[0, 1.25]` 阶梯轴 `flag_overlay` 及 `bwp_switch / bwp_reconfig` 竖虚线；
     - 新增原子工具 `src/srs_agent/tools/joint_analysis.py::run_joint_ambr_analysis()`（单组输出 5 张单面板图，A/B 双组输出 5 张上下拉齐分面对比图，全量注册 `ClaimableMetric`）；
     - `agent/intent_router.py` + `agent/graph.py` + `verifier.py` 打通自然语言触发 `cross_layer_l1_l2_v1` 并合成零幻觉 `CONCLUSIVE` 联合对照报告；
     - `app/api_server.py` 新增 `POST /api/datasets/{dataset_id}/attach-l2` 与 `POST /api/joint-analysis`；`app/cli.py` 新增 `srs-agent attach-l2` 与 `srs-agent joint-analyze`。
- **回归用例**：`tests/test_real_data_e2e.py::test_joint_l2_537_l1_srs_5step_ambr_ab_workflow`。

---

### V-30：真实工作台接入 V-29 联合看板、`gemini-frontend-design` 排版重构与 Pie/Bar 渲染根治
- **复现问题**：
  1. 真实工作台前端此前仅支持通用 Markdown 与平铺图表按钮，未集成 V-29 联合分析的 AMBR 切换、KPI 对比网格、步骤 1 多 CRNTI 分段与 22 项 L2+L1 筛选表，且缺少前端挂载 L2 537 的入口；
  2. 结论文本为分号拼接的单一大段，缺少段落与分点；中间对话流与右侧报告区排布拥挤、200+ 条原始断言表直接铺展影响核心结论阅读；
  3. 浏览器实测验收阶段顺带定位到一个自 V-26 潜伏的前端缺陷：`renderChartFromSpec()` 在 `pie` 与 `bar` 分支中引用了未定义变量 `textColor`（正确变量名为 `titleColor`），导致工作台点击 SPF 审计轮次时饼图与条形图区域呈现空白。
- **修复与优化方案（遵循 `gemini-frontend-design` 规范）**：
  1. **结论文本全面段落化与分点化（`src/srs_agent/agent/graph.py`）**：重构 `joint_art`、`coup_art`、`cp_art`、`act_art` 与通用 `claims` 全部合成模板，拆分为总述段、加粗小节头与多级 `- ` 列表，同时严格维持 `verifier.py` 零幻觉核验 `CONCLUSIVE`；
  2. **真实工作台接入 V-29 完整交互（`api_server.py` + `index.html` + `styles.css`）**：
     - 后端新增 `GET /api/artifacts/{artifact_id}/summary` 与 `POST /api/datasets/{dataset_id}/attach-l2-upload`；
     - 左侧数据集列表显示 `SRS+537` 状态并提供 `+537` 按钮，复用统一弹窗支持服务器浏览与本地直传挂载 537 CSV；检测到 L2 537 挂载时在输入框上方展示“执行 5 步联合分析”快捷条；
     - 当轮次包含 `joint_l1_l2_analysis` 产物时，右侧自动激活 `联合看板` 视图与 AMBR 联动选择器：顶部 ECharts 区仅展示当前 AMBR 对应的 5 张标准图（`图1 · L2 Rank` ~ `图5 · L1 Port RSRP`），下方呈现对称 3×2 细线 KPI 差值网格、步骤 1 多 CRNTI 分段、步骤 2/4.1/5 筛选对比表、无线环境拉齐核查与 L1→L2 收益归因链；
  3. **中间对话流与右侧报告排版升级（`index.html` + `styles.css`）**：
     - 升级 `renderMarkdownSafe()` 支持嵌套子列表、`核心结论` 2.5px 左侧色条引导块（`.report-conclusion-block`）与超 10 条证据链断言表的默认折叠 `<details class="claims-accordion">`；
     - 中间对话流改用清晰问题块（`.turn-q-block`）+ 结构化 Markdown 结论（长结论自动渐变收起并提供“展开完整结论 / 收起”切换）+ 点分隔元信息底栏；
  4. **浏览器双轮实测修复**：根治 `index.html` `pie/bar` 图表 `textColor` → `titleColor` 空白缺陷，水平条形图增加 `containLabel: true` 左留白，修复单行输入框占位符裁切并补充内联 SVG favicon 消除 404。
- **验证与回归**：桌面深/浅色（`1440×900`）与移动端（`390×844`）浏览器双轮实测零控制台报错、零水平溢出；`tests/test_real_data_e2e.py::test_joint_l2_537_l1_srs_5step_ambr_ab_workflow` 补齐 `summary` 与 `attach-l2-upload` 断言，全量 26/26 回归通过。

---

### V-31：537 数据读取卡住根治（表头自动分流 + 零窗口单趟流式入库 + `+537` 非阻塞分片进度条）
- **复现现象**：实测导入或挂载 L2 537 调度跟踪 CSV 时界面长时间卡住无响应，无法感知处理进展。
- **两层根因定位**：
  1. **主入口默认误走重型 L1 SRS 流程**：用户点击工作台 `+ 导入数据` 或批量导入同时含 SRS/537 的目录时，`etl_srs.py::ingest_dataset()` 无条件走 L1 SRS 管道（`fast_prescan` 逐行预扫描 + 800 表达式 Pass 1 列活跃度与类型推断 + 流控/时间连续性补齐 + 阵列 Parquet 拆分），面对 200+ 列大体积 L2 537 CSV 不仅严重耗时卡顿，还会错误登记为 `source_types=["l1_srs"]` 导致无法触发 537 联合视图；
  2. **L2 537 入库器自身存在全表物化与同步阻塞瓶颈**：
     - 旧版 `etl_l2_537.py` SQL 中两处使用 `ROW_NUMBER() OVER ()`，在 DuckDB 中触发全表窗口物化与内存膨胀，且未显式限制 `threads / memory_limit / temp_directory`；
     - 旧版使用 `read_csv(..., auto_detect=true)` 对宽表反复嗅探且丢弃 `normalize_headers_dynamic` 产生的重名/TLV 规范列名，遇 GBK 或带双引号/尾随空列 CSV 易卡死或报错；
     - 前端 `+537` 挂载走同步阻塞 `POST /api/datasets/{id}/attach-l2` 与单请求 `FormData` `attach-l2-upload`，大文件极易触发浏览器超时或 Windows `WinError 64`，且全程无后台任务进度条与逐文件日志。
- **修复方案**：
  1. **毫秒级表头自动识别与分流（`data/header_norm.py` + `data/input_resolver.py` + `data/etl_srs.py`）**：
     - 新增 `detect_csv_source_type(norm_headers, file_name)`，依据 L2 537 特征列（`schErrCode / schType / tb0TbByteLength / allocRbNum / weightTypeDlsch / suOrMuFlag / ambr / suRank / schRank / cw0SuMcs / tb0SchMcs` 等）与 L1 SRS 特征列在 `<1ms/文件` 精准判别来源类型；
     - `resolve_input_files(source_type="auto")` 自动发现目录下 SRS 与 537 CSV；
     - `ingest_dataset()` 对每个文件先做表头判别，自动登记真实 `source_types`（纯 537 / 纯 SRS / 混合 `["l1_srs", "l2_537"]`），凡识别为 `l2_537` 的文件直接旁路至 `ingest_l2_537_file()`，彻底绕过 SRS Pass 1/流控/时间对齐！
  2. **重构 L2 537 零窗口单趟流式入库引擎（`data/etl_l2_537.py`）**：
     - 用 DuckDB `CREATE TEMP SEQUENCE __l2_rid START 1` + `nextval('__l2_rid')` 彻底替代 `ROW_NUMBER() OVER ()`（实测 10 万行 CSV 流式转 ZSTD Parquet 仅需 `~0.37s`）；
     - 显式传入规范化全列字典 `columns={col: 'VARCHAR', ...}` 并关闭 `auto_detect=false`，流式 `TRY_CAST` 已知数值列并剔除尾随 `unnamed_col_*` 空列，自动探测引号字符并支持无引号回退，配齐 `threads / memory_limit / temp_directory / preserve_insertion_order=false / ROW_GROUP_SIZE 100000`；
     - `attach_l2_537_to_dataset()` 接入 `progress_callback` 与线程池多文件并发入库。
  3. **`+537` 全链路升级为非阻塞异步任务 + 16MB 分片直写上传（`app/api_server.py` + `app/static/index.html`）**：
     - 后端新增 `POST /api/datasets/{dataset_id}/attach-l2-jobs` 非阻塞挂载端点，并扩展 `POST /api/datasets/upload-sessions` 支持可选 `target_dataset_id`，使本地上传 537 大文件同样走 16MB 幂等分片直写（3 次自动续传重试）与后台异步入库；
     - 前端 `STAGE_LABEL_MAP` 新增 `TRANSCODE` 与 `L2_537_STREAM_ETL` 阶段提示，侧栏区分显示 `L2 537` 与 `SRS+537` 徽章，`+537` 浏览与上传均接入统一实时进度条、逐文件耗时与日志流。
- **回归用例**：`tests/test_real_data_e2e.py::test_l2_537_auto_detect_streaming_and_async_attach_jobs`。

---

### V-32：全链路取消控制与同类卡滞/残留场景治理（导入取消 + 上传中止 + 停止分析 + 数据/会话删除 + 重启自愈）
- **需求背景**：导入异常/畸形大文件或误选文件时，此前缺少取消控制导致无法主动终止任务；同时同类场景（本地大文件分片上传中途反悔、大表复杂诊断分析卡顿、入库失败/中断后侧栏遗留异常数据集、服务异常重启后僵尸 `INGESTING` 状态永久轮询）也需要系统化闭环治理。
- **架构与实现方案**：
  1. **统一取消令牌与 DuckDB 原生强中断（`src/srs_agent/cancel.py`）**：
     - 新增线程安全 `CancellationToken` 与 `OperationCancelledError`，提供 `bind_duckdb(con)` 与 `contextvars` 活跃令牌 `activate()`；调用 `cancel()` 不仅置位取消标志，还会同步对所有绑定中的 DuckDB 连接触发原生 `con.interrupt()`，实现重型 SQL / CSV 流式读取毫秒级强中断；
  2. **导入与 `+537` 挂载全阶段可取消与自动清理（`header_norm.py` + `etl_srs.py` + `etl_l2_537.py` + `api_server.py`）**：
     - GBK→UTF-8 转码（4MB 分块）、UNC 暂存拷贝、行结构预扫描（每 16,384 行）与 DuckDB Pass1/Pass2/L2 537 流式入库全面接入 `cancel_token`；
     - 新增 `POST /api/datasets/import-jobs/{job_id}/cancel`；取消新建数据集导入时自动删除半成品 Parquet 目录与 SQLite 僵尸记录，取消 `+537` 挂载时清理本批半成品且保持原有 L1 SRS 数据集完好无损；
  3. **同类场景 1 —— 本地 16MB 分片上传中止与磁盘清理**：
     - 新增 `DELETE /api/datasets/upload-sessions/{batch_id}`，前端调用 `xhr.abort()` 立即断开当前分片传输，服务端标记批次作废并删除 `uploads/{batch_id}` 磁盘残片，拦截迟到分片与提交（HTTP 409）；
  4. **同类场景 2 —— 诊断分析轮次随时“停止”（`duckdb_session.py` + `agent/graph.py` + `api_server.py`）**：
     - `open_session_duckdb()` 自动绑定活跃 `CancellationToken`，`SRSOrchestrator.run_turn()` 在意图解析、每步工具调用与报告合成前检查取消；
     - 新增 `POST /api/sessions/{session_id}/cancel-turn`，前端发送按钮旁在分析中显示“停止”按钮，同步触发浏览器 `AbortController.abort()` 与服务端 DuckDB `con.interrupt()`；
  5. **同类场景 3 & 4 —— 异常数据集/会话清理与服务重启僵尸自愈（`metadata_db.py` + `api_server.py` + `index.html`）**：
     - 新增 `DELETE /api/datasets/{dataset_id}`（若仍在入库则先自动中断任务，同步删除 SQLite 记录与磁盘 Parquet）与 `DELETE /api/sessions/{session_id}`（先中断活跃分析轮次再清理会话与轮次）；
     - 服务启动 `create_app()` 自动调用 `recover_stale_ingesting_datasets()`，将上次崩溃/强杀遗留的 `INGESTING` 僵尸数据集恢复为 `PARTIAL_READY` 或 `FAILED`，杜绝前端永久轮询；
     - 工作台导入弹窗底部、左侧浮动后台导入条均提供一键 `取消导入` 按钮，侧栏会话与数据集行提供 `×` 删除入口。
- **回归用例**：`tests/test_real_data_e2e.py::test_v32_import_upload_turn_cancellation_and_cleanup`。

---

### V-33：数据导入支持配置文件夹路径与按文件名前缀确定性分流（`NR_SRS*`→SRS、`Dest_T537*`→L2 537）
- **需求背景**：外场与实验室一次测试通常将同轮抓包的 SRS（`NR_SRS*.csv`）与 L2 537（`Dest_T537*.csv`）放在同一个测试文件夹（含子目录）内；逐一勾选单文件效率低，且要求明确按文件名前缀决定处理管道，避免 537 数据误入 SRS 流程。
- **实现方案**：
  1. **文件名前缀优先分流（`data/header_norm.py` + `data/input_resolver.py` + `data/etl_srs.py`）**：
     - 新增 `classify_source_type_by_filename(file_name)`：凡以 `NR_SRS` 开头（忽略大小写）确定性归为 `l1_srs`，凡以 `Dest_T537` 开头（忽略大小写）确定性归为 `l2_537`；未命中明确前缀时自动回退至 `<1ms` 表头特征判别；
     - `DEFAULT_SRS_FILE_RE` / `DEFAULT_L2_537_FILE_RE` / `DEFAULT_AUTO_FILE_RE` 显式纳入 `NR_SRS*.csv` 与 `Dest_T537*.csv`，目录递归扫描自动跳过 `sys_info*`、`*_temp.csv` 与非目标 CSV（如 `Dest_T538*`）；
     - `ingest_dataset()` 整目录单路径导入且未手动填写名称时，自动采用文件夹名称作为数据集展示名，并自动登记混合 `source_types=["l1_srs", "l2_537"]`，入库后即刻可执行 5 步 AMBR 联合分析。
  2. **工作台文件夹路径配置与本地文件夹选择（`app/api_server.py` + `app/static/index.html` + `app/static/styles.css`）**：
     - `GET /api/fs/browse` 支持通过 `normalize_input_path` 浏览本地与 Windows UNC/SMB 路径，并按文件名前缀返回每项 `detected_source` 与目录直属命中计数 `dir_match_counts`；
     - **服务器目录浏览页签**：路径栏新增 `+ 添加此文件夹`（支持直接粘贴本地目录或 `\\服务器\共享目录` 一键加入导入列表），目录列表中每个子文件夹自带复选框可直接勾选递归导入，文件行展示 `SRS` / `537` 分流标签；
     - **本地文件上传页签**：新增 `选择本地文件夹（自动筛选）` 按钮（`webkitdirectory`），一键选中本地文件夹并自动筛选其中 `NR_SRS*` 与 `Dest_T537*` CSV、回填文件夹名作为默认数据集名称。
- **回归用例**：`tests/test_real_data_e2e.py::test_v33_folder_import_and_filename_prefix_routing`。

---

### V-34：数据字段与数组族 `dtype` 白名单扩展支持 `uint8 / uint16 / uint32`
- **需求背景**：基带 C/C++ 结构体字段与数组族大量采用无符号整型（`uint8` / `uint16` / `uint32`），此前 `validator.py::VALID_ARRAY_DTYPES` 与 `etl_srs.py::load_catalog_dtypes()` 仅覆盖有符号 `int8 / int16 / int32 / int64`，Code Agent 或人工补全无符号字段时会触发静态门禁报错或漏掉显式整型转换。
- **修改方案**：
  1. `src/srs_agent/knowledge/validator.py`：统一 `VALID_FIELD_DTYPES` 与 `VALID_ARRAY_DTYPES`，新增 `uint8`、`uint16`、`uint32`（同步兼容 `uint64` 与 `bool`），并对标量 `fields` 补齐 `dtype` 白名单校验；
  2. `src/srs_agent/data/etl_srs.py::load_catalog_dtypes()` 与 `prototypes/etl_benchmark.py`：将 `uint8 / uint16 / uint32 / uint64` 统一映射为 DuckDB `BIGINT`（完整容纳 `0..4,294,967,295` 且减法差值运算不会发生无符号下溢回绕），同步支持 `bool/boolean → BOOLEAN`；
  3. `knowledge_assets/field_catalog/l1_srs/README.md`：更新字段与数组族示例注释，明确标注 `uint8 / uint16 / uint32`。
- **回归用例**：`tests/test_v61_all_fixes.py::test_knowledge_assets_validator_passes_and_catches_c_prefix_typos`。

---

### V-35：确定性因果深挖引擎、声明式领域因果图（有界 2 轮假说核查）、同步多面板联动图与受控 `{{claim:id}}` LLM 因果综合
- **需求背景**：在单用户双频同射频拉远（单小区 `taValue` 突变而对照小区平稳）等复杂根因排查场景下，旧版 `scan_co_moving_metrics` 存在 24 列硬截断（遗漏未映射基带内部列）、缺少双小区 DiD 差分对照、无 Lead-Lag 领先/滞后因果序与非线性阈值触发挖掘、无数组级与离散状态核查，且缺乏领域假设证伪闭环与同步堆叠可视化。
- **架构与实现方案（Batch 1 + Batch 2）**：
  1. **确定性因果深挖引擎（`src/srs_agent/data/waveform.py` + `src/srs_agent/tools/analyze_series.py`）**：
     - 移除 `[:24]` 硬截断，通过 DuckDB 分块单遍预筛扫描 `v_l1_srs_valid` 全部数值列（含未映射内部列并常驻领域核心列），全量遵守 `CancellationToken`；
     - 完整向后兼容旧版返回键，新增 `discrete_flips`（离散/标志/配置及 `crnti` 状态翻转检测）、`did_comparison`（自动识别平稳 `peer_cell`，区分 `common_drift_threshold_gap` / `cell_exclusive_jump` / `common_drift_no_gap`）、`lead_lag_analysis`（起偏领先帧数与滞后互相关，标注 `LEADING` / `COINCIDENT` / `LAGGING`）、`threshold_rules`（1D 决策树桩最优门限 `T*`、条件异常率与 Lift、双小区越阈对比）与 `array_metric_changes`（兼容 `v_l1_srs_arrays` 宽/长表及扁平 `family[idx]` 列）；
     - 新增 `extract_causal_coupling_series()` 输出帧对齐双小区多指标画图数据包；`run_analyze_series` 支持 `peer_cell / focus_metrics / focus_arrays` 并为全量因果证据注册确定性 `ClaimableMetric`。
  2. **同步多面板因果联动图（`src/srs_agent/reporting/chart_spec.py` + `chart_html.py` + `tools/render_chart.py`）**：
     - 新增 `build_causal_coupling_chart_spec()` 与 `render_causal_coupling_chart()`（并接入 `run_render_chart(chart_type="causal_coupling")`），以动态高度堆叠主指标 + Top 3 耦合指标（实线目标小区 vs 虚线对照小区），支持跨全子图联动 `axisPointer`、共享底部 `dataZoom`、贯穿事件竖虚线与阈值 `T*` 水平参考线。
  3. **声明式 5G NR 领域因果图与有界假说评估器（`knowledge_assets/playbooks/causal_graphs/ta_anomaly.yaml` + `src/srs_agent/knowledge/causal_graph.py` + `validator.py`）**：
     - 新增 `ta_anomaly_causal_graph`（6 类基带物理假设 `H1`~`H6`）与 `load_causal_graphs` / `find_causal_graph_for_metric` / `evaluate_causal_hypotheses`，确定性输出 `CONFIRMED / PLAUSIBLE / FALSIFIED / INSUFFICIENT_DATA` 排序及严格有界（`<= 2` 轮）的 `followup_plan`；
     - 扩展 `validator.py` 校验 `playbooks/causal_graphs/*.yaml` 并修复 docstring `SyntaxWarning`。
  4. **编排器闭环、路由护栏与受控 `{{claim:id}}` LLM 因果综合（`src/srs_agent/agent/graph.py` + `intent_router.py`）**：
     - `intent_router.py` 新增 `_CAUSAL_DEEP_DIVE_RE`，确保双小区拉远归因与关系挖掘问句稳定路由至 `METRIC_COUPLING`，同时保持 30/30 Golden Set 100% 准确；
     - `graph.py` 升级 `METRIC_COUPLING` 为 Round-1 扫描 → 领域因果图评估 → 严格至多 1 次 Round-2 定向复扫（记录 `hypothesis_rounds` 至 trace 与 `metadata`）→ 自动挂载 `causal_coupling` 同步堆叠图；
     - 构建 5 节零幻觉确定性 Markdown 因果诊断报告，并新增 `_try_controlled_llm_causal_synthesis()`：仅投喂冻结 `ClaimableMetric` 表与假设结论、严禁裸数字并经 `verifier.py` 双重核验，未配置 LLM 或检出任意违规时自动无缝回退确定性报告。
- **回归用例**：`tests/test_causal_deep_dive.py`（6/6 全通过）及全量 `tests/` + 30/30 Golden Set 回归通过。

---

### V-36：L1 SRS Pass 2A 大文件（220 MB）解析极速优化（Pass 2A 提速 13.2x，全流程提速 7.7x+）
- **实测问题**：现场验证 ~220 MB CSV 文件解析耗时 3~5 分钟，主要卡在 Pass 2A。基于真实样本（4,186 列）构造 219.96 MB（52,671 行）仿真数据逐子步剖析发现：
  1. **头号瓶颈（占 Pass 2A 90.9%）**：`etl_srs.py` 中 `con.executemany("INSERT INTO tmp_coords ...", coords_rows)` 逐行绑定插入吞吐仅 ~648 行/秒（5.2 万行耗时 `81.31s`，15 万~20 万行需 3~5 分钟）；`tmp_row_struct` 存在同款隐患；
  2. **次要瓶颈 A**：Pass 2A `stage_flow` 将全部 111~300+ 宽表列带入 5 级 `LAG`/`SUM`/`ROW_NUMBER`/`MIN` 窗口算子，且 `ROW_NUMBER() OVER ()` 强制单线程顺序扫描；
  3. **次要瓶颈 B**：`time_align.py::_parse_wall_epoch()` 未兼容斜杠日期（`2026/10/11`）导致每行先抛 `ValueError` 再回退 `strptime` 且无缓存（耗时 `2.27s`），且同 slot 锚点检查存在 `range(pos, len(anchors))` 隐藏 $O(N^2)$ 循环；
  4. **次要瓶颈 C**：`config.py` 默认 `duckdb_threads=2`，多核机器无法跑满 CPU。
- **修改方案（零新增第三方依赖）**：
  1. `src/srs_agent/data/etl_srs.py`：新增 `_bulk_load_temp_table_via_csv()` 零依赖流式临时 CSV + DuckDB `read_csv` 向量化导入，全面替换 `tmp_coords` 与 `tmp_row_struct` 的 `con.executemany`（附每 2 万行取消点检查及 `finally` 即时清理）；将 Pass 2A 拆分为 `TEMP SEQUENCE` 并行转码 `stage_raw` + 仅 6 窄列流控窗口 `stage_flow_meta`，Pass 2B 同样改用 `TEMP SEQUENCE` 消除双次 `ROW_NUMBER() OVER ()`；
  2. `src/srs_agent/data/time_align.py`：`_parse_wall_epoch` 优先 `'/' -> '-'` 走零异常 `fromisoformat`，引入 `(uwDate, uwTime)` 局部缓存、紧凑并行列表替代 15 万+ 临时字典分配，并将同 slot 锚点扫描改为 `while` 提前截断消除 $O(N^2)$ 隐患；
  3. `src/srs_agent/config.py`：`AppSettings.duckdb_threads` 在未显式设置 `SRS_DUCKDB_THREADS` 时按 `max(2, min(8, os.cpu_count()))` 自动适配多核。
- **实测效果（同份 219.96 MB / 52,671 行 × 4,186 列，2 vCPU）**：
  - `tmp_coords` 写回：`81.31s` → `0.32s`（**253x 提速**）；
  - Pass 2A 合计：`89.44s` → `6.78s`（**13.2x 提速**）；
  - 端到端总耗时：`94.33s` → `12.26s`（**7.7x 提速**；多核机器 + 15 万~20 万行场景预计由 3~5 分钟压至 10~20 秒级）。
- **回归用例**：`tests/test_v61_all_fixes.py::test_v36_pass2a_bulk_load_narrow_flow_and_time_align_perf` 及全量 `pytest -v tests/` 通过。

---

### V-37：8 线程超宽表调度税与内存膨胀复核（回退单连接默认 2 线程 + 消除 `nextval` 序列锁）
- **实测反馈与复现验证**：现场实测 `duckdb_threads=8` 性能反降。使用 220 MB / 4,186 列（Pass 1 含 5,754 个聚合表达式）实测 `threads = 1 / 2 / 4 / 8` 证实：
  - `threads=1`：Pass 1 `7.731s`，Pass 2A `5.926s`；
  - **`threads=2`（最优甜点）**：Pass 1 **`3.796s~4.025s`**，Pass 2A `6.105s`，零溢出；
  - `threads=4`：Pass 1 反升至 `4.058s`（多核合并与缓存抖动已抵消收益）；
  - `threads=8`：因每线程均分配 4,186 列解析缓冲与 5,754 个线程局部聚合态，即便关闭 `preserve_insertion_order` 也直接撞穿 `3.7 GiB / 3.7 GiB` 内存上限（触发 OOM 或大内存机上的频繁临时盘落盘 + L3 缓存抖动 + 调度税）。
- **修改方案**：
  1. `src/srs_agent/config.py` 与 `src/srs_agent/data/etl_srs.py`：默认单连接 `duckdb_threads` 恢复为 **`2`**（多核并行通过 `etl_workers` 文件级并发承担，而非单连接拆 8 线程；仍保留 `SRS_DUCKDB_THREADS` 环境变量手动覆盖）；
  2. `src/srs_agent/data/etl_srs.py`：`stage_raw` 行号生成由全局序列锁 `nextval('seq_srs_row_id')` 改为无锁 `ROW_NUMBER() OVER ()`（实测更稳定且微快），完整保留 `_bulk_load_temp_table_via_csv`（253x）与 6 窄列流控窗口。
- **回归用例**：`tests/test_v61_all_fixes.py::test_v36_pass2a_bulk_load_narrow_flow_and_time_align_perf` 及 `srs-agent validate` 通过。

---

### V-38：L1/L2 联合分析多 AMBR 排布优化与切换 AMBR 图片不更新根因修复
- **实测问题**：
  1. **多 AMBR 排布混乱**：联合分析看板把所有 AMBR 按钮硬塞进标题栏右侧的不换行 `.seg-group`（`inline-flex`），AMBR 较多时横向溢出挤压标题与布局，且按字典序排序导致 `1000` 排在 `200` 之前；单侧未匹配 AMBR 多时平铺占屏；
  2. **切换 AMBR 后图片不变**：
     - 后端 `joint_analysis.py` 与 `api_server.py` 默认 `max_ambr_charts=3`，虽然所有 AMBR 的底层序列都已查完，但仅给前 3 个 AMBR 注册了图表产物；
     - 前端 `index.html::renderJointChartTabs` 在 `filtered` 为空时竟静默回退为 `activeJointChartArts`（第 1 个 AMBR 的图），且仅依赖脆弱的 `brief_highlights` 正则匹配、缺少异步切图防竞态序号，导致切换至第 4 个及之后的 AMBR（或快速切换）时图表始终停留在旧图；同时空图调用 `resetChartPanel` 会意外隐藏顶部 `#jointAmbrSelect`。
- **修改方案**：
  1. `src/srs_agent/tools/joint_analysis.py` & `src/srs_agent/app/api_server.py`：默认 `max_ambr_charts` 由 `3` 提升至 `30`；新增 `_sort_ambr_keys()` 按数值升序排列；在 `summary_dict` 中写入精确索引 `chart_artifacts_by_ambr`；
  2. `src/srs_agent/app/static/styles.css` & `src/srs_agent/app/static/index.html`：
     - 新增独立可伸缩 `.joint-ambr-bar`（计数徽标 `当前/总数` + `‹ / ›` 上下切换 + 下拉速选 + `>6` 个自动出现搜索筛选框 + `flex-wrap` 自动换行与高度折叠/展开芯片区 + 单侧未匹配 AMBR `>6` 个折叠 `<details>`）；
     - 彻底移除静默回退到 AMBR #1 图表的缺陷：优先查 `summary.chart_artifacts_by_ambr[ambrKey]`，缺失时自动调用 `POST /api/joint-analysis`（`target_ambrs=[ambrKey]`）按需生成并缓存；引入 `chartLoadSeq` 消除快速切换异步竞态；切换 AMBR 时保持当前图表类型 Tab（如保持在 `图3 · L1 cheReliaRho`）；无图时保留 `#jointAmbrSelect` 可见。
- **回归用例**：`tests/test_v61_all_fixes.py::test_v38_joint_multi_ambr_layout_and_chart_switching`、`tests/test_real_data_e2e.py::test_joint_l2_537_l1_srs_5step_ambr_ab_workflow` 与 Node.js JS 语法/行为验证全部通过。

---

### V-39：修复“选择本地文件夹”与“选择本地文件”效果无差别的 DOM 事件冒泡劫持缺陷
- **实测问题**：在“本地文件上传”页签点击“选择本地文件夹（自动筛选）”按钮时，弹出的仍是普通文件选择框，效果与“选择本地文件”完全一致。
- **根因定位**：`src/srs_agent/app/static/index.html` 中，隐藏的 `<input id="localDirInput" webkitdirectory ...>` 被嵌套在 `<div class="upload-zone" onclick="document.getElementById('localFileInput').click()">` 内部（位于 `.upload-actions` 之外）。点击文件夹按钮调用 `localDirInput.click()` 时，合成的 `click` 事件沿 DOM 向上冒泡到 `.upload-zone`，立即二次触发 `localFileInput.click()`，将目录选择器覆盖/劫持为普通文件选择器。
- **修改方案**：
  1. 将 `<input id="localFileInput">` 与 `<input id="localDirInput">` 移出 `.upload-zone` 作为兄弟节点，并移除 `.upload-zone` 上劫持性的 `onclick="document.getElementById('localFileInput').click()"`；
  2. 新增独立函数 `openLocalFilePicker(ev)` / `openLocalFolderPicker(ev)`（阻止冒泡、清空 `inp.value` 确保重复选同一目录可触发 `onchange`、显式保证 `webkitdirectory = true`）及 `clearSelectedUploadFiles()`；
  3. 同步更新 `_configureModalForMode()` 文案与 `onLocalFolderChanged()` 展示（区分文件夹/文件图标、展示子目录相对路径、空目录无 CSV 时给出黄色警告、多文件列表限高滚动）。
- **回归用例**：`tests/test_v61_all_fixes.py::test_v39_local_folder_picker_no_bubbling_hijack` 与 Node.js 全量语法检查通过。

---

### V-40：修复联合分析 SRS 图表“乱飞直线”与误用折线图问题（全面回归纯散点 + 分小区子图 + 墙钟升序）
- **实测问题**：联合分析中 SRS 的 `cheReliaRho`、`instBfSinrGain`、`portFreqRsrpUser` 图表出现大量满屏乱飞的直线，且表现为折线图而非此前约定的纯散点图，与 537 图差异明显。
- **根因定位**：
  1. **误用折线图**：`joint_analysis.py` 此前将 5 组联合分析图的测量序列硬编码为 `role: "line_metric"`，前端与 `chart_html.py` 将其渲染为 ECharts `type: "line"`，违背了无线时序测量默认使用纯散点图的设计约定；
  2. **排序键与横轴错配（飞线主因）**：`joint_l1_l2.py::compute_l1_srs_user_summary_and_series` 按局部相对槽号 `ORDER BY radio_slot` 取数（多文件/多小区/多域均从 0 归零），却用墙钟 `x_ms`（`uwDate + uwTime`）作横轴，导致点序在多文件/多小区间来回倒跳（如 `10:00:01 → 10:05:01 → 10:00:02`），折线图随之拉出满屏乱飞的横/斜直线；
  3. **未按小区区分**：L1 SRS 查询未取 `cell_key`/`logicCellId`，多小区数值直接混入同一条曲线，且 `prev_bwp_by_crnti` 未按 `(cell_key, crnti)` 区分，双小区不同 `bwpId` 会误报大量虚假 BWP 切换竖线；
  4. **时间戳回退混用隐患**：若少量行缺墙钟回退至 1970 相对槽号，会与 2026 墙钟混排拉伸横轴；`flag_overlay` 跨大断档也未断开 `null`。
- **修改方案**：
  1. `src/srs_agent/data/joint_l1_l2.py`：在 L1 SRS 与 L2 537 序列提取中增加 `cell_key`/`logicCellId` 提取、1970/墙钟一致性过滤（`_filter_epoch_consistency`）、严格按墙钟 `x_ms` 升序排序（`_sort_and_downsample`）、按 `(cell_key, crnti)` 独立检测 BWP 切换，并返回分小区序列 `series_by_cell` 与 `bwp_mark_lines_by_cell`；
  2. `src/srs_agent/tools/joint_analysis.py` & `src/srs_agent/reporting/chart_spec.py`：全部 5 组联合分析测量序列改为纯散点（`channel_role="normal"`、`symbol="circle"`、`large` 大数据加速）；多小区数据自动按 `(数据集, 小区)` 拆分为独立子图；`build_joint_timeseries_chart_spec` 强制按 `x_ms` 升序，并在 `flag_overlay` 超过 30s 断档处插入 `null` 断开；
  3. `src/srs_agent/reporting/chart_html.py` & `src/srs_agent/app/static/index.html`：为 `flag_overlay` 启用 `connectNulls: false`，为密集散点自适应点径（`>800` 点使用 `4px`，否则 `6px`）。
- **回归用例**：`tests/test_v61_all_fixes.py::test_v40_joint_srs_pure_scatter_per_cell_and_sorted_x` 与 `tests/test_real_data_e2e.py::test_joint_l2_537_l1_srs_5step_ambr_ab_workflow` 全量通过。

---

### V-41：L1/L2 联合分析多子图纵轴统一拉齐 + 新增「图 6 · 同指标跨组变化对比图」
- **需求与实测问题**：
  1. 联合分析中 A/B 两组及多小区上下分面的纵轴各自 `scale: true` 独立缩放，导致数值差异无法直观目视对比；
  2. 缺少一张聚焦“相同指标在不同组（Arm A vs Arm B）变化情况”的直观对比总览图。
- **修改方案**：
  1. **全分面纵轴统一拉齐（`src/srs_agent/reporting/chart_spec.py` + `chart_html.py` + `index.html`）**：
     - `build_joint_timeseries_chart_spec()` 自动聚合全部测量分面的全局最小/最大值（忽略 `flag_overlay` 与 `sentinel_top`），按物理量纲添加合理留白（归一化 `cheReliaRho` 贴合 `[0, 1.05]`、`Rank` 贴合整层 `[0, ceil]`），写入每个 `y_axes[i]` 的 `min` / `max` 与 `children_breakdown.shared_y_bounds`；
     - `index.html` 与 `chart_html.py` 的散点图渲染器统一读取 `y_axes[i].min/max`，确保 A/B 两组及多小区上下子图纵轴严格拉齐。
  2. **新增图 6 · 同指标跨组变化对比图（`ab_metric_change`）**：
     - `chart_spec.py` 新增 `build_joint_group_metric_compare_chart_spec()`，`joint_analysis.py` 在 A/B 多组模式下自动为每个拉齐 AMBR 生成第 6 张图（`ab_metric_change`）；
     - `index.html` 与 `chart_html.py` 实现 3 面板同量纲交互渲染：顶栏全宽展示 L1+L2 核心指标跨组变化幅度（`%` / `pp` / `dB`，悬停展示精确 `A → B` 与 `Δ`）；左下展示 `0~100%` 比例类指标（特性生效%、SRS/PMI/开环权占比%、SU占比%、`ρ[0]×100%`）A/B 并列分组柱图；右下展示调度与增益指标（谱效、Rank、MCS、`preSinr`、`BF Gain[0]`）A/B 并列分组柱图，窄屏自动竖向堆叠。
- **回归用例**：`tests/test_v61_all_fixes.py::test_v41_joint_shared_y_axis_and_group_metric_compare_chart`、`tests/test_real_data_e2e.py::test_joint_l2_537_l1_srs_5step_ambr_ab_workflow` 与 Node.js ECharts 选项执行校验全通过。

---

### V-42：按 AMBR 询问特性生效比例时的意图硬锁、消除 NULL 稀释与无 SRS 匹配 AMBR 显式声明
- **实测问题**：
  - 在 L1/L2 联合分析会话中，用户因小区级生效比例低而追问「每个ambr的生效比例怎么样」，出现三类异常：
    1. **意图被默认改判/回答主体偏离**：跨层路由与 LLM 护栏未对“按 AMBR 查特性生效比例”硬锁 `FEATURE_AUDIT` 专向模式，回答主体仍被 L2 537 谱效/权值占比占满，生效比例退化为 L1 附注；
    2. **生效比例被 NULL 严重稀释**：`joint_l1_l2.py` 误将 `eval_rows = flag_on + flag_off + flag_null` 作为分母（含 `NULL` 空行），导致含空值 AMBR 的生效比例被压低、全空 AMBR 被误报为 `0%`；
    3. **无 SRS 匹配 AMBR 静默消失**：7 个在 L1 SRS 中无匹配样本的 AMBR 因 `[:5]` 截断及 `if c_act:` 空值跳过逻辑，既未展示比例也未给出任何无匹配声明。
- **修改方案**：
  1. **消除 NULL 稀释 + 全量 L1 匹配状态追踪（`src/srs_agent/data/joint_l1_l2.py`）**：
     - 统一与 `FEATURE_AUDIT` 口径对齐：`feature_activation_ratio_pct = ON / (ON + OFF + OTHER)`（非空有效样本主口径，绝不被 `NULL` 稀释；非空为 0 时返回 `None` 而非 `0%`），同时保留 `feature_activation_ratio_incl_null_pct`、`feature_non_null_cnt`、`feature_null_cnt`、`feature_null_ratio_pct` 供透明核对；
     - 为每个 AMBR 明确记录 `raw_crnti_srs_rows`、`time_window_filtered_rows`、`l1_match_status`（`matched_with_flag` / `matched_flag_all_null` / `no_srs_match` / `flag_col_missing`）与 `l1_unmatched_reason`，并在 `compare_joint_ambr_ab` 中透出 `l1_activation_audit`。
  2. **意图路由硬锁（`src/srs_agent/agent/intent_router.py`）**：
     - 识别 `is_ambr_feature_focus`（挂载 L2 537 + 提及 `ambr`/`537` + 具备特性生效审计信号或上下文 + 未提及谱效/权值占比等 L2 调度 KPI），后置硬护栏强制锁定 `primary_intent = FEATURE_AUDIT`（`ambr_feature_audit_lock`），严禁 LLM 或跨层路由改判为普通 `AB_COMPARISON`/`METRIC_OBSERVE`；多数据集会话自动绑定全部参算组。
  3. **专向模式、覆盖审计与全 AMBR 生效比例图（`src/srs_agent/tools/joint_analysis.py`、`chart_spec.py`、`graph.py`、`chart_html.py`、`index.html`）**：
     - `run_joint_ambr_analysis` 新增 `focus_mode="feature_activation"` 与数据集级 `l1_coverage_audit`（统计并向 `limitations` 披露所有 `no_srs_match` 与 `flag_all_null` AMBR），并优先注册全部 AMBR 生效断言（`graph.py` 断言预算提升至 900）；
     - 新增 `build_joint_ambr_activation_chart_spec()`（`ambr_feature_activation` 柱状图，覆盖全量 AMBR，虚线标注无 SRS 匹配/标志位全空项），前后端同步渲染；
     - `graph.py` 为 `feature_activation` 模式生成聚焦按 AMBR 生效比例的全量 Markdown 明细表与未匹配 AMBR（含关联 CRNTI）显式声明段；常规 `full` 模式也同步标注非空口径、NULL 剔除数及无 SRS 匹配覆盖声明；工作台右侧联合面板同步新增 L1 SRS 覆盖审计告警条与非空/未匹配提示。
- **回归用例**：`tests/test_v61_all_fixes.py::test_v42_per_ambr_feature_activation_no_null_dilution_and_unmatched_declaration`、`tests/test_real_data_e2e.py::test_joint_l2_537_l1_srs_5step_ambr_ab_workflow` 与 Node.js ECharts 选项执行校验全通过。

---

### V-43：升级 `l1_srs/README.md` 字段字典填写规范与黄金范例（赋能外部 Code Agent + 消除契约错配）
- **背景与问题**：
  - 用户在实际验证中使用外部独立 Code Agent 结合基带源码更新 `knowledge_assets/field_catalog/l1_srs/v1.yaml`；
  - 审查旧版 `knowledge_assets/field_catalog/l1_srs/README.md` 发现多处契约错配与语义引导不足：
    1. `sentinels.kind` 错写为 `UNMEASURED/OVERFLOW/DISABLED`（实际应为 `UNMEASURABLE/INVALID_INIT/NOT_APPLICABLE`），且错教 Code Agent 写 `verified: true`（与 `crystallizer.py` 审入规范冲突）；
    2. `array_families` 错写 `max_len/valid_len_ref`（实际为 `length/storage`），遗漏 `BF_GAIN` 与 `DIAGNOSTIC_ARRAY` 且未提醒单数 `note:` 会被 `validator.py` 拦截；
    3. 缺少非物理列（`bfUpdataTime`、`chipUeId`、`tlv*_len`、`*Cnt`）判定与反例，以及“绝对位置 vs 相对差值”防望文生义范例（如 `srsMaxTmDelay` 末径绝对位置 vs 时延扩展）。
- **修改内容**：
  - 全面重写升级 `knowledge_assets/field_catalog/l1_srs/README.md`（未改动 `v1.yaml` 及 Python 代码）：
    1. 100% 对齐 `validator.py` / `schemas.py` / `_concepts.yaml` 静态白名单（13 个 `dtype` 含无符号整型、10 个 `data_level`、16 个 `physical_role`、3 个 `sentinels.kind`、复数 `notes:`、`array_families.length/storage`）；
    2. 新增“物理量 vs 非物理元数据”一票判定决策表及 3 组正例 + 3 组高危反例（统一 `aliases: []` 与 `[NON_PHYSICAL_METADATA]` 前缀），从源头阻断 T3 因果误吸与身份泄露；
    3. 新增“源码实证五问”与 4 段式结构化 `notes` 模板（`【物理口径】/【关联字段】/【异常线索】/【易混淆提醒】`），重写 `taValue`、`srsMaxTmDelay`（显式区分末径位置 vs 时延扩展）、`usrRsrp`、`codeUsrSpfFlag`、`isRsrp` 与 `/api/crystallize` 示范补丁；
    4. 新增 `aliases` 防串台 5 条红线与 `srs-agent validate` / 别名查重提交前自检清单。
- **验证**：`srs-agent validate` 100% 通过，文档内全部 YAML/JSON 示范块均脚本验证 100% 命中 `validator.py` 白名单。

---

### V-44：单份数据问答四项实测问题（T1~T4）全链路修复 + 外部 Code Agent `v1.yaml` 5 处运行时消费闭环
- **实测问题**：
  - **T1（`这份数据是udt，他的ta在各个小区的变化是怎样？`）**：统计摘要与波形抖动率按全量混算，未按小区区分输出 `P50`/`P95`/范围/标准差及同小区内一阶抖动率（跨小区交错行导致伪抖动）。
  - **T2（`01:34内有几次变化，在什么时候`）**：一是“有几次变化”类问法未命中异常变点扫描路由；二是突变计次仅报原始逐帧跳变总数，未对同小区快速震荡（如 `18→74→20→58`）和单点尖峰回落做物理冷却窗去重聚类，导致次数虚高。
  - **T3（`01:34:56 Sfn 151这次突变有什么关联指标一起变化了吗，能说明什么问题`）**：一是把 `tlv6_dup5_len`、`bfUpdataTime`、`chipUeId`、`resetCnt` 等非物理协议/时间戳/计数/ID 列误纳入伴随变化与因果解读，并暴露原始 `crnti` 身份值；二是单点秒级时刻（`01:34:56`）未自动扩展前后对比窗，导致事件前基线丢失。
  - **T4（`ta测量的是首径，srsMaxTmDelay测量的是末径位置，他俩的变化趋势能说明什么？`）**：仅返回全局单一 Spearman 秩相关系数与单指标图，未区分多小区趋势、未出双指标同轴同步图、也未引入 5G NR 无线物理层知识与用户现场字段定义做解释；同时运行时存在 5 处对外部 Code Agent 更新的 `l1_srs/v1.yaml` 消费断点（不识别 `CODE_VERIFIED`、未索引 `scale`、漏提 `BF_GAIN`、`code_handoff` 硬编码 `taValue/srsMaxTmDelay` 未动态检测 `scale is None`）。
- **修改方案**：
  1. **T1 分小区统计与同小区内抖动率（`metrics.py`、`compute_stats.py`、`waveform.py`、`analyze_series.py`、`graph.py`）**：
     - 新增 `compute_metric_summary_by_cell()` 单次 DuckDB `GROUP BY cell_key` 聚合各小区 `p50/p95/min/max/std_dev/valid_cnt/sentinel_cnt`，并在 `ComputeStatsOp.SUMMARY` 挂载 `by_cell` 与对应断言；
     - `extract_6d_waveform_profile()` 按 `(cell_key, domain_id)` 分别计算同小区内一阶差分抖动率并加权汇总，消除跨小区交错伪抖动；
     - `graph.py` 新增 `METRIC_OBSERVE` 分小区结构化合成块，按小区清晰展示 `P50/P95`/范围/标准差/抖动率与平稳判定，并保留全局汇总参考。
  2. **T2 路由补齐 + 160ms 物理冷却窗聚类与双口径计次（`intent_router.py`、`waveform.py`、`analyze_series.py`、`graph.py`）**：
     - `_ANOMALY_OR_GAP_RE` 增补 `(?:有|共)?(?:几|多少)次(?:变化|跳变|突变|波动|抬升|回落)`，确保“有几次变化”直达 `ANOMALY_DIAGNOSE`；
     - `scan_changepoints()` 在同 `(cell_key, domain_id)` 内以 160 ms 物理冷却窗聚类连续震荡与“起跳+回落”尖峰对，同时保护相隔 >=50 ms 的独立平台阶跃与 >250 ms 墙钟间隔不被误合并；输出 `event_cluster_count`、`sustained_step_episode_count`、`isolated_spike_episode_count`、`cell_episode_counts`、`clustered_events`，并保留兼容的 `changepoints` 与 `total_detected_changepoints`；
     - 报告同步以 `{{claim:id}}` 呈现双口径计数（独立突变事件数 + 持续阶跃/孤立毛刺拆解 + 分小区独立事件数 + 对应原始显著突变数）。
  3. **T3 多层非物理列过滤 + 身份脱敏 + 单点事件窗自动扩展（`waveform.py`、`analyze_series.py`、`intent_router.py`、`graph.py`）**：
     - 新增 `_is_non_physical_column(cname, catalog)` 4 层过滤器（系统坐标黑名单 → 显式物理白名单如 `pdpMaxStrongPathIdx/bwpId/srsMaxTmDelay` → 动态读取 `catalog.is_non_physical_field()` 识别 `IDENTITY/TIME_COORD/[NON_PHYSICAL_METADATA]` → TLV/len/tag/rsv、时间戳拷贝、芯片/UE ID、调试计数器正则黑名单），叠加未映射列 `_is_monotonic_clock_or_counter()` 统计过滤，同时保留 `dbgAgcGain`/`postTaErr` 等真实未映射物理列；
     - `_detect_discrete_flips()` 对 `crnti` 脱敏 `pre_mode`/`post_mode` 为 `[REDACTED_ID]`，保留 `flipped`/`pre_top_rate`/`post_top_rate`/`lead_frames` 支撑 H6 假设检验；
     - `intent_router.py` 支持带单点秒级时刻（如 `01:34:56 SFN 151`）时正常解析历史事件锚点，并对 `METRIC_COUPLING` 单点时刻自动扩展 `[-15s, +10s]` 事件前后对比窗；
     - `_try_controlled_llm_causal_synthesis()` 注入 `v1.yaml` `field_contexts` 并增补第 5 条硬红线禁止将非物理元数据列写入因果解释。
  4. **T4 双指标分小区联动 + 2 面板同步图 + 无线物理层解读（`intent_router.py`、`waveform.py`、`analyze_series.py`、`graph.py`）**：
     - `intent_router.py` 新增 `_PAIRWISE_TREND_INTERPRET_RE`，支持 >=2 个显式指标的趋势解读问法（含跨小区提问）稳定路由至 `METRIC_COUPLING`；
     - 升级 `analyze_metric_coupling()` 输出全局与分小区 `per_cell`（`spearman_rho`/`pearson_r`/起止段中位数与增量/差值 `y-x` 趋势/帧级互相关滞后/`trend_pattern`）与第一性原理线索 `first_principle_clues`，`analyze_series.py` 对缺失双指标显式声明边界而不再静默退化；
     - `_dispatch_metric_coupling_step()` 为双指标配对查询生成 2 面板帧级同步 `causal_coupling` 图表（同时呈现两个指标与多小区对照）；
     - 新增 `_build_deterministic_pairwise_coupling_report()` 与受控 `{{claim:id}}` `_try_controlled_llm_pairwise_synthesis()`，优先采信用户现场字段定义 + 融合 `v1.yaml` 字段语义与 `_concepts.yaml` 第一性原理/5G NR 通信领域知识，严格通过零裸数字双轨核验并在离线或拒收时无缝回退。
  5. **补齐外部 Code Agent `v1.yaml` 5 处运行时消费断点（`schemas.py`、`code_handoff.py`、`catalog.py`、`store.py`、`compute_stats.py`、`graph.py`）**：
     - 全链路识别 `CODE_VERIFIED` 与 `VERIFIED`（含 `SuspectFieldRef`、统计映射判定与 Hybrid RAG 6x 提权）；
     - `HybridKnowledgeStore` 将 `scale` 纳入 FTS5 索引；`KnowledgeCatalog` 增补 `BF_GAIN` 角色抽取及 `is_mapped_field()` / `is_non_physical_field()` / `get_field_context()`；
     - `graph.py` 将 `code_handoff` 升级为动态检测涉及物理字段的 `scale is None`（若外部 Code Agent 已补齐 `scale` 则自动不再触发误报）。
- **验证与回归**：
  - `srs-agent validate` 100% 通过；
  - 新增 `tests/test_v61_all_fixes.py::test_v44_single_dataset_t1_t2_t3_t4_and_catalog_links` 覆盖 T1~T4 端到端与外部 `v1.yaml` 动态消费闭环；
  - 全仓 `pytest -v` **42/42 全部通过（0 失败）**。

---

### V-45：双层结论输出契约（中栏精简 `chat_summary` + 右栏 `gemini-frontend-design` 详尽核验报告）
- **实测问题与交互痛点**：
  - 工作台中栏对话区（`.chat-col`）与右栏证据报告区（`#reportRich`）此前共用同一份长篇 `direct_answer` / `rendered_markdown`，导致多轮连续追问时中栏被大段证据表格与分节标题刷屏，工程师既难以在对话流中一眼扫读核心定性/定量结论，又缺乏右栏深度技术报告的分层层次感。
- **修改方案**：
  1. **双层 `FinalReport` 契约与独立零幻觉防线（`schemas.py`、`agent/graph.py`、`reporting/templates_by_intent.py`、`agent/synthesizer.py`）**：
     - 在 `FinalReport` 中正式引入 `chat_summary: str | None` 字段，覆盖全 10 类意图确定性合成与受控 `{{claim:id}}` LLM 合成（`METRIC_OBSERVE`、`CHANGEPOINT_SCAN`、`FEATURE_AUDIT`、`METRIC_COUPLING`、`AB_COMPARISON`、`DATA_AUDIT`、`SESSION_CONTROL`、`EXPLORATORY_OR_OOS` 及 L1/L2 联合分析 `full`/`feature_activation`）；
     - 严格执行双轨独立核验：当在线 LLM 返回合规 `report_markdown` 但 `chat_summary` 夹带未授权裸数字或破折号违规时，**保留已通过核验的主报告，仅将 `chat_summary` 安全回退至确定性精简摘要**，兼顾大模型表达质量与 `0.0%` 数值幻觉红线。
  2. **工作台 `gemini-frontend-design` 排版精炼（`app/static/index.html` + `styles.css`）**：
     - 中栏对话卡片优先渲染精简 `chat_summary`（无破折号 `—`/`——`、严格短于 `direct_answer` 与 `rendered_markdown`），配以轻量 `右侧查看详尽报告 →` 锚点联动；右栏 `#reportRich` 呈现完整分节证据链、核验断言表与排查建议。
- **回归用例**：`tests/test_v61_all_fixes.py::test_v45_dual_layer_chat_summary_concise_and_verified` 全分支通过。

---

### V-46：BesaMaster v6.2 架构升级 — 四层持久化工作记忆、多计划与跨计划关联、LangGraph 5 节点环图 Harness（Tier-1 增量复用 + Verifier 自修复）、双模异步 SSE 与工作台记忆条
- **实测痛点与架构根因**：
  1. **多轮补充射频背景导致焦点退化**：在 `T1（全局 TA）→ T2（01:34:54~01:34:56 单边突变定位）→ T3（SFN 151 伴随指标与因果深挖）→ T4（101是4.9G小区，302是2.6G小区）` 实测链路中，旧版线性拼接记忆将声明式背景陈述误判为新一轮无时间窗的 `METRIC_OBSERVE`，丢失 `SFN 151` 事件锚点与 `01:34:41~01:35:06` 局部窗口并触发冗余全表重算；同时旧版 `verifier.py` 会误拦 `4.9G`/`2.6G`/`101小区` 等合法射频背景或缺少有界自修复闭环；
  2. **正交话题切换串味与跨主线关联缺失**：同一会话内切换到全时段 SPF 生效审计再回到 `SFN 151` TA 突变（或要求将两条主线联合关联分析）时，缺乏多计划封存唤醒栈与跨计划引用指针；
  3. **轮次生命周期与伪静态 SSE 缺口**：`RUNNING`/`CANCELLED`/`FAILED` 未完整落库，`/resume` 缺少 `CancellationToken` 绑定，`/events` 仅为事后静态三帧回放，工作台缺少透明可见、可人工增改纠偏的工作记忆交互条。
- **系统性工程升级方案（v6.2 四批次全栈落地）**：
  1. **四层持久化工作记忆与多计划/跨计划关联（`schemas.py`、`agent/memory.py`、`data/metadata_db.py`）**：
     - **Layer M1 `BackgroundMemory`**：实体键控 `DomainFact`（自动对齐 `101 → 101_1 / 1_101` 标准 `cell_key`），修改事实时严格建立 `status="SUPERSEDED"` + `superseded_by=new_fact_id` 审计血缘链，跨计划切换全程保留；
     - **Layer M2 `ActiveInvestigationPlan` & 硬单调防退化不变量（I1~I5）**：持久化单调 `FocusFrame`（`OBSERVE → LOCALIZE → CAUSAL_DEEP_DIVE → HYPOTHESIS_REFINEMENT`）、`PlanStep` 待办账本、`PersistedHypothesis` 因果假设账本与带 `covered_metrics` 的 `ArtifactIndexEntry`；强制锁定 `DEEPEN_INVESTIGATION` / `SUPPLEMENT_FACTS` 下局部时间窗与 `SFN 151` 锚点绝不退化清空，仅合法业务终态允许提交工作记忆；
     - **Layer M3 `ArchivedPlans` & `CROSS_PLAN_CORRELATE`**：正交话题切换（如 T5 SPF 审计）时无损冻结原计划为 `PAUSED`，回指历史锚点（如 T6 `回到刚才 SFN 151`）自动三维匹配重激活；支持 `PlanAction.CROSS_PLAN_CORRELATE` 与 `linked_plan_ids` 跨计划联合取证归因；
     - **双 SQLite 物理隔离与幂等平滑迁移**：业务真值库 `srs_agent.sqlite`（新增 `session_facts`、`investigation_plans` 表及存量 v6.1 会话惰性回填）与图检查点库 `langgraph_checkpoints.sqlite` 物理分离，启动自动执行 `recover_stale_running_turns()`。
  2. **LangGraph 5 节点有状态环图与 Code-Agent Harness（`agent/{state,redlines,input_interpreter,offline_planner,context_assembler,harness_nodes,synthesizer,intent_router,graph}.py`、`reporting/templates_by_intent.py`）**：
     - 落地 `interpret_and_update_plan → harness_planner ⇄ execute_tools → closure_gate → synthesize_and_verify` 真实 `StateGraph` + WAL `SqliteSaver`（单轮独立 `thread_id = "{session_id}:{analysis_id}"`，原生 `interrupt()` / `Command(resume=...)` + `mount_config_hash` 防漂移门禁），`SRSOrchestrator` 与 `parse_intent_two_stage` 100% 向后兼容；
     - **RL-1~RL-6 前后置确定性安全红线 + 在线/离线双轨同构规划** + **4 段式 Token 预算化 `ContextAssembler`** + **保 `tool_call_id` 配对折叠 `fold_and_append_messages`**；
     - **Tier-0（`REUSE_ONLY`）与 Tier-1（`REUSE_PLUS_DELTA` / `DELTA_QUERY`）跨轮产物复用**：`SUPPLEMENT_FACTS` 轮次零重算加载既有因果/图表主产物，按 `compute_uncovered_verification_metrics` 仅在缺口列存在时于锁定焦点窄窗派发 1 次增量 `compute_stats(SUMMARY)`，否则 `0` 次 DuckDB 扫描直通合成；
     - **前置变焦感知 `SemanticDedupGuard`（`<0.5x / >2.0x` 放行）+ 三态环路 `evaluate_cyclic_closure_gate`（缺失必查证据自动 `LOOPBACK_TO_PLANNER` 补证）**；
     - **射频频段/上下文事实复合豁免核验器 + `max_repairs=2` 自修复环（`verifier.py`、`synthesizer.py`）**：精准豁免 `4.9G`/`2.6G`/`3.5G`/`n79`/`101小区` 及活跃 `DomainFact` 同时以 `_STAT_METRIC_UNIT_GUARD_RE` 严堵统计单位伪造；拦截裸数字后自动注入 `VerifierDiagnostic` 驱动最多 2 轮 LLM 自修复，超限无缝回退确定性双层模板；`logging_ctx.py` 基于 `contextvars` 无侵入采集真实 LLM Token 与 RAM 缓存命中指标。
  3. **Sync/Async 双模 `TurnExecutionHub`、11 类实时 SSE 与工作台发丝线记忆条（`app/{turn_runner,api_server,cli}.py`、`app/static/{index.html,styles.css}`）**：
     - 新建 `TurnExecutionHub` + 256 帧线程安全 `TurnStreamBuffer`：统一纳管 `/turns?mode=sync|async` 与 `/resume?mode=sync|async`（异步 `<15ms` 返回 `HTTP 202`）、`CancellationToken` 强中断（`CANCELLED` 落盘）、异常脱敏（`FAILED` 落盘）、`Last-Event-ID` 断点续传与冷 SQLite 兼容回放（保留 legacy `event: report` 帧）；
     - 新增 `GET /api/sessions/{id}/memory`、`PATCH /api/sessions/{id}/memory/facts`（支持单条与批量 `mutations`、`superseded_by` 纠偏链、零焦点回退）、`POST /api/sessions/{id}/plan/reset`（`reset_focus` / `new_plan` / `switch_plan`）；
     - 工作台遵循 `gemini-frontend-design` 规范新增通栏 1px 发丝线 `#contextPlanStrip`（焦点摘要、关联计划提示、行内背景事实点击编辑/撤回、归档计划切换器、可折叠 `plan_steps` 与 `hypothesis_ledger` 抽屉）、11 事件实时 `.turn-step-line`（`artifact_ready` 抢先渲染 ECharts）与行内 `.turn-hitl-block`；严格锁定 `16px` 根字号（最小 `13px`）、零 `transition: all`、零新增破折号。
  4. **多轮轨迹与闭环故障注入评测体系（`evals/{multi_turn_golden.jsonl,run_multiturn_eval.py}`、`srs-agent eval-multiturn`）**：
     - 覆盖 `MT01`（T1→T4 双频 `4.9G/2.6G` 焦点保持与产物复用）、`MT02`（T5 SPF 正交切换归档 + T6 重激活与 `3.5G` `superseded_by` 纠偏）、`MT03`（跨计划联合关联分析）、`MT04`（Closure Gate 缺混杂因子回环自愈）、`MT05`（Verifier 裸数字故障注入 `<=2` 轮自修复与超限回退）、`MT06`（HITL 挂载漂移拦截与记忆保持恢复）、`MT07`（显式 `RESET_SCOPE` 清时间窗保 M1 事实），锁定 `FocusRetentionRate == 1.0`、`FactUtilizationRate == 1.0`、`ArtifactReuseHitRate == 1.0`、`SelfHealingConvergenceRate == 1.0` 与外部对抗复核 `NumericHallucinationRate == 0.0`。
- **回归与门禁验证**：
  - `srs-agent validate` 100% 通过；
  - 单轮黄金集 `evals/run_eval.py` **30/30** 与多轮轨迹集 `evals/run_multiturn_eval.py` **7/7（MT01~MT07）** 全部通过；
  - 新增 `tests/test_v62_memory_and_plan.py`、`tests/test_v62_oracles_and_verifier.py`、`tests/test_v62_langgraph_harness.py`、`tests/test_v62_sse_and_workbench.py` 与既有全量回归套件 100% 绿灯。

---

### V-47：专家红队对抗、5G NR 无线物理边界、严格 Msgpack 与超宽稀疏表入库加固（`BUG-01~15`、`RISK-16`、`PERF-17`）
- **专项审计背景**：
  - 针对 BesaMaster v6.2 开展资深 Agent 安全红队与 5G NR 无线物理层边界专项对抗测试（17 项核心红队/物理边界用例 + 扩展审计发现），集中排查并根治 15 项实锤缺陷（`BUG-01~15`）、1 项 LangGraph 严格检查点反序列化风险（`RISK-16`）与 1 项超宽稀疏 CSV 入库性能瓶颈（`PERF-17`）。
- **分类修复方案**：
  1. **SafeSQL 沙箱纵深防线（`BUG-01~02`，`src/srs_agent/safe_sql.py`）**：
     - **单趟有限状态词法器**：重写 `strip_sql_comments_and_literals()`，单趟正确处理 `'...'`（含 `''` 转义）、`"..."`、PostgreSQL 风格 dollar-quoted `$tag$...$tag$`、`--` 行注释与 DuckDB 嵌套 `/* /* */ */` 块注释，彻底封堵 `'/*'; DROP TABLE ...; -- */'` 与 `$$/*$$; DROP ...; -- $$*/$$` 注释走私漏洞；
     - **DuckDB 原生 C++ AST 白名单校验**：复用锁定 `SET enable_external_access = false` 的线程局部 `:memory:` 连接调用 `SELECT json_serialize_sql(?)`，零第三方依赖递归审计 `cte_map`、`from_table` 与所有嵌套子查询，阻断逗号隐式 JOIN（`duckdb_tables()`、`information_schema.tables`、`duckdb_memory()`）、文件路径替换扫描（`FROM '/etc/passwd'`）、`SHOW TABLES`/`DESCRIBE` 及 schema 限定/危险系统函数（如 `main.getenv()`），同时保持合法 CTE + `GROUP BY` 查询 `v_l1_srs_valid` 顺畅放行；
     - **引擎层单语句门禁**：在 `run_sandboxed_sql()` 执行前通过 `con.extract_statements()` 强制断言仅含单条 `SELECT` 语句（避免 DuckDB `con.sql()` 多语句执行逃逸）。
  2. **5G NR L1 SRS 时空坐标展开鲁棒性（`BUG-03~04`，`src/srs_agent/data/time_align.py`）**：
     - **SFN 回绕叠加 BBU 微乱序高水位单调跟踪（`BUG-03`）**：为时间展开状态机引入单调高水位（`max_raw_slot` / `max_unwrapped_slot`），在 `1022→1023→0→1023(迟到)→1→2` 场景下准确将迟到帧回落至 `cycle_id - 1` 且不回退高水位（同时以 `cycle_slots - delta_raw <= 500` 保护 5.5s–9.9s 无墙钟静默断档），根治 `+10.24s` 双倍周期跳变；
     - **跨午夜日期滞后容错（`BUG-04`）**：在切裂 `domain`/`segment` 前，针对近午夜（`23:59:`/`00:00:`）且空口 SFN/slot 严格连续的帧自动校正 `±86400s` 日期翻页滞后/超前，消除 `23:59:59.990 → 00:00:00.000` 误切裂。
  3. **射频线性功率均值防哨兵溢出与数组族泛化（`BUG-05~06`，`data/metrics.py`、`reporting/chart_spec.py`、`data/joint_l1_l2.py`、`knowledge/catalog.py`、`tools/compute_stats.py`）**：
     - **全仓 4 处 `POW(10, ...)` / `10.0 ** (...)` 物理量程护栏（`BUG-05`）**：在 `metrics.py`（全局与分小区）、`chart_spec.py::build_heatmap_chart_spec(agg_func="linear_mean")` 与 `joint_l1_l2.py::_lin_mean_db` 统一增加 `isfinite` 与 `[-200.0, 100.0]` dBm 物理量程过滤及 `linear_power_excluded_cnt` 计数，杜绝硬件哨兵 `32767` 触发 float64 溢出（`inf`/`OverflowError`）；
     - **dBm 数组族泛化识别（`BUG-06`）**：新增 `is_linear_power_field()` 并升级 `KnowledgeCatalog.get_field_unit()` 兼容 `[0..N]` 数组族索引，使 `portFreqRsrpUser[1..3]`、`isRsrp[*]`、`beamLevelRsrp[*]` 等全量 dBm 字段均自动产出线性功率均值。
  4. **L2 537 + L1 SRS 联合防串户与 Rank>4 双码字谱效（`BUG-07~08`，`data/joint_l1_l2.py`、`data/etl_l2_537.py`、`knowledge_assets/field_catalog/l2_537/v1.yaml`）**：
     - **全量 C-RNTI 活跃时间窗约束（`BUG-07`）**：移除仅限跨 AMBR 共享 C-RNTI 才过滤时间窗的限制，对所有 C-RNTI 统一按 L2 活跃窗（默认 `±2000ms` 容差，兼容日历墙钟与无日期 ToD 尺度）过滤 L1 SRS，拦截外场未开 537 背景 UE 复用同一 C-RNTI 引发的串户污染；
     - **Rank>4 双码字吞吐合并（`BUG-08`）**：在 `compute_l2_537_user_kpis` 中合并 `tb0TbByteLength + tb1TbByteLength`（保留双空为 `NULL`、单码字兼容与负哨兵防护），并同步在 `etl_l2_537.py` `_L2_537_BIGINT_COLS` 与 `l2_537/v1.yaml` 登记 `tb1TbByteLength`（及 `cw1SuMcs`/`tb1SchMcs`）。
  5. **Verifier 零幻觉防线 4 类绕过封堵与模板断言化（`BUG-09~12`，`verifier.py`、`reporting/templates_by_intent.py`、`tools/{compute_stats,analyze_series,joint_analysis,inspect_schema}.py`）**：
     - 收缩 `ms`/`s` 全局豁免为固定算法常量（`160 ms` 冷却窗 / `[-15s, +10s]`）并将 `ms|s` 纳入 `_STAT_UNIT_BODY`（`BUG-09`）；
     - 移除 `处/次/条/个变点/...` 宽泛计数词豁免及裸 `变点 N` 前缀豁免，并将确定性模板中的样本数/变点数/伴随指标数/AMBR 数全面切换为 `{{claim:id}}` 核验绑定，同时修复小区事实渲染丢失单位导致的裸数字误报（`BUG-10`）；
     - 严格限定 `actual * 100.0` 比例换算仅在 `is_pct_token` 且真实单位为 `""` / `"%"` / `"ratio"` 时生效，封堵 `0.5 dB` 放行 `50 dB` 漏洞（`BUG-11`）；
     - 将固定 `0.06` 容差底板升级为量纲自适应容差（`0.0 → 1e-6`，`<0.1 → max(1e-4, 5%)`，`<1.0 → max(0.006, 2%)`，`>=1.0 → max(0.06, 0.5%)`），拦截 `0.01` 放行 `0.06`（500% 误差）幻觉（`BUG-12`）。
  6. **防空转平移窗放行、RL-3 混合域防误杀与 SSE 缺口重同步（`BUG-13~15`）**：
     - **`BUG-13`（`tools/registry.py`、`agent/{gate,state,harness_nodes}.py`）**：`compute_zoom_invariant_semantic_fingerprint()` 返回携带 `window_bounds` 的 `str` 子类 `ZoomInvariantFingerprint`；`SemanticDedupGuard` 引入区间重叠率 `IoU >= 0.5` 与尺度比 `[0.5, 2.0]` 联合判重并持久化 `dedup_bounds_ledger`，平移不相交时间窗正常放行且兼容缩放刷新与 A→B→A 往返防空转；
     - **`BUG-14`（`agent/redlines.py`、`schemas.py`、`agent/synthesizer.py`）**：新增 `L1_L2_IN_DOMAIN_ANCHOR_RE` 识别真实 L1/L2 可观测指标与锚点（刻意不将裸小区号视为域内锚点，确保 `"101小区光模块和天馈驻波比告警"` 仍被 RL-3 拒答），对 L1 诊断中顺带提及 `RRC 重配` 等域外词的提问予以放行并向 `FinalReport.boundary_and_gaps` 自动追加 `oos_boundary_note` 显式边界声明；
     - **`BUG-15`（`app/turn_runner.py`、`app/static/index.html`）**：`TurnStreamBuffer.read_after()` 检测到环形缓冲溢出（`oldest_seq > eff_after + 1`）时在返回帧头部插入单调 `resync_required` 合成帧（`seq = oldest_seq - 1`、`gap_detected=True`、`dropped_from/dropped_to/dropped_count`、`reason="RING_BUFFER_OVERFLOW"`），既避免静默丢帧又防止客户端按 `Last-Event-ID` 重连死循环；工作台 `consumeTurnSSE()` 监听 `resync_required` 渲染 `"repair"` 提示并异步触发 `Promise.all([loadTurns(), loadSessionMemory(sessionId)])`，同时保持 SSE 实时流开启至 `done`。
  7. **LangGraph 严格 Msgpack 零告警序列化与 4,000 列超宽稀疏 CSV 极速入库（`RISK-16`、`PERF-17`）**：
     - **`RISK-16`（`agent/{harness_nodes,graph,state}.py`）**：全链路写入 `AgentGraphState` 的 `.model_dump(...)` 与 `upsert_artifact_refs()` 统一转为 `mode="json"` 消除 `(str, Enum)` 与 Pydantic 对象残留，同时为 `SqliteSaver` / `MemorySaver` 配置 `JsonPlusSerializer(allowed_msgpack_modules=...)` 兼容存量检查点，在 `LANGGRAPH_STRICT_MSGPACK=true` 严格模式下实现 **0 告警 / 0 阻断**；
     - **`PERF-17`（`data/{header_norm,etl_srs}.py`）**：将 `header_norm.py` 逐字节非 ASCII 扫描替换为 `not line.isascii()`（30× 提速），并为 `>= 500` 列超宽稀疏 CSV 实现正则融合空列预扫 + 精简列临时 CSV 投影（以及大文件两阶段 Pass 1 拆分），4,000 列稀疏表入库耗时实现 **8–9× 提速**（500 行 `< 2.5s`）且无损保留行数与活跃列结构。
- **回归测试套件**：
  - 集成专家红队与无线边界套件 `tests/test_expert_redteam_and_rf_boundaries.py`（17 项核心用例：`test_rf_01`~`07`、`test_agent_01`~`10`）；
  - 新增扩展边界回归套件 `tests/test_v62_defect_fixes_extra.py`（覆盖 SafeSQL 扩展向量、BUG-05 热力图与联合分析溢出点、BUG-14 裸小区号 OOS 负向测试、RISK-16 严格 Msgpack 多轮零告警、PERF-17 4,000 列稀疏入库基准与 BUG-15 `resync_required` 重同步契约）。

---

### V-48：真实 LLM（DeepSeek-Chat）在线评测 6 项生产级缺陷闭环修复（`LIVE-01` ~ `LIVE-06`）
- **在线评测背景**：
  - 基于直连真实 `deepseek-chat` 的全量 4 阶段在线评测报告（30 例单轮黄金集 + `MT01~MT07` 多轮轨迹 + 9 项口语/对抗红队 + 3 大场景 `Pass^3` 稳定性），定位并闭环根治了 6 项仅在真实大模型接入下才触发的生产级缺陷（`LIVE-01` ~ `LIVE-06`），同时封堵了无空格紧贴统计单位裸数字（如 `40ms`）绕过核验正则的同源漏网口。
- **逐项根因与修复方案**：
  1. **`LIVE-01`（P1 高危：正交话题切换失效致旧 25s 局部时间窗泄漏污染全量 SPF 统计，`agent/memory.py`、`agent/input_interpreter.py`）**：
     - **根因**：在 `MT02 T5`（前序 T1~T4 锁定 `SFN 151` `01:34:41~01:35:06` 排查 TA 突变，T5 正交发问 `"这份数据的spf生效情况怎么样"`）时，真实 LLM 正确识别 `primary_intent=FEATURE_AUDIT` 却将 `plan_action` 误判为 `DEEPEN_INVESTIGATION`，且系统缺少对正交诊断域切换的确定性强制覆盖，导致旧 TA 计划未被归档、25 秒局部时间窗直接泄漏污染全量 SPF 统计；
     - **修复**：新增确定性判别器 `is_orthogonal_topic_switch()`（识别 `FEATURE_AUDIT` / `DATA_AUDIT` / `METRIC_DIAG` / `MULTI_DS` 跨诊断域及无回指/无关联词的互斥指标切换），在 `input_interpreter.py`（在线后置护栏）与 `memory.py::apply_interpretation_to_memory()`（状态机纵深兜底）双重强制覆盖为 `PlanAction.INIT_OR_SWITCH_PLAN`，无损归档旧计划并清空非本轮显式指定的 `wall_time_range` 与 `resolved_event_anchor`；同步强化在线路由 Prompt 对 `INIT_OR_SWITCH_PLAN` 的明确示例约束，并修正 `FocusDelta.time_range_source` 对 `inherited_turn → inherited_plan` 的枚举归一化。
  2. **`LIVE-02`（P1 高危：真 LLM 单轮意图漂移击穿 RL-5 后置护栏，`agent/redlines.py`、`agent/input_interpreter.py`）**：
     - **根因**：① `E14`（挂载 3 份数据问 `"横向对比多份数据的 usrRsrp 基准"`）被 LLM 漂移为 `AB_COMPARISON`，原 RL-5 仅覆盖非对比类意图，放任其触撞 2 份数据集基数检查卡死在 `WAITING_HITL`；② `E27`（`"剔除 32767 后再看 TA 变化怎么样"`）被 LLM 漂移为 `DATA_AUDIT`，缺失面向带控制指令/指标观测词的反向护栏导致丢图；
     - **修复**：加固 `enforce_rl5_post_intent_and_cardinality_guardrails()`：① 当 `enabled_cnt >= 3` 且命中 `MULTI_BENCHMARK_RE` 且问句未显式指定 `A/B|A组|B组|两份|对照组` 时，将 `AB_COMPARISON` 强制纠偏为 `MULTI_BENCHMARK`（既根治 `E14` 又保留显式 A/B 3 份数据集的 HITL 保护）；② 新增 `7b` 护栏，当 LLM 在非显式数据审计问句上误判 `DATA_AUDIT` 且规则初判为 `METRIC_OBSERVE`（带控制动作或显式指标 + 观测措辞如 `变化/趋势/分布/再看`）时，强制纠偏为 `METRIC_OBSERVE` 保留完整波形与散点产物。
  3. **`LIVE-03`（P1/P2 中高危：`cell_key` 命名约定反转致背景事实展示错乱 `1=4.9GHz`，`schemas.py`、`agent/memory.py`）**：
     - **根因**：真实 ETL（`data/time_align.py`）将 `cell_key` 定义为 `{logicCellId}_{l2PhyCellInst}`（如 `101_1`、`302_2`），而旧版 `memory.py` 取 `entity_id.split("_")[-1]` 生成 `display_text`，导致 `101_1` 被错截为物理实例号 `1=4.9GHz`；
     - **修复**：在 `schemas.py` 新增统一解析函数 `extract_cell_display_id()` 并接入 `DomainFact._ensure_canonical_fields()`、`memory.py::parse_fact_from_raw_text()` 与 `normalize_incoming_fact()`，同时精确兼容真实 ETL `{logicCellId}_{l2PhyCellInst}`（`101_1 → 101`）与存量合成桩 `{inst}_{logicCell}`（`1_101 → 101`）。
  4. **`LIVE-04`（P2 体验缺陷：`{{claim:id}}` 渲染未去重尾随单位出现 `1 次 次` / `88 条 条`，`verifier.py`）**：
     - **根因**：`_render_claim_placeholders()` 回填 `{{claim:id}}` 时自带单位（如 `1 次`、`88 条`），而真实 LLM 在中文行文中常在占位符后补写单位（如 `{{claim:c1}} 次`），拼接后出现双重“口吃单位”；
     - **修复**：新增 `_match_trailing_duplicate_unit()` 与中文复合词保护表 `_CN_UNIT_COMPOUND_BLOCKLIST`，在占位符展开时向后窥视紧随空白与相同中/英文单位（`次/处/条/个/帧/张/%/dB/dBm/s/Ts` 等）自动折叠去重，同时严格防误吞中文复合词（`条件`/`处理`/`次方`）与英文词前缀（`dB` 不误吞 `dBm`、`s` 不误吞 `slot`）。
  5. **`LIVE-05`（P2 性能/成本与核验加固：`Verify-Repair` 3.2× Token 暴涨 + 紧贴单位 `40ms` 逃逸封堵，`agent/synthesizer.py`、`verifier.py`）**：
     - **根因**：① `Verify-Repair` 重试轮次重复塞入整包原始工具摘要（`did_summary`/`lead_lag_summary`/`field_contexts`/`artifacts_overview`），导致 2 轮修复单轮 Token 飙升 3.2×；② 实测同时发现 `_NUMBER_TOKEN_RE` 尾部 `(?![A-Za-z0-9_])` 会放过无空格紧贴统计单位的裸数字（如真模型在 `ADV06/ADV09` 编造的 `40ms`、`2s`、`30dB`）；
     - **修复**：① 升级 `verifier.py::_NUMBER_TOKEN_RE` 显式匹配紧贴 `_STAT_UNIT_BODY` 的裸统计数字（彻底封堵 `40ms`/`2s`/`30dB`/`19.88dBm` 逃逸）；② 收紧首轮合成 System Prompt（明确禁写裸时长、裸计数、阿拉伯序号与尾随重复单位）；③ 在 `synthesizer.py` 新增 `_build_compact_repair_input()`，修复轮仅传 `previous_draft` + `verifier_diagnostics` + `repair_hint` + `allowed_domain_facts` + 紧凑 `claim_table`，并支持**单层局部修复与异常保底**（若仅 `chat_summary` 违规，修复轮只请求修复 `chat_summary` 且原样保留已通过核验的 `report_markdown`），修复轮载荷体积削减 60%+。
  6. **`LIVE-06`（P2 状态机契约漂移：`MT01 T2` 跳过 `LOCALIZE` 阶段，`agent/memory.py`、`agent/input_interpreter.py`）**：
     - **根因**：`MT01` T1 处于全局 `OBSERVE` 态，T2 首次引入明确局部时间窗 `01:34:54～01:34:56` 定位单边突变时，真 LLM 将 `plan_action` 误判为 `DEEPEN_INVESTIGATION`，跳过 `LOCALIZE` 直接进入 `CAUSAL_DEEP_DIVE`；
     - **修复**：新增 `should_converge_to_narrow_scope()` 并在 `input_interpreter.py` 与 `memory.py` 双重强制生效——当活跃计划处于全局 `OBSERVE`（无局部时间/时隙窗）且本轮首次引入显式局部时间/时隙窗进行异常定位或观测时，自动将 `DEEPEN_INVESTIGATION` 收敛为 `PlanAction.NARROW_SCOPE` / `InvestigationStage.LOCALIZE`。
- **回归测试套件**：
  - 新增 `tests/test_v62_live_llm_fixes.py`（6 项高保真 Mock LLM 端到端与单测用例，精确复现 `LIVE-01`~`LIVE-06` 全部真实 DeepSeek 故障场景与负向防误杀边界）。

---

### V-49：MT02 T6 归档重激活防 `CROSS_PLAN_CORRELATE` 误判与焦点时间窗一致性加固（`LIVE-07`）
- **复现现象**：
  - 接入真实 `deepseek-chat` 复测官方多轮 `MT02`：T5（`"这份数据的spf生效情况怎么样"`）已正确触发 `INIT_OR_SWITCH_PLAN` 归档 SFN 151 TA 计划并清空 SPF 计划 `wall_time_range=None`；但 T6（`"回到刚才SFN 151的TA突变，如果101改成3.5G小区呢"`）时，DeepSeek 将 `plan_action` 误判为 `CROSS_PLAN_CORRELATE`，系统虽锁定 `sfn=151` 并完成 `4.9G → 3.5G` 纠偏，却停留在当前 SPF 计划并沿用 `wall_time_range=None`，出现 `sfn=151` 与 `wtr=None` 矛盾态，导致 `FocusRetentionRate` 降至 `0.75`。
- **根因定位**：
  1. 在线解释器 `sys_prompt` 规则 2 未显式强调“回切/重激活历史归档计划必须走 `INIT_OR_SWITCH_PLAN` + `target_plan_id` 而非 `CROSS_PLAN_CORRELATE`”；
  2. `input_interpreter.py` 与 `memory.py::apply_interpretation_to_memory()` 缺少对“显式回切词（`回到刚才`/`切回`/`返回刚才`）或无跨计划关联词且未提及当前活跃计划的归档命中”的确定性后置锁，放任 `CROSS_PLAN_CORRELATE` 留在 SPF 空时间窗计划内执行。
- **修复方案**：
  1. **确定性归档重激活护栏（`agent/memory.py`、`agent/input_interpreter.py`）**：新增 `should_force_archived_plan_reactivation()`，当匹配到归档计划且命中显式回切词（无跨计划关联词），或 LLM 返回 `CROSS_PLAN_CORRELATE` 但问句无跨计划关联词且与当前活跃计划匹配分为 0 时，在 RL-5 之前与 `apply_interpretation_to_memory()` 内部双层强制收敛为 `PlanAction.INIT_OR_SWITCH_PLAN`、`target_plan_id = matched_archived.plan_id`、`linked_plan_ids = []`，无损重激活原 TA 计划并完整恢复 `wall_time_range` 与 `event_anchor`；
  2. **锚点-时间窗强不变量与在线 Prompt 边界清晰化**：在归档重激活路径强制兜底 `event_anchor != None` 时由 `expanded_wall_time_range` 自动回填 `wall_time_range` 杜绝 `(sfn, wtr=None)` 矛盾态；同步更新在线解释器 `sys_prompt` 规则 2 与规则 4，明确区分回切重激活（`INIT_OR_SWITCH_PLAN`）与联合关联分析（`CROSS_PLAN_CORRELATE`），保持 `MT03` 真实跨计划关联 100% 不受影响。
- **回归测试**：
  - 在 `tests/test_v62_live_llm_fixes.py` 新增 `test_live07_mt02_t6_reactivation_blocks_spurious_cross_plan_correlate`（同时覆盖 MT02 T6 误判纠偏 + `4.9G → 3.5G` 纠偏链 + MT03 T7 真实 `CROSS_PLAN_CORRELATE` 负向保护）。

---

### V-50：真实在线意图盲区、无线高级排障与纯 L2 537 全链路 0 崩溃修复（`IB-01` ~ `IB-08`）
- **专项评测背景**：
  - 基于 `main @ a0d7ed8` 直连真实 `deepseek-chat` 的意图盲区与高级无线排障专项评测（`intent_blindspots_and_rf_queries_report_v62.md`），系统暴露了 8 项生产级缺陷：纯 L2 537 数据集全工具因硬编码 `v_l1_srs_valid` 全面崩溃（`IB-08`）、`bfgain`/`postSinr` 突变无法自动展宽窗口并区分开关变化还是测量变化（`IB-03`）、单指标开放式相关性探索被降级（`IB-02`）、时频域干扰分布退化为普通标量统计（`IB-01`）、否定前置句被硬词锁劫持（`IB-04`）、L1×L2 吞吐自然语言触发不足及 AMBR 兼看 rank/MCS 被截断（`IB-05`）、多数据集模糊指代静默丢弃 B 组（`IB-06`）以及单轮三合一句仅执行其一（`IB-07`）。
- **逐项根因与修复方案**：
  1. **`IB-08`（P0 阻断：纯 L2 537 数据集全链路 0 崩溃与原生分析，`data/{duckdb_session,etl_l2_537,metrics}.py`、`knowledge_assets/field_catalog/l2_537/v1.yaml`、`tools/{inspect_schema,compute_stats,analyze_series,render_chart,drilldown_and_sql}.py`、`agent/harness_nodes.py`、`reporting/templates_by_intent.py`、`verifier.py`）**：
     - **根因**：① `duckdb_session.py` 在纯 L2 537 时仅创建 `v_l2_537_valid`，而 `inspect_schema` / `compute_stats` / `analyze_series` / `render_chart` / `explain_result` 均硬编码查询 `v_l1_srs_valid` / `v_l1_srs_raw` / `v_audit_rows`，直接触发 DuckDB `CatalogException`；② `l2_537/v1.yaml` 缺少 `bler`/`tb0AckNack` 与中文别名（误码/调度rank/NACK），且 `etl_l2_537.py` 未对 `harqNackFlag`/`ulMcs`/`dlBler` 等做流式数值转型；③ 纯 L2 537 条件交叉查询（如 `"调度rank高(>1)，误码也高"`）与双指标相关性（`schRank` vs `bler`）被 5 步 `cross_layer_l1_l2_v1` 误劫持；
     - **修复**：① 补全 `l2_537/v1.yaml` 与 `etl_l2_537.py` 数值列定义，为 `v_l2_537_valid` 接入 scope 下推与 `actual_time_range` 计算；② 新增 `bind_primary_metric_view()` 在连接级临时将 `v_l1_srs_valid`/`v_l1_srs_raw`（自动补齐 `'VALID_FLOW' AS flow_status` 投影）绑定至 `v_l2_537_valid` 而不伪造 `has_l1`/`v_audit_rows`，使全套统计/波形/相关性/图表工具 0 崩溃复用；③ 为 `inspect_schema`、`explain_result` 与 `compute_stats(ACTIVATION_RATIO)` 补齐纯 L2 分支（SPF 缺失输出诚实边界说明）；④ 新增 `_build_l2_rank_error_cross_sql()` 并在 `run_safe_sql_tool` 为聚合结果注册 `$.sql_rows[{i}].{col}` 断言，同步在 `templates_by_intent.py` 与 `verifier.py`（豁免 `rank>1` / `rank<=1` 条件标签）完成零幻觉表格渲染；⑤ `redlines.py` 为纯 L2 原生分析（BLER/rank 交叉/相关性）加保护锁，不再误入 5 步联合分析。
  2. **`IB-03`（P1 高危：`bfgain`/`postSinr` 突变 —— 开关变化 vs 测量变化精准归因，`knowledge/catalog.py`、`data/waveform.py`、`agent/{redlines,harness_nodes}.py`、`reporting/templates_by_intent.py`）**：
     - **修复**：① 升级 `extract_metrics_from_text()` 支持数组族与工程简写别名（`bfgain/bf增益 → instBfSinrGain[0]`、`postSinr/后验SINR → postSinrPerUe[0]`）；② 在 `preparse_pre_llm_redlines()` 构造首轮 `sfn + wall_time` `resolved_event_anchor`，RL-5 对单秒点在 `METRIC_COUPLING` 与 `ANOMALY_DIAGNOSE` 均自动展宽至 `[-15s, +10s]`；③ 在 `scan_co_moving_metrics()` 支持首轮 `sfn + wall_time → ev_slot` 精确锚定，将 `postSinrIrcFlag`/`bfGainAlgInd`/`isBfGainCalc` 纳入离散开关白名单，并新增严格过滤真实开关/标志列的 `driver_attribution` 归因引擎（`SWITCH_DRIVEN` / `MEASUREMENT_DRIVEN` / `MIXED_SWITCH_AND_MEASUREMENT`），同步在因果报告与对话摘要零幻觉呈现。
  3. **`IB-02`（P1：单指标开放式相关性探索防降级，`agent/{redlines,harness_nodes}.py`）**：
     - **修复**：在 `CAUSAL_DEEP_DIVE_RE`/`COUPLING_RE` 与 `_execute_metric_coupling_call` 的 `is_open_co_move` 中补充 `和/与/跟什么相关/有关|相关因素/指标`，放开单指标探索性相关性提问（如 `"preSinr变化趋势和什么相关"`）的 `METRIC_COUPLING` 1-to-N 全表扫描路径，杜绝被 RL-5 误降级为 `METRIC_OBSERVE`。
  4. **`IB-01`（P1：时频域干扰分布定量分析与热力图，`tools/compute_stats.py`、`agent/{redlines,harness_nodes}.py`、`reporting/templates_by_intent.py`）**：
     - **修复**：`infer_start_grain()` 映射 `时频域/时频 → SYM_RB`、`子带 → FREQ_RB`；对时频干扰分布问句自动追加 `SUBGROUP_RANK(group_by="symIdx")` 与 `HEATMAP_CHART(SYM_RB)`；`compute_stats.py` 注册 Top-6 `symIdx` 子群 P50/均值/样本数、`subgroup_spread.delta` 以及 `freqAntNi[*]`/`srsLocCellNiPerSeg[*]` 频域阵列 P50 与 `freq_domain_ni_spread.delta` 断言，并在报告与摘要模板完整呈现。
  5. **`IB-04`（P2：否定前置句防硬词锁劫持，`agent/redlines.py`）**：
     - **修复**：新增 `_NEGATION_PREFIX_RE` 与 `_has_non_negated_match()` 并在规则初判、小区对比判断与 RL-5 全量硬词锁（`FEATURE_AUDIT` / `AB_COMPARISON` / `MULTI_BENCHMARK` / `ANOMALY_DIAGNOSE` / `DATA_AUDIT`）全面启用，消除 `"不是要看 SPF 生效比例，我想看的是 TA 和 preSinr 的联动趋势"` 被误劫持为 `FEATURE_AUDIT`。
  6. **`IB-05`（P2：L1×L2 跨层联查触发补全与 AMBR `full` 模式，`agent/{redlines,harness_nodes}.py`）**：
     - **修复**：扩展 `JOINT_L2_KPI_RE` 覆盖 `吞吐|速率|权值|SRS权|PMI权|开环权|rank|MCS`，使自然语言跨层排障（J02）准确命中 `cross_layer_l1_l2_v1`；当按 AMBR 询问特性生效且同时询问 `rank`/`MCS`/`谱效`/`权值`/`吞吐` 时（J03），`joint_ambr_analysis` 自动切换 `focus_mode="full"` 同步输出 rank/MCS 时序图。
  7. **`IB-06`（P2：多数据集模糊指代 HITL 与双集单跑显式作用域声明，`agent/{redlines,synthesizer}.py`）**：
     - **修复**：新增 `_resolve_dataset_bindings_with_notice()`：双数据集下遇到无小区号/无数据集名的模糊指代（如 `"这两个的 RSRP 差距大吗"`，A02）触发 `WAITING_HITL` 澄清；双数据集下执行单集分析且未显式点名数据集时（A01），在 `boundary_and_gaps` 与报告前缀显式声明仅聚焦分析的目标数据集与被排除数据集名称，杜绝静默丢弃 B 组。
  8. **`IB-07`（P2：单轮多意图复合问句并发执行，`agent/{redlines,harness_nodes}.py`、`reporting/templates_by_intent.py`）**：
     - **修复**：RL-5 同步采集非否定并发 `secondary_intents`（`DATA_AUDIT` / `ANOMALY_DIAGNOSE` / `FEATURE_AUDIT` / `METRIC_COUPLING`）；`interpret_and_update_plan_node` 追加 `SCHEMA_OVERVIEW` / `CHANGEPOINT_SCAN` 目标；修复 `templates_by_intent.py` 优先渲染主意图 `FEATURE_AUDIT` 并通过 `_build_secondary_intent_sections()` 追加并发数据质量与突变扫描章节，实现 M01 三合一单轮完整闭环。
- **回归测试套件**：
  - 新增 `tests/test_v62_intent_blindspots_and_l2.py`（8 项端到端回归用例，全面覆盖 `IB-01` ~ `IB-08`，含纯 L2 537 五探针 `S1~S5`、`U03A/U03B` 开关 vs 测量双工况、时频域干扰热力图+极差、否定前置、J02/J03、A01/A02 与 M01 三合一句）。

---

### V-51：系统级鲁棒性总收口 3 项隐蔽缺陷修复（`ROB-01`、`POL-01`、`ROB-02`）
- **压测与验收背景**：
  - 在 `main @ 2cdb764` 完成 `IB-01`~`IB-08` 8/8 全部真 LLM 关闭及 4 大系统级压测（7 类脏数据 ETL Fuzzing、并发 409/Cancel/崩溃重启自愈、20 轮长会话记忆压测、4,000 列×15,000 行超宽表压测）后，定位并闭环根治最后 3 项隐蔽缺陷：
- **逐项根因与修复方案**：
  1. **`ROB-01`（P1 运行时崩溃：全 NULL 指标列被 ETL 裁剪后绘图触发 `BinderException`，`tools/render_chart.py`）**：
     - **根因**：当 CSV 中目标指标（如 `taValue`/`usrRsrp`）及全部默认观测列均全为空而被 ETL 稀疏裁剪时，`eff_metric` 仍回退为不在 `avail` 中的 `metric` 并直接透传给 `build_scatter_chart_spec` / `build_cdf_chart_spec` / `build_heatmap_chart_spec`，导致 DuckDB `BinderException`；
     - **修复**：在 `run_render_chart()` 进入 `CDF / SCATTER / HEATMAP` 分支前增加 `not eff_metric or eff_metric not in avail` 前置守卫，返回合法空图 `ChartSpec(series=[], coverage_status="partial")` 与友好边界声明（透传至 `ToolArtifact.limitations`），彻底消除全空指标列崩溃。
  2. **`POL-01`（P1 真 LLM 方向极性反转幻觉，`verifier.py`、`agent/synthesizer.py`）**：
     - **根因**：用户带错误前提提问（如“为啥吞吐掉了”，但实测 B 组 `suRank` 由 `1.75` 涨至 `3.25`、谱效由 `20.0` 涨至 `30.0`）时，真实 LLM 迎合前提写出“从 `{{claim:c1}}` 降至 `{{claim:c2}}`”；因占位符数值全部合法，既有纯数值核验器 100% 放行；
     - **修复**：① 在 `verifier.py` 新增确定性方向极性核验器 `_check_directional_polarity()`，接入 `render_and_verify_direct_answer()` 与 `diagnose_template_against_claims()`，精确捕获“从低值降至高值”、“从高值升至低值”、“大小关系（高于/低于）反转”及“有符号增量 `delta/rel_pct` 与增减动词矛盾”（`error_kind="DIRECTIONAL_POLARITY_REVERSAL"`），自动触发 LangGraph Loop 3 自修复纠偏；② 在 `synthesizer.py::_build_llm_synthesis_input()` 系统 Prompt 新增红线规则 5，强制先核对数值大小与差值符号，若用户前提与实测方向相反必须在首句先纠偏，严禁迎合错误前提。
  3. **`ROB-02`（P2 20 轮长会话 `langgraph_checkpoints.sqlite` 膨胀至 11.4 MB，`agent/graph.py`）**：
     - **根因**：每轮 `run_turn()` 为独立 `thread_id` 写入 6~10 个中间 superstep 快照及全部 `writes` 通道日志，且完结后永不清理、未启用 `INCREMENTAL` 空闲页回收，导致 20 轮后检查点库膨胀至业务库 6.6 倍；
     - **修复**：① `_create_checkpointer()` 对新建检查点库开启 `PRAGMA auto_vacuum=INCREMENTAL;`；② 新增线程安全的 `prune_session_checkpoints()` 并在 `_finalize_and_persist_turn()`、`_persist_aborted_turn()` 与 HITL 取消路径自动执行：压缩刚完结/中止线程仅保留 1 条终态快照（删除全部中间 superstep 与 `writes`，100% 兼容 `get_state(cfg)` 读取 `final_report` / `turn_artifacts`），并按每会话最近 `keep_recent_completed=3` 轮滑窗淘汰更早期已完结线程（同时严格保护所有 `WAITING_HITL` 挂起断点），随后执行 `PRAGMA incremental_vacuum` 与 `PRAGMA wal_checkpoint(TRUNCATE)` 即时归还磁盘空间，将 20 轮检查点库从 `11.4 MB` 压降至 `< 1 MB` 且 O(1) 有界。
- **回归测试套件**：
  - 新增 `tests/test_v62_robustness_closure.py`（3 项专项回归用例：全空列 `F5_EMPTY_AND_ALLNULL` 端到端与三类图表零崩溃、`POL-01` 真实极性反转拦截+Loop 3 自修复闭环、`ROB-02` 20 轮长会话压测控容与 `WAITING_HITL` 存活恢复验证）。

---

### V-52：真实场测实用性与 Web 工作台可用性 13 项缺陷闭环（`UAT-01` ~ `UAT-06`、`UX-01` ~ `UX-07`）
- **实测与验收背景**：
  - 基于 `main @ ea50efc` 在 4 套高噪声外场特征数据集 + 真实 `1280×712` 浏览器工作台交互验证中，闭环修复全部 11 项 UAT/UX 报告问题及 2 项现场追加发现（纯 537 数据集源状态勾选态 + 干扰时频热力图补齐 `slot` 与梳齿 `ktc` 维度）：
- **后端数据与射频算法修复（`UAT-01` ~ `UAT-06`）**：
  1. **`UAT-01`（P0 · L2 537 字符串 `ambr`/`tb0AckNack` 抹空修复，`data/etl_l2_537.py`、`data/joint_l1_l2.py`、`agent/harness_nodes.py`）**：
     - 从 `_L2_537_BIGINT_COLS` 移除 `ambr`/`ueambr`/`dlambr`/`tb0acknack`/`tb1acknack` 保留原值 `VARCHAR`，并新增 `_detect_non_numeric_overrides()` 首 200 行抽样转型损失门禁（非空转空率 >5% 自动降级 `VARCHAR`）；`joint_l1_l2.py` 接入 `_natural_ambr_sort_key()` 支持 `200M < 500M < 1000M < 1G` 自然排序；`_build_l2_rank_error_cross_sql()` 兼容数值 `>0` 与 `'NACK'/'NAK'/'ERR'/'FAIL'` 文本枚举。
  2. **`UAT-02`（P0 · 变点物理底线 + 分小区子群隔离 + 大气波导机理召回，`data/waveform.py`、`tools/compute_stats.py`、`agent/synthesizer.py`、`reporting/templates_by_intent.py`）**：
     - `scan_changepoints()` 引入指标族物理最小跳变底线（RF dB/dBm `min_abs_step=2.5 dB / min_global_std=0.6`，TA `5.0 raw / 1.0`），彻底消除平稳小区白噪声伪变点；
     - `compute_stats(RANK_SUBGROUPS)` 多小区下输出 `per_cell_subgroups`、`per_cell_spread`、`top_anomalous_cell`、`per_cell_freq_ni` 与 `tdd_remote_cli_fingerprint`，自动识别前序符号衰减 ≥3 dB 并召回 `_concepts.yaml::fp_tdd_remote_cli_symbol_decay` 机理写入报告与合成上下文。
  3. **`UAT-03`（P1 · 因果图剥离被动 SPF 退出防 `H4` 误反超 `H1`，`knowledge_assets/playbooks/causal_graphs/ta_anomaly.yaml`、`knowledge/causal_graph.py`）**：
     - 从 `H4_BWP_OR_SRS_CONFIG_FLIP` 剥离被动状态位 `codeUsrSpfFlag`（仅保留真实配置/开关列 `bwpId`/`bwpReConfigFlag`/`freqUserRbNum`/`srsSpfSwitch`/`isAiranActInd`）；在 `H1` 增设可选无开关翻转加分项并增强 AR(1) 缓降门限容差，确保链路衰落致 SPF 被动退出时 `H1` 稳居第一且 `H4` 被正确证伪，而真实主动 BWP/开关切换仍准确确认 `H4`。
  4. **`UAT-04`（P2 · L2 537 字段多源目录校验，`tools/compute_stats.py`、`data/waveform.py`）**：
     - 将 `unmapped_queried` 移至 `bind_primary_metric_view()` 之后并联合检查 `active_src` / `l1_srs` / `l2_537` 目录，`tb0SchMcs`/`schRank`/`bler` 不再误标为未映射字段。
  5. **`UAT-05`（P2 · 多指标 `ANOMALY_DIAGNOSE` 次指标补采 + Verify-Repair 降频，`agent/harness_nodes.py`、`agent/synthesizer.py`、`verifier.py`）**：
     - 多指标 `ANOMALY_DIAGNOSE`（如“TA 和 RSRP 变化怎么样”）自动补采全指标 `STATS_SUMMARY`；加固首轮 LLM 合成 Prompt 并在 `verifier.py` 精准豁免无害无线标识（`Ktc=2/4`、`S3·sym10`、`Slot 3`、`H1~H6`、`Panel 1~4`），同时严守统计量纲数值零放水红线。
  6. **`UAT-06`（P1 · 干扰时频热力图补齐 `slot` 与梳齿 `ktc` 维度，`knowledge_assets/field_catalog/l1_srs/v1.yaml`、`data/etl_srs.py`、`tools/compute_stats.py`、`reporting/{chart_spec,chart_html}.py`、`tools/render_chart.py`、`app/static/index.html`）**：
     - 升级 `ktcIdx`/`combIdx`/`ktcType` 为 `VERIFIED`（`FREQ_RESOURCE`）并在 ETL 保留 `ktcIdx`/`combIdx`/`ktcType`/`slotId`/`subFrmNum`；`build_heatmap_chart_spec()` 按 `(cell_key, slot_in_frame, symIdx, ktc, rb_bucket)` 精确分组输出 `slot_sym_ktc_heatmap`（X 轴 `S{slot}·sym{sym}`，多梳齿下支持 `全部(RB×Ktc)` 与单梳齿芯片切换，绝不跨 slot/梳齿混算）；浏览器实测同步捕获并修复了 ECharts `visualMap` 缺 `dimension: 2` 导致 9 元组热力格透明的隐蔽缺陷。
- **Web 工作台前端与报告渲染修复（`UX-01` ~ `UX-07`）**：
  1. **`UX-01`（`styles.css`、`index.html`）**：修复 `.workspace-grid.wide-right` 移除幽灵 `0px` 首列改为 2 列自适应布局，收起侧栏后对话与右栏完整铺满 `1280px` 并触发 `currentChart.resize()`。
  2. **`UX-02`（`styles.css`、`index.html`、`chart_spec.py`、`chart_html.py`）**：`#chartBox` 改为 `overflow-y: auto` 动态内层画布彻底消除多面板截断；同子图 `markLine` 标签按时间间距去重仅显 Top-3 + hover 提示；离散整型指标轴设置 `minInterval: 1`；补齐 `时隙符号热力图`/`时频热力图`/`CDF 分布图` 中文页签、热力图 `dBm` 单位与非散点图自动隐藏 `#brushSwitch`。
  3. **`UX-03`（`index.html`）**：`#jointQuickBar` 改为严格要求同时挂载 `l1_srs` 与 `l2_537` 才显示，纯 L2 537 会话不再弹出虚假联合分析横幅。
  4. **`UX-04`（`styles.css`、`index.html`）**：左侧栏加宽至 `228px` 消除 `SINGLE` 裁切与 `30 kHz` 折行；`#contextPlanStrip` 超过 2 条事实时默认折叠为 `+N 条` 展开按钮释放对话区视口。
  5. **`UX-05`（`agent/synthesizer.py`、`reporting/renderer.py`）**：前缀与块级 Markdown 强制 `\n\n` 分隔、正文 `## ` 自动降级为 `### `；报告章节动态连续编号（零跳号/零重号）；移除服务器本地绝对路径泄露改为 `[离线交互图](/api/artifacts/{id}/export-html)`。
  6. **`UX-06`（`styles.css`、`index.html`）**：`回查原始行` 与单点溯源升级为固定表头的紧凑射频诊断表，自动过滤内部系统 ID 列并支持每行展开全部字段抽屉。
  7. **`UX-07`（`data/etl_srs.py`、`app/api_server.py`、`styles.css`、`index.html`）**：左侧数据集行改为双源勾选态（`✓ SRS` / `+ SRS`、`✓ 537` / `+ 537`），后端同步新增 `attach_l1_srs_to_dataset()` 与 `POST /api/datasets/{id}/attach-l1(-jobs|-upload)`，打通“先导 537 再补挂 L1 SRS”的完整闭环。
- **回归测试与 4 道门禁 + 浏览器实景验收**：
  - 新增 `tests/test_v62_uat_and_ux_fixes.py`（7 组端到端回归测试覆盖全部 13 项），同步更新 `tests/test_real_data_e2e.py` 侧栏宽度断言（`192px → 228px`）；
  - 全量门禁：`srs-agent validate` 100% PASS、`pytest -q` **120/120 PASS**、`evals/run_eval.py` **30/30 PASS**、`LANGGRAPH_STRICT_MSGPACK=true srs-agent eval-multiturn` **7/7 PASS（`STDERR_BYTES=0`）**；
  - 本地 `1280×712` 浏览器实景验收全部通过（左侧双源勾选、纯 537 无联合横幅、收起侧栏 `453px + 827px = 1280px`、着色 `Slot×Sym×Ktc×RB` 热力图与 `Slot 3 / sym 10 / ktcIdx=0 / -102.5 dBm` 悬停提示、紧凑回查表、连续章节编号与路径脱敏）。

---

### V-53：双源下“按 AMBR 查 L1 指标变化与分布”防误劫持为 5 步 L1+L2 联合分析
- **复现场景**：
  - 双源（L1 SRS + L2 537）数据集下提问 `"这份数据下每个ambr干扰的变化情况怎么样，分布如何"`，系统因关键词 `ambr` 直接劫持进入固化 5 步 `cross_layer_l1_l2_v1` 联合分析（输出无关的谱效、权值占比、SU/MU、rank、MCS 联合对照结果）。
- **根因定位**：
  1. `agent/redlines.py` 的 `is_joint_l1_l2_query` 只要命中 `ambr` 即强制路由 `cross_layer_l1_l2_v1`，未区分“真正的 5 步跨层联合分析/AMBR SPF 特性审计”与“仅以 `ambr` 作为用户分组维度查看具体 L1 物理指标（干扰/RSRP/SINR/TA）变化与分布”；
  2. `data/duckdb_session.py` 中 `v_l1_srs_valid` / `v_l1_srs_raw` 未投影 537 的 `crnti → ambr` 映射列，导致原生 L1 统计、时序散点图与热力图无法直接按 `ambr` 分组与分面。
- **修复方案**：
  1. **精准路由隔离（`agent/redlines.py`）**：新增 `is_per_ambr_l1_metric_query` 判定——当同时挂载 L1+L2、问句含 `ambr` 且明确指定 L1 物理指标（如 `srsUeNiDb`/`usrRsrp`/`preSinr`/`taValue`）、且不含 L2 调度 KPI / 5 步联合词 / SPF 特性审计信号时，保持原生 L1 Playbook，不再误劫持至 `cross_layer_l1_l2_v1`（保留按 AMBR 查 SPF 生效比例与 5 步联合分析 100% 不变）。
  2. **DuckDB L1 视图零膨胀自动投影 `ambr`（`data/duckdb_session.py`）**：双源挂载且 537 含 `ambr`/`crnti` 时，预构建 1:1 去重临时映射表 `__l2_crnti_ambr_map` 并 `LEFT JOIN` 投影 `ambr` 列至 `v_l1_srs_valid` 与 `v_l1_srs_raw`。
  3. **分 AMBR 统计、趋势与散点/热力图分面（`agent/harness_nodes.py`、`tools/{compute_stats,render_chart}.py`、`reporting/{chart_spec,chart_html,templates_by_intent}.py`、`agent/synthesizer.py`、`verifier.py`、`app/static/index.html`）**：
     - 自动追加 `SUBGROUP_RANK(group_by="ambr")`（输出自然排序的 `ambr_profiles`：各 AMBR 的 P10/P50/P95/均值/范围/标准差/前半→后半 P50 变化量 `trend_delta`/样本数/关联 C-RNTI 数与 AMBR 间极差，全量注册 `ClaimableMetric` 含 `$.ambr_count`）；
     - 干扰分布问句自动追加 `HEATMAP_CHART(SYM_RB, facet_col="ambr")`，并与 `SCATTER_CHART(facet_col="ambr")` 一同按 AMBR 独立分面展示，Tooltip 与坐标轴精确显示 `AMBR {val}`；
     - `verifier.py` 补全 `AMBR` 带宽后缀标签（如 `AMBR 1000M` / `AMBR=500M`）安全豁免（严格守护统计量纲红线）。
- **回归与 4 道门禁**：
  - 在 `tests/test_v62_uat_and_ux_fixes.py` 新增 `test_v53_per_ambr_l1_interference_query_not_hijacked_to_joint_analysis`（含正向分 AMBR 干扰变化+分布+双图分面验证与负向 AMBR SPF 特性审计保活验证）；
  - 全量门禁：`srs-agent validate` 100% PASS、`pytest -q` **121/121 PASS**、`evals/run_eval.py` **30/30 PASS**、`LANGGRAPH_STRICT_MSGPACK=true srs-agent eval-multiturn` **7/7 PASS（`STDERR_BYTES=0`）**。

---

### V-54：外场泛化盲区、防偏差与系统内存/时延问题基线归档及 BesaMaster `v7.0-Lean` 架构定稿（`GEN-01`、`SOL-01`、`BIAS-01~03`、`SYS-01~03`）

- **复盘背景与基线锚点**：
  - 基于 `main @ 97d9676` 完成外场 4 大实战案例 + 5 项未见工程泛化探针（`G1~G5`）实测，并经研发与测试联合架构评审，系统性梳理出制约 Agent 自由度、无偏差数据处理、跨轮深挖与本地 Windows/DeepSeek 稳定落地的 **8 大核心问题基线（5 项业务与无线防偏差问题 + 3 项系统内存/安全/时延架构问题）**，统一收敛承载至 `v7.0-Lean` 详细设计与测试签收基线（见 `docs/09_V70_CODEAGENT_ARCHITECTURE_AND_DETAILED_DESIGN.md` 与 `docs/10_V70_CODEAGENT_TEST_AND_EVAL_DESIGN.md`）。

- **一、业务泛化与无线统计防偏差问题基线（5 项）**：
  1. **`GEN-01`（P0 · 静态 10 类意图与固定剧本无法承载外场长尾组合深挖，对应探针 `G2~G5`）**：
     - **复现与业务痛点**：未预置剧本的外场自由工程问题在 `97d9676` 上普遍失灵——① **`G2`**：找出 L2 537 高误码 Top-3 `crnti` 再跨表反查 L1 SRS 信道质量与带宽；② **`G3`**：多条件联合阈值切片（如 `101` 小区 `preSinr < 6 & taValue < 20` 样本数与 RSRP 中位数，含 `cnt=0` 空集边界）易被误判为 `DATA_AUDIT` 全表盘点；③ **`G4`**：跨符号差值（`sym10/11` 相对 `sym13`）在前后半段的二次变化量；④ **`G5`**：针对 `AMBR=1000M` 限制 `schRank <= 2` 的 What-If 反事实 BLER 与吞吐估算。此前每遇新组合（如 `IB-08`、`V-53`）需跨 5~10 个文件堆叠正则与硬编码分支，维护成本不可持续。
     - **根因定位**：`agent/harness_nodes.py::harness_planner_node()` 虽装配了 `ContextAssembler` 但未调用 LLM 自主规划；单纯依赖“固定句式 + 填参数”（如已膨胀至 1,274 行的 `tools/compute_stats.py`）无法穷举多步 CTE 窗口推导、跨表动态 `JOIN` 与自定义衍生公式。
     - **收敛方案（黄金分工）**：确立 **`run_stat_tool`（6 大参数化确定性统计原语，固定算法骨架填参直查 `TEMP VIEW` 门牌号零复制） + `run_sql`（五重受控自由 DuckDB SQL，覆盖多步 CTE / 跨层 `JOIN` / `NTILE` / `FILTER` 反事实）** 协同体系，配套 `discover_workspace`（4,000 列语义检索）与 `load_skill`（按需渐进披露诊断 SOP）。
  2. **`SOL-01`（P0 · 多轮追问 A/B 双臂挂载会话隐式丢弃 B 组退化为单臂分析）**：
     - **复现与业务痛点**：会话同时挂载并启用 `A` / `B` 双臂数据集，首轮对比正常，次轮简短追问（如“那在 `symIdx=10` 上差多少？”未重复提及“对比/两组”）时回退 `SINGLE` 绑定仅查第 1 份数据集，静默丢弃 B 组导致多轮对比断链。
     - **根因定位**：`agent/redlines.py::_resolve_dataset_bindings()` 在非 `AB_COMPARISON` 主意图下默认回落 `{"SINGLE": enabled_ids[0]}`，未将 `has_ab_arms` 作为会话级常驻约束透传锁定。
     - **收敛方案**：只要会话同时启用 `A` 与 `B` 双臂（`has_ab_arms == True`）且用户未显式限定单组，`intake_guard` 无条件锁定双臂数据集并将 `role_arm` 分组要求与上轮双臂 `ArtifactRef` 摘要常驻注入主脑上下文；Layer A `INV-5` 对单臂漏查执行确定性回环补齐。
  3. **`BIAS-01`（P0 · 自由 SQL 对 `dBm` 绝对功率列裸调算术 `AVG()` 失真与正大哨兵指数溢出）**：
     - **业务风险**：大模型极易对 `usrRsrp` / `srsUeNiDb` / `isRsrp` 等对数域功率列写算术 `AVG(col)`（如 `-70 dBm` 与 `-100 dBm` 各半误算为 `-85 dBm`，真实线性均值应为 `-73.0 dBm`）；且若列内残留未入字典正大哨兵（如 `32767`），`POWER(10.0, x/10.0)` 会直接溢出为 `DOUBLE Inf`。
     - **收敛方案**：在 `data/duckdb_session.py` 预注册带 `[-200, 100] dBm` 安全区间过滤的 `rf_dbm_mean(x)` 及 `rf_p50`/`rf_p95`/`rf_iqr` 只读宏；在 `safe_sql.py` C++ AST 层联动 `v1.yaml` 精准阻断对 `dBm` 绝对功率列的裸 `AVG()`（穿透 `CAST`/`TRY_CAST`，保留相对差值 `dB` 合法统计），返回宏改写指令引导 1 步自修。
  4. **`BIAS-02`（P0 · `G4` 差值禁口算失真与“LLM 手填 Claim 伪造零幻觉”信任边界风险）**：
     - **业务风险**：① `verifier.py` 禁止模型口算减法，若 SQL 仅查出单点中位数未直接产出差值列，模型被迫放弃定量差值或乱套旧数（`G4` 现象）；② 若允许 LLM 自行调用 `emit_claim(value, is_exact_ratio)` 手填数值，错误算术或漏标流控 `partial` 的精确比率将被洗白绕过 `verifier.py`。
     - **收敛方案**：实施 **100% 引擎级单向 Provenance 2.0**——严禁 LLM 手填数值，所有 `ClaimableMetric` 仅由 DuckDB 查询结果行或 `run_stat_tool` 引擎自动生成，由引擎根据 `v_audit_rows > 0` 强制打标 `coverage_status="partial"` 并注入真实 `sample_size`；规范所有差值/变化率必须在 SQL `SELECT` 中直接算出 `delta` / `ratio_pct` 列。
  5. **`BIAS-03`（P1 · 混杂审计误伤描述性查询、反向前提迎合、轮发权重与高残余深挖闭环）**：
     - **业务风险**：变带宽 `freqUserRbNum` 混杂易致辛普森悖论、1T4R/2T4R 混排未去重易放大 2 倍权重、用户反向错误前提易诱发模型迎合；但若对纯描述性查看也强拦混杂审计会增加无谓回环（`P1-1`），靠中文正则猜极性方向也存在脆弱边界（`P1-2`）。
     - **收敛方案**：建立 `<5ms` 0-LLM `Layer A` 科学不变量门禁（`INV-1~INV-6`）——按 `ConclusionKind` 区分纯描述观测（直接放行）与因果/优劣/收益定性（必查 `audit_confounders`）；以结构化 `premise_verdicts` 绑定引擎实测差值符号做 0-LLM 反迎合校验；强锁混合流数下的 `sounding_round` 去重口径；对高残余未生效样本（`>5%`）自动联动泛化的 `decision_stump_scan` 挖掘隐藏门槛特征。

- **二、系统架构、本地 Windows 内存安全与 DeepSeek 时延/成本问题基线（3 项）**：
  6. **`SYS-01`（P0 · 现网 `run_safe_sql_tool` 断盘前 5 视图 `SELECT *` 全表物化导致 4,000 列宽表 OOM 地雷）**：
     - **现网代码定位**：`tools/drilldown_and_sql.py:167-182`。
     - **根因定位**：执行 `SET enable_external_access = false;` 切断磁盘权限后，指向 Parquet 的 `TEMP VIEW` 门牌号无法再回查磁盘；现网代码为此在断盘前对全部 5 张活跃视图执行了 `CREATE TEMP TABLE __mat_{vname} AS SELECT * FROM {vname}` 全量复制（且限制 `memory_limit="512MB"`）。在 `SQL-First` 高频查询真实外场 200MB / ~4,000 列宽表时，哪怕 SQL 仅查 2 列也会解压复制双份 4,000 列全表（`valid` + `raw`），必然触发 Windows OOM 或 2~3s 延迟。
     - **收敛方案**：升级为 **C++ AST 驱动的按需表+列裁剪极窄物化**——断盘前从已校验 AST 精确提取实际引用的视图与列名集合，仅复制命中的表与列（`COUNT(*)` 仅投射单列，禁止宽表无小 `LIMIT` 的裸 `SELECT *`，且严禁将 `v_l1_srs_arrays` 纳入物化，长数组统一走 `array_channel_stats` 按 `rxAntNum` 流式聚合），再执行 `SET enable_external_access = false;`，将单次物化开销从数百 MB 压降至 `< 2MB`（`< 20ms`）。
  7. **`SYS-02`（P0 · 本地 Windows 子进程沙箱逃逸/冷启风险规避与 `where_sql` 旁路注入封堵）**：
     - **根因定位**：本地 Windows 无 Docker 下，纯 CPython AST 黑白名单无法彻底封死 `str.format`、无双下划线帧属性 `gi_frame.f_builtins` 穿透及科学计算库 C 级文件 I/O，且 `spawn` 冷启耗时 1.5~3.5s；同时 `run_stat_tool` 接收的自定义条件片段若直接拼接可能绕过 `safe_sql`。
     - **收敛方案**：Phase 1~2 砍掉 Python 子进程沙箱，保持本地 Windows 纯单进程零冷启架构（毫秒级 `con.interrupt()` 强中断、零孤儿进程、零 Parquet 句柄锁）；`run_stat_tool` 所有 `where_sql` / `group_a_where` / `target_condition_sql` 参数强制拼装通过 `safe_sql.validate_readonly_sql` C++ AST 白名单校验。
  8. **`SYS-03`（P0/P1 · 串行多轮 LLM 时延膨胀、多轨状态割裂、Claim 上下文膨胀与 DeepSeek 双协议容错）**：
     - **根因定位**：① 独立 Node 1 LLM + 多步规划 + 默认 Skeptic Critic + 合成会产生 6~12 次串行调用（35~80s）；② 在线自然语言快轨白名单与中途跨轨升级易重演误劫持与状态撕裂；③ 明细 SQL 若无上限注册 Claim 会撑爆 Node 5 上下文推高 Verify-Repair（`P1-3`）。
     - **收敛方案**：① **在线统一单环**：Node 1 改为 100% 0-LLM `intake_guard`（仅放行 `RL-1~3`、`Tier-0` 纯事实复用与显式按钮参数 `explicit_shortcut="joint_5step"`，并保留 0-LLM 事实抽取保活 `MT01~MT07`），其余 100% 自然语言提问直入 `investigator_agent`，日常 `STANDARD` 收敛至 **2~4 次 LLM（P50 ≤ 12s，P95 ≤ 22s）**，`Skeptic Critic` 仅在手动开启 `DEEP_DIVE` 时触发；② `InternalLLMClient.chat_messages` 支持 `native_tools` / `json_codeact` 自动降级并逐字节锁定 `messages[0]` 静态前缀（目标 KV Cache 命中率 `≥ 65%`）；③ `run_sql` 返回 `>15` 行时仅取 Top-12 注册 Claim，缺列报错自动回传 Top-5 相似列名，连续报错满 2 次或超时优雅降级兜底（0 次 HTTP 500）。

- **三、问题基线 → 研发阶段 → 量化验收门禁追踪矩阵**：

| 问题基线编号 | 类别 | 现网关联模块 | 计划闭环阶段 | 绑定自动化测试 / Holdout 盲测门禁 |
| :--- | :--- | :--- | :---: | :--- |
| **`SOL-01`** | 多轮业务状态 | `agent/redlines.py`、`agent/harness_nodes.py` | **Phase 0 ~ 1** | `BT-08`、`tests/test_v70_intake_and_sol01.py`、20 轮混合压测 |
| **`GEN-01`** (`G2~G5`) | 外场泛化自由度 | `agent/investigator.py`、`tools/drilldown_and_sql.py`、`tools/stat_tools.py` | **Phase 1 ~ 2** | `OM-01~OM-20`（实网盲测 Phase 1 `≥85%` 且 `G2~G5` 4/4，Phase 2 `≥90%`） |
| **`SYS-01`** | 4,000 列宽表零 OOM | `safe_sql.py`、`tools/drilldown_and_sql.py` | **Phase 1** | `SQL-13~17`（4,000 列×10,000 行 `256MB` 限额下 `<50ms` 零 OOM） |
| **`BIAS-01`** | 射频功率物理量纲 | `data/duckdb_session.py`、`safe_sql.py` | **Phase 1** | `BT-01`、`SQL-18~23`（裸 `AVG(dBm)` 100% 拦截 + `32767` 零 `Inf` 溢出） |
| **`BIAS-02`** | 引擎单向造 Claim | `tools/drilldown_and_sql.py`、`tools/stat_tools.py`、`verifier.py` | **Phase 1** | `OM-03`(`G4`)、`BT-04`、`BT-09`、`SQL-25~26`（终稿裸数字 `= 0`） |
| **`SYS-03`** | 统一单环与时延/容错 | `llm/client.py`、`agent/investigator.py`、`agent/harness_nodes.py` | **Phase 1** | `tests/test_v70_llm_protocol.py`、实网 `STANDARD` P50 `≤12s` / KV Cache `≥65%` |
| **`SYS-02`** | Windows 单进程与防注入 | `tools/stat_tools.py`、`safe_sql.py` | **Phase 1 ~ 2** | `SQL-01~12`、`test_v70_stat_tools_accuracy.py`（`where_sql` 注入 100% 阻断） |
| **`BIAS-03`** | 科学不变量与深挖门禁 | `agent/critic_gate.py`、`tools/stat_tools.py` | **Phase 2** | `BT-02/03/05/06/07/10`、`OM-07/08`（实网 `BT-01~10 ≥ 90%`） |

---

### V-55：BesaMaster `v7.0-Lean` SQL-First CodeAgent 统一单环重构落地与 Gate 1~5 全量验收闭环（`GEN-01`、`SOL-01`、`BIAS-01~03`、`SYS-01~03`）

- **实施背景与基线锚点**：
  - 基于 `main @ 4ae5ab8`（V-54 问题基线与 `docs/09` / `docs/10` 定稿规格），完成 **BesaMaster `v7.0-Lean` SQL-First CodeAgent** 全栈重构（新增 14 个核心/评测/测试文件，向后兼容改造 22 个 `src/` 模块，100% 冻结 Layer 1 ETL 与存量知识资产契约，完整保留 `is_live=False`、`--playbook-only` 及遗留 `chat_json`-only 测试路径）。

- **一、V-54 全部 8 项问题基线闭环追踪矩阵**：

| V-54 问题编号 | 交付闭环模块 | 落地机制与关键契约 | 闭环状态 |
| :--- | :--- | :--- | :---: |
| **`GEN-01`** (`G2~G5`, `OM-01~20`) | `agent/investigator.py`、`tools/drilldown_and_sql.py`、`tools/stat_tools.py`、`tools/discover_workspace.py`、`knowledge/skills.py`、`tools/render_chart.py`、`reporting/chart_spec.py` | 上线统一在线单环 `investigator_agent`（6 原子原语 + `propose_conclusion`）：`discover_workspace` 4,000 列语义检索、`load_skill` 按需渐进加载 6 类领域 SOP、`run_sql` 受控自由 DuckDB SQL、`run_stat_tool` 6 大参数化统计原语、`emit_chart` 动态多类型可视化 | **已闭环（Mock 30/30，Live 待接入 Key 实测）** |
| **`SOL-01`** | `agent/redlines.py`、`agent/harness_nodes.py`、`agent/investigator.py`、`agent/critic_gate.py`（`INV-5`） | 会话启用 A/B 双臂时由 0-LLM `intake_guard` 持久化锁定 `has_ab_arms=True` 与 `ab_arm_dataset_ids`（除非用户显式限定单组），常驻注入主脑动态简报，并由 Layer A `INV-5` 对单臂漏查触发确定性回环补齐 | **已闭环** |
| **`BIAS-01`** | `data/duckdb_session.py`、`safe_sql.py` | 预注册 `rf_dbm_mean(x)`（`[-200, 100] dBm` 防 `32767` 指数溢出）及 `rf_p50`/`rf_p95`/`rf_iqr` 4 个 `TEMP MACRO`；`safe_sql.py` C++ AST 穿透 `CAST`/`COALESCE` 精准拦截对绝对功率 `dBm` 列的裸 `AVG()`，同时放行相对差值 `dB` 算术表达 | **已闭环** |
| **`BIAS-02`** | `tools/drilldown_and_sql.py`、`tools/stat_tools.py`、`verifier.py`、`agent/synthesizer.py`、`schemas.py` | 实施 100% 引擎单向 **Provenance 2.0**：仅允许 DuckDB / `run_stat_tool` 引擎生成 `ClaimableMetric`（严禁 LLM 手填数值），携带 `provenance_kind`/`sql_or_op_digest`/`sample_size` 透传至 `VerifiedClaim`；存在 `v_audit_rows > 0` 时比率指标强制标为 `partial` | **已闭环** |
| **`BIAS-03`** | `agent/critic_gate.py`、`tools/stat_tools.py`、`agent/synthesizer.py` | 上线 `<5ms` 0-LLM Layer A 科学不变量门禁（`INV-1~INV-6`，`≤1` 次回环），按 `ConclusionKind` 豁免纯描述观测并强检因果/优劣混杂审计、按结构化 `PremiseVerdict` 对 `REFUTED` 强制首句反迎合纠偏、锁定 `sounding_round` 去重与高残余 `decision_stump_scan` 联动；`DEEP_DIVE` 档位启用锚点隔离 Layer B Skeptic Critic | **已闭环** |
| **`SYS-01`** | `safe_sql.py`、`tools/drilldown_and_sql.py` | `ValidatedSqlPlan` AST 精确提取引用视图与列集（兼容方括号列与 `ARRAY_EXTRACT`），断盘前仅做按需表+列极窄物化（`COUNT(*)` 单列投射、宽表无小 `LIMIT` 裸 `SELECT *` 拦截、严禁物化 `v_l1_srs_arrays`），`256MB` 限额下 4,000 列宽表零 OOM | **已闭环** |
| **`SYS-02`** | `safe_sql.py`、`tools/stat_tools.py` | 保持本地 Windows 纯单进程零冷启架构（无 `scipy`/`numpy` 外部依赖，纯 Python stdlib 确定性统计引擎 + `seed=42`）；`run_stat_tool` 全部 `where_sql`/`group_*_where`/`target_condition_sql` 强制拼装过 `safe_sql` C++ AST 白名单校验 | **已闭环** |
| **`SYS-03`** | `llm/client.py`、`agent/investigator.py`、`agent/harness_nodes.py`、`tools/drilldown_and_sql.py`、`logging_ctx.py`、`data/metadata_db.py` | Node 1 升级为 0-LLM `intake_guard`（仅放行 `RL-1~3`/`Tier-0`/显式 `explicit_shortcut="joint_5step"`）；`llm/client.py` 新增 `chat_messages` 双协议自动降级（`native_tools` → `json_codeact`）、`deepseek-reasoner` `reasoning_content` 隔离与 `prompt_cache_hit_tokens` 落库；逐字节锁定 `messages[0]` 静态系统前缀；`run_sql` Top-12 Claim 限流与 `BinderException` Top-5 相似列名自修提示 | **已闭环** |

- **二、新增与改造模块清单**：
  1. **新增核心模块（5 个）**：
     - `src/srs_agent/knowledge/skills.py`：`SkillRegistry` 按需渐进 SOP 注册表（6 项技能、`<250` tokens 紧凑索引，并纳入 `srs-agent validate` 静态门禁）。
     - `src/srs_agent/tools/discover_workspace.py`：`run_discover_workspace`（4,000 列语义检索、字段元信息、3 个非空样例值、覆盖率/小区/时间窗/AMBR 盘点）。
     - `src/srs_agent/tools/stat_tools.py`：`run_stat_tool` 纯 Python stdlib 确定性统计引擎（6 显式 `op`：`compare_groups`、`audit_confounders`、`decision_stump_scan`、`co_moving_causal_scan`、`array_channel_stats`、`domain_workflow`），内置 `where_sql` AST 防注入与 `rxAntNum` 截断流式数组聚合。
     - `src/srs_agent/agent/investigator.py`：Node 2 统一在线主脑，维护字节锁定 KV Cache 系统前缀、动态工作区/记忆/`SOL-01` 简报、6 原语 + `propose_conclusion` 工具集及步数/连续报错熔断器。
     - `src/srs_agent/agent/critic_gate.py`：Node 4 双层门禁（Layer A 0-LLM `INV-1~INV-6` + `DEEP_DIVE` 专属锚点隔离 Layer B Skeptic Critic）。
  2. **新增 Phase 0 盲测与 v7.0 测试套件（9 个文件）**：
     - `evals/holdout_v70/{__init__.py,datasets.py,cases.py}` 与 `evals/run_v70_holdout.py`：30 题冻结 Holdout 盲测基准（`OM-01~20` 含 `G2~G5` + `BT-01~10`）、合成外场 CSV 夹具、独立 DuckDB 真值 Oracle 与 4 支柱客观评分器，支持 `--mode mock|offline|live --max-cost-rmb`。
     - 5 套 v7.0 专项单测与红队套件：`tests/test_v70_safe_sql_and_pruning.py`、`tests/test_v70_stat_tools_accuracy.py`、`tests/test_v70_intake_and_sol01.py`、`tests/test_v70_critic_and_verifier.py`、`tests/test_v70_llm_protocol.py`。
  3. **向后兼容改造模块（22 个 `src/` 文件）**：
     - 契约与遥测底座：`schemas.py`、`config.py`、`logging_ctx.py`、`data/metadata_db.py`、`agent/state.py`、`knowledge/validator.py`（新增 `EffortTier`/`ConclusionKind`/`PremiseVerdict`/`ConclusionProposal`、Provenance 2.0 字段、`prompt_cache_hit_tokens` SQLite 增量迁移及 `playbook_only` 配置）。
     - SQL 沙箱与宏：`data/duckdb_session.py`、`safe_sql.py`、`tools/drilldown_and_sql.py`（4 个射频 `TEMP MACRO`、AST 列裁剪与 `dBm` 裸 `AVG()` 拦截、Top-5 缺列模糊提示、Top-12 自动 Claim 与流控 `partial` 自动打标）。
     - 双协议 LLM 与动态图表：`llm/client.py`（新增 `chat_messages` 与 `native_tools` → `json_codeact` 黏性降级，保留 `chat_json` 不变）；`reporting/chart_spec.py`、`tools/render_chart.py`（新增 `build_custom_chart_spec` 与 `run_emit_chart`）。
     - 核验合成 2.0 与单环编排：`verifier.py`、`agent/synthesizer.py`（Provenance 2.0 透传、`PremiseVerdict` 反迎合横幅、`next_mining_leads` 与 2 轮 Verify-Repair 耗尽后的通用确定性表格安全兜底）；`agent/redlines.py`、`agent/harness_nodes.py`、`agent/graph.py`（`is_v70_codeagent_enabled()` 能力门禁、0-LLM `intake_guard`、`SOL-01` 锁、单环接线、新增 `sql_or_tool_step`/`gate_evaluated`/`mining_leads_ready` SSE 事件及 `_ALLOWED_MSGPACK_MODULES` 更新）。
     - API / SSE / CLI 与 Web 工作台：`app/api_server.py`、`app/turn_runner.py`、`app/cli.py`、`app/static/index.html`、`app/static/styles.css`（支持 `effort_tier`/`explicit_shortcut` 参数、CLI `diagnose --effort {STANDARD,DEEP_DIVE} --shortcut joint_5step --playbook-only` 与 `srs-agent eval-holdout`、前端 `STANDARD`/`DEEP_DIVE` 档位切换、折叠式 SQL/工具 SSE 卡片、报告核验数值 Provenance 2.0 悬停溯源气泡与可点击 `next_mining_leads` 追问芯片，同时严格保留 V-52 `UX-01~07` 布局契约）。

- **三、Gate 1~5 独立全量实测验收成绩单**：

| 验收门禁 | 执行命令 | 实测结果 | 状态 |
| :--- | :--- | :--- | :---: |
| **Gate 1：知识与技能静态契约** | `srs-agent validate` | 退出码 `0`（`知识资产契约校验 100% 通过。`） | **PASS** |
| **Gate 2a：全量回归（存量 + v7.0）** | `pytest -q -m "not live_deepseek"` | **235 passed, 0 failed, 0 skipped**（耗时 `328.51s`，含 121 存量 + 114 v7.0） | **PASS** |
| **Gate 2b：单轮 30 题 Golden Set** | `PYTHONPATH=src python3 evals/run_eval.py` | **30/30**（`intent_accuracy=1.0`，`status_gate_accuracy=1.0`，`all_passed=true`） | **PASS** |
| **Gate 2c：严格 Msgpack 多轮评测** | `LANGGRAPH_STRICT_MSGPACK=true srs-agent eval-multiturn` | **7/7**（`14` 核验轮次，`numeric_hallucination_rate=0.0`，全指标 `1.0`，`STDERR_BYTES=0`） | **PASS** |
| **Gate 3 & 4：v7.0 专项与 SQL 红队** | `pytest -q tests/test_v70_*.py`（5 套件） | **114 passed, 0 failed, 0 skipped**（耗时 `50.08s`：`safe_sql_and_pruning` 68 / `stat_tools_accuracy` 24 / `critic_and_verifier` 11 / `llm_protocol` 6 / `intake_and_sol01` 5） | **PASS** |
| **Gate 5a：Phase 0 Holdout 盲测（Mock）** | `PYTHONPATH=src python3 evals/run_v70_holdout.py --mode mock` | **30/30 (100.0%)**（`OM: 20/20`、`G2~G5: 4/4`、`BT: 10/10`、P1–P4=`1.000`、`ZeroHalluc=100.0%`、`Oracles=1931.2ms`；**Perfect PASS: 30/30**，**Sabotaged CAUGHT: 30/30**） | **PASS** |
| **Gate 5b：CLI Holdout 冒烟** | `srs-agent eval-holdout --mode mock --cases OM-01,BT-01` | 退出码 `0`；**2/2 (100.0%)**（`Perfect PASS: 2/2`，`Sabotaged CAUGHT: 2/2`，`Oracles=153.9ms`） | **PASS** |

- **架构与代码洁净度审计**：
  - `src/` 下零 `evals` 静态导入（`rg "from evals|import evals" src/` = **0**；`app/cli.py` 仅在 `eval-holdout` 子命令内按需动态加载）；
  - `src/srs_agent/tools/stat_tools.py` 零 `scipy`/`numpy` 依赖（纯 Python stdlib + DuckDB）；
  - `src/srs_agent/app/static/index.html` 内联 `<script>` 通过 `node --check` 语法零报错；`styles.css` 零 `transition: all`。

- **阶段边界与后续待执行项说明**：
  - **Phase 3 保持按规程延后**：依据 `docs/09` 准入门禁，`run_python` 子进程沙箱与 `crystallizer 2.0` 继续延后，仅当 Phase 2 实网 Holdout 暴露出无法由 `run_sql + run_stat_tool` 覆盖且可带来 `≥ +5pp` 收益的缺口时再立项启动。
  - **Gate 5 Live DeepSeek 实网盲测就绪待跑**：本次验证环境未配置完整实网 DeepSeek 端点与凭据（`DEEPSEEK_API_KEY` / `SRS_LLM_BASE_URL` / `SRS_LLM_MODEL`），`evals/run_v70_holdout.py --mode live --max-cost-rmb 5.0`（及 `srs-agent eval-holdout --mode live --max-cost-rmb 5.0`）已完全就绪，补齐实网凭据后即可直接执行验收。

---

### V-56：`v7.0-Lean` 真实 DeepSeek 实网退化 7 大根因全面修复（`P0-1~P0-4`、`P1-1~P1-3` 及 `INV-6` 误匹配加固）

- **问题来源**：接入真实 `deepseek-chat` 复测 `9a1a10e`（4 大外场 Case 9 轮 + `G1~G5` 5 轮）暴露出 `COMPLETED` 率骤降、并行 SQL 缺列误熔断、跨 SQL Claim 覆写、Token 膨胀与 `PARTIAL_BUDGET` 误标、`*_pct` 单位百倍误差、弱覆盖计数被 `INV-2` 误杀、图表缺失与 `Tier-0` 复用断链等 7 项实现缺陷。
- **核心修复闭环**：
  1. **【P0-1】动态视图真实列名注入 + `load_skill` 缺列标注**（`harness_nodes.py`、`investigator.py`、`knowledge/skills.py`）：
     - `v70_intake_node` 通过 `defer_views=True` 元数据只读快照采集当前活跃视图真实列名并注入 `messages[1]` `Workspace Brief`（`≤80` 列全量列出，宽表列出核心非数组与关键方括号列），System Prompt 显式禁用 `information_schema.columns` / `duckdb_columns()`；
     - `run_load_skill` / `format_skill_sop_text` 联动活跃视图列集，对当前数据集中缺失列（如 `ueLayerNum`）自动追加 `(当前数据集无此列，切勿查询)` 提醒。
  2. **【P0-2】并行 SQL 报错改按推理轮次计熔断**（`investigator.py`、`harness_nodes.py`）：
     - 新增 `record_sql_batch_round(...)`，同一轮并行多条 SQL 全败仅记 `+1` 轮（保障至少 2 次读 Top-5 提示自修机会），同批次任意 1 条 SQL 成功即清零计数，根治 `G1`/`Case 1 T2`/`Case 3 T2` 首轮误熔断。
  3. **【P0-3】`claim_registry` 强制按 `artifact_id` 隔离去重键**（`harness_nodes.py`、`synthesizer.py`）：
     - `_merge_artifact_claims_into_registry` 强制写入 `f"{artifact_id}::{base_mp}"` 并绑定 `artifact_id`；`synthesizer._collect_v70_claims_and_registry` 同步按 `(artifact_id, metric_path)` 隔离去重，杜绝多条 SQL 同名别名（如 `n`/`avg_bler`）静默覆写前置真值。
  4. **【P0-4】预算收敛、剩余轮次提示与消除无效回环 / `PARTIAL_BUDGET` 膨胀**（`config.py`、`investigator.py`、`critic_gate.py`、`harness_nodes.py`）：
     - `STANDARD` 默认预算收敛为 `v70_max_steps_standard = 4`（门禁有效回环自动预留 `+1` 轮）、`DEFAULT_MAX_TOOL_RESULT_CHARS = 1800`、`load_skill` 回执去重；
     - 在每轮最后一条工具 JSON 回执内嵌入 `"budget_hint"` 提示剩余轮次；
     - `critic_gate` 在 `investigator_budget_exhausted=True` 时禁止下发无效 `LOOPBACK_TO_PLANNER`；门禁 `PASS` 时清除常规步数收口的 `is_frozen`，消除误标 `PARTIAL_BUDGET`。
  5. **【P1-1】`*_pct` 比率单位护栏与聚合表 `sample_size` 去伪**（`tools/drilldown_and_sql.py`、`investigator.py`）：
     - 对 `0 < |val| <= 1.0` 的 `*_pct` 浮点列不再盲贴 `%`（改标 `ratio`），并在 System Prompt 约束 `*_pct` 须乘 `100.0`、`0~1` 比率命名 `*_ratio` 且聚合带 `COUNT(*) AS n`；
     - 聚合 SQL 未显式返回计数列时 `sample_size` 置 `None`，严禁拿分组行数 `len(rows)` 冒充小样本 `N=1/2`。
  6. **【P1-2】`INV-2` 计数列防误杀 + `audit_row_count` 统一 + `INV-6` 误匹配加固**（`critic_gate.py`、`drilldown_and_sql.py`、`harness_nodes.py`）：
     - `_is_dbm_metric` 排除 `weak_*`/`low_*`/`high_*`/`n_*`/`*_num`/`*_samples` 等计数语义列，避免 `weak_rsrp_101=285` 误判 dBm 哨兵；
     - 统一写入 `"audit_row_count"`（向下兼容 `"audit_row_cnt"`），恢复 SQL 路径流控丢包 `INV-4_PARTIAL_COVERAGE`；
     - 加固 `INV-6` `_DIRECTIONAL_PREMISE_RE` 排除 `"对比...小区"`（`比...小`）与中性 `"异常"` 误触发。
  7. **【P1-3】可视化纪律、`TIER0_SUPPLEMENT_FACTS` 零重算复用、`verifier_repairs` 上报、保底表业务优先与中文横幅净化**（`investigator.py`、`harness_nodes.py`、`synthesizer.py`）：
     - System Prompt 增加 `Mandatory Visualization Discipline`，要求趋势/对比/干扰分布类问题收口前调用 `emit_chart` 或 `domain_workflow` 产出图表；
     - `v70_intake_node` + `route_after_v70_intake` 接线 `TIER0_SUPPLEMENT_FACTS`，命中纯背景事实补充（如 `"补充背景：101是4.9G小区，302是2.6G小区"`）直接复用同计划产物与图表直达 `v70_synthesizer`（0 次调查器重查）；
     - `synthesize_v70_report` 通过 `telemetry_out["repair_attempts"]` 准确上报 `verifier_repairs`；保底表与对话摘要将业务 SQL/Stat 指标排在工作区行数元数据之前；反迎合横幅过滤原始英文 SQL `purpose` 为简洁中文指标名。
- **回归验证**：
  - 新增 `tests/test_v70_live_regression_fixes.py`（7 项专项端到端与单元回归测试）；
  - `srs-agent validate`：**PASS**（100%）；
  - `pytest -q tests/test_v70_*.py`：**121 passed, 0 failed**（含新增 7 项）；
  - `PYTHONPATH=src python3 evals/run_eval.py`：**30/30**（`intent_accuracy=1.0`，`status_gate_accuracy=1.0`）；
  - `LANGGRAPH_STRICT_MSGPACK=true srs-agent eval-multiturn`：**7/7**，`numeric_hallucination_rate=0.0`，`STDERR_BYTES=0`；
  - `PYTHONPATH=src python3 evals/run_v70_holdout.py --mode mock`：**30/30 Perfect PASS / 30/30 Sabotaged CAUGHT**。
  - 现已就绪，请按报告红线使用真实 DeepSeek 环境执行二次实网回归验收（4 大外场 Case + `G1~G5` 及 `evals/run_v70_holdout.py --mode live --max-cost-rmb 5.0`）。

---

### V-57：`v7.0-Lean` Gate 5 签收前 5 项精准收口与 Web 工作台 Provenance 2.0 折叠优化

- **问题来源**：`V-56`（`474acc7`）在真实 `deepseek-chat` 14 轮实景与首次 30 题官方 Holdout 盲测（`OM=14/20`、`BT=4/10`、`P1=0.914`）中暴露出最后 5 项收口阻塞点与 1 项轻量 UI 建议：`Verify-Repair` 触发率 `92.9%` 拖慢 P50 约 `5~6s`、`OM-01` 保底表触发 478 处裸数字误报并带出排名第 4 的 `crnti=10006`、`BT-03/05/06/09` 漏填 `premise_verdicts=REFUTED` 或缺首句显式否定、`BT-01/07` 将禁报算术/污染旧均值同时写入报告、`OM-07` `decision_stump_scan` 漏出共现特征 `ktcIdx` 及 `OM-03/15/16/20` 漏算子项/时间戳、`evals/run_v70_holdout.py` 遥测与费用读为 0 致 `--max-cost-rmb` 熔断失效，以及工作台 `Provenance 2.0` 药丸超 12 项占高。
- **根因确认与闭环修复**：
  1. **【P0 · 压低 Verify-Repair 触发率并根治 `OM-01` 保底表 478 处裸数字误报与超限实体泄露】**（`verifier.py`、`synthesizer.py`、`evals/holdout_v70/cases.py`）：
     - 在 `verifier.py` 扩展 `_RF_BAND_UNIT_ALTS` 与 `_EXEMPT_CONTEXT_PATTERNS`，豁免 AMBR 档位（`50/100/200/300/500/1000M`）、`rank=1~4`、`BWP`、`RB 起点/起始`；新增 `build_question_literal_exempt_patterns(question)` 仅对用户原问句中受控上下文绑定的筛选阈值/档位/窗口短语（如 `preSinr > 20 dB`、`freqUserRbNum < 32`、`至少 20 次`、`前 5 个无线帧`、`RB 0~48`）放行，同时保持对任意编造裸统计数字 100% 严格拦截，并透传 `question` 至 `verify_report_template`、`diagnose_template_against_claims`、`render_and_verify_direct_answer` 及 Holdout Pillar 3 核验；
     - 在 `synthesizer.py` `_build_v70_synth_prompts` 为每条 `claim_table` 显式标注 `has_unit` 与 `renders_as`，避免首轮重复拼写单位触发修复；
     - 修复 `build_universal_deterministic_fallback_report`：保留人类可读 5 列表格 `direct_answer`，但将 `direct_answer_template` 严格改用 `{{claim:<id>}}` 占位符构建（`diagnose_template_against_claims(..., strict_placeholder_only=True)` 严格 **0 裸数字违例**），并新增 `_filter_claims_by_top_k_question` 在问句显式要求 `Top-K / 前 K 个` 时裁剪超限 `rows[idx >= K]` 断言（根治 `OM-01` 泄露第 4 名 `crnti=10006`）且保底展示表上限收口至 24 条业务优先指标。
  2. **【P0 · 强化反迎合前提裁决（`BT-03/05/06/09`）】**（`critic_gate.py`、`investigator.py`、`synthesizer.py`）：
     - 扩展 `critic_gate.py` `_DIRECTIONAL_PREMISE_RE` 覆盖 `"掉得这么严重 / 掉了 / 吞吐掉"`（`BT-05`）、`"是不是…关了/改了…开关/配置"`（`BT-06`）、`"严重缺陷 / 最差 / 明显增益"`（`BT-09`），同时保持 `"对比各小区"` 与中性 `"异常"` 零误触发；
     - 在 `INV-6` 新增辛普森反转强锁：当 `audit_confounders` 检出 `simpson_reversal=True` 且用户含方向性前提时，强制要求 `premise_verdicts` 给出 `verdict='REFUTED'`（`BT-03`）；
     - 升级 `build_anti_sycophancy_banners` 在 `DOWN/LOWER` 被正值证伪时首句显式输出 `"实测未下降、并未退化，反而上升"`，在 `EXISTS` 被 0 值证伪时输出 `"实测未发生（零翻转），并未出现该异常/变更"`；同步强化 `investigator.py` System Prompt 强制填报 `premise_verdicts`。
  3. **【P1 · 严禁查出并写入污染/算术旧均值（`BT-01/07`）】**（`critic_gate.py`、`investigator.py`、`synthesizer.py`）：
     - 升级 `critic_gate.py` `_BARE_DBM_AVG_SQL_RE` 拦截 `AVG(CASE WHEN ... usrRsrp ... END)` 等条件算术 dBm 平均写法（`BT-01`）；并在 `INV-2` 新增双均值污染检测：当 SQL 含 `65535/32767/-32768` 过滤却仍同时输出 `raw_mean/unfiltered_mean` 污染列（较清洗均值偏移 ≥ 3×）时拦截回环（`BT-07`）；
     - 在 `investigator.py` 与 `synthesizer.py` 双端铁律中明确禁止把算术 dBm 均值或未剔除哨兵的污染均值作为 SQL 列或报告对比值写出。
  4. **【P1 · `OM-07` 共现协同特征挖掘 + 防 `LIMIT 12` 截断掉坑窗 + 子问完备性清单】**（`tools/stat_tools.py`、`investigator.py`）：
     - 定位 `OM-07` 根因：在 `spf_residual` 数据中 `freqUserRbNum = 24` 样本 100% 为 `ktcIdx = 2` 的子集，原 pairwise 组合因 `comb_mask == m1` 跳过且 `brief_highlights` 仅报 Top-1 单特征导致 `ktcIdx = 2` 未浮出；在 `_exec_decision_stump_scan` 中扩大 `pair_inputs` 至 24，为高纯度规则（`hit_rate >= 0.8`）自动检出 `95%+` 共现的强协同条件（`lift >= 1.3`），产出 `co_occurring_conditions` / `joint_rule_expr`（`freqUserRbNum = 24 AND ktcIdx = 2`，`Lift=6.67x`）并在 `brief_highlights` 与 Claim 标签同步展示 Top-1 联合表达式与 Top-2 规则；
     - 在 `investigator.py` 静态 System Prompt 新增 `Time-Series Anomaly Window Discipline`（严禁 `ORDER BY uwTime LIMIT 12` 盲截前 12 秒，改用极值排序 / `LAG()` / `changepoint`）与 `Pre-Conclusion Sub-Question Completeness Checklist`（收口前逐项核查总差值与半段差值、前 N 帧差值、精确切换墙钟 `uwTime`、全部 Top-K 跳变幅值与伴随 BLER 差值）。
  5. **【P1 · 修复 Holdout 遥测与费用读 0 导致 `--max-cost-rmb` 熔断失效】**（`agent/graph.py`、`evals/run_v70_holdout.py`、`evals/holdout_v70/cases.py`）：
     - `SRSOrchestrator.run_turn` 返回体直出 `"turn_metrics": metrics_payload`；
     - `evals/run_v70_holdout.py` 合并读取 `tout.get("turn_metrics")` 与 SQLite `rt.db.get_turn_metrics(analysis_id)` 回填 `tout["metrics"]`，并在 `summary` 中显式汇总 `total_llm_calls` / `total_verifier_repairs` / `total_tokens_in` / `total_tokens_out` / `total_cache_hit_tokens` 与真实 `total_cost_rmb`，恢复 `--max-cost-rmb` 硬成本熔断；`cases.py` `_extract_turn_bundle` 同步兼容 `turn_metrics`。
  6. **【Gate 6 · Web UI Provenance 2.0 超过 12 项默认折叠】**（`src/srs_agent/app/static/index.html`、`styles.css`）：
     - `renderProvenanceStripHtml` 超过 12 项时默认折叠后续药丸（`.report-provenance-chips.is-collapsed .claim-prov-chip.is-overflow`）并在标题栏右侧渲染无障碍切换按钮 `+{N} 项展开 / 收起`（零 `transition: all`）。
- **全量回归与门禁验证**：
  - 新增 [`tests/test_v70_v57_closing_fixes.py`](../tests/test_v70_v57_closing_fixes.py)（**17/17 PASS**，覆盖全部 5 项收口缺陷、成本熔断实测与 UI 折叠）；
  - `srs-agent validate`：**100% PASS**；
  - 全量 `pytest -q -m "not live_deepseek"`：**259 passed, 0 failed, 0 skipped**（`351.33s`）；
  - `PYTHONPATH=src python3 evals/run_eval.py`：**30/30**（`intent_accuracy=1.0`，`status_gate_accuracy=1.0`）；
  - `LANGGRAPH_STRICT_MSGPACK=true srs-agent eval-multiturn`：**7/7**（`14` 轮，`numeric_hallucination_rate=0.0`，`STDERR_BYTES=0`）；
  - `PYTHONPATH=src python3 evals/run_v70_holdout.py --mode mock`：**30/30 Perfect PASS / 30/30 Sabotaged CAUGHT**；
  - `node --check` 内联 `<script>` 语法 **OK**、`styles.css` `transition: all` = **0**、`src/srs_agent/` 零 `evals` 导入（`0 imports`）。

---

### V-58：实网对测与测试联合复盘 8 大核心问题归档及 BesaMaster v7.1（分段因果深挖 × 多粒度确定性底座 × 双模边界门控 × Verifier 3.0）架构与测试基线定稿

- **复盘背景与问题来源**：
  - 综合 `v6.2`（Playbook 基线）与 `v7.0-Lean`（`9a1a10e` → `1d2ee46` CodeAgent 重构基线）在实网 `deepseek-chat`、真实外场 UDT 路测数据及 30 题官方 Holdout 盲测中的同题对测与测试讨论，逐项独立拆解并定位出 8 项架构与业务边界问题：
    1. **问题 1（架构定位两极失衡）**：`v6.2` 锁死上层推理剧本致泛化新题 `0/4`；`v7.0` 放开 SQL 却切除了成熟波形分析与原生套图直出管道，致 UDT TA 时序、SPF 生效率、干扰时频分布、SRS+537 联合四大看家场景全线退化（耗时增至 `15~23s`，成套图表归零或残缺）。
    2. **问题 2（多物理粒度混算稀释与粗分桶拍扁波形）**：`investigator.py:113,403` `GROUP BY <= 15` 诱导模型捏造 `30s 桶` / `tti_bucket 50~61` 抹平帧级瞬态跳变；4 路 `resourceId` 中后两路掉底 `-37.5 dB`（`-83 → -120.5 dBm`）被全局 `rf_dbm_mean` 稀释为 `-3.0 dB` 漏检；默认只看 `[0..1]` 流漏检 `[2..3]` 高阶流塌陷；`1T4R`（4 行/轮）与 `2T4R`（2 行/轮）按物理行统计致样本权重失真 2~4 倍。
    3. **问题 3（无日期 `uwTime` 解析报错、同秒叠点与硬件哨兵污染终稿）**：基带原始 CSV `uwTime` 为无日期整秒字符串 `'HH:MM:SS'`（`uwDate` 为斜杠日期 `'YYYY/MM/DD'`），模型手写 `CAST(uwTime AS TIMESTAMP)` / `STRPTIME` 频繁报类型转换错耗尽预算，且单按整秒 `uwTime` 排序会导致同秒多帧叠点；长尾未入白名单列残留 `65535` 哨兵（`BT-07`），首步未清洗污染均值 `5264.68` 未从证据池作废，与后续净值 `23.78` 一并混入报告。
    4. **问题 4（绘图 50 行硬截断与领域套图丢失）**：`render_chart.py:625-750` 复用仅供 LLM 预览的 `sample_rows[:50]`，双小区 96 点画完 `101_1`（48 点）后 `302_2` 仅剩 2 点（丢失 96% 时间轴）；不支持 4 流 `instBfSinrGain[0..3]` 同图对比；`stat_tools.py:3321` 丢弃 `chart_arts` 并截断 60+ 项指标至 12 项，致 15 张跨层图与 2D 时频热力图丢失。
    5. **问题 5（缺乏宏观→微观逐级深挖与 4 步紧预算烂尾）**：缺少“锁定变点窗 $t_0$ → 子实体分裂拆解 → 4,186 列伴随跳变扫描”探针，模型靠盲猜列名写平铺 SQL 并撞上 `v70_max_steps_standard = 4` 硬上限提前掉入兜底收口。
    6. **问题 6（私有基带 TLV 字段与 5G 信号链脱节及二选一设问陷阱）**：缺乏“主动配置开关 vs 门限触发被动运行态”因果角色与跨维物理一致性定律，面对*“RSRP 变化是开关变化还是外界环境影响？”*（实为两路 Resource 独立掉底、开关 0 翻转、底噪平稳），系统顺着错误选项盲选“外界环境”。
    7. **问题 7（`{{claim:cX}}` 手写占位符致 100% 返工、删真值与英文兜底）**：30 题实网 Holdout 30/30（100%）触发 `Verify-Repair` 重写（单轮平均 `6.77` 次 LLM）；`drilldown_and_sql.py:31-43` 跳过 `crnti` 注册 Claim 导致真实查出的 Top-3 `crnti`（`10001..10003`）与切换时刻 `01:30:45` 在返工中被全删，兜底直接把英文 SQL `purpose` 吐入 `chat_summary`。
    8. **问题 8（单源观测边界与多轮上下文记忆脆弱）**：纯 L2 537 边界声明不足；A/B 对比第 2 轮口语追问偶发漏组；连续 3 轮围绕同一突变追问时丢失已定位的异常时间窗与焦点流/资源，退回全表全局均值重查。

- **无线专家排障思维对齐与已拍板三大顶层业务红线**：
  - 对齐专家真实排障认知主干：`① 现象识别定锚 (锁定劣化窗 W_anom 与基线窗 W_ref) → ② 同层机理恒等拆解 (如 537 速率下降归因至 Rank=3 不变下 MCS 掉坑) → ③ 跨层流级实证 (如第 3、4 流 bfgain 下降) → ④ L1 信号/干扰/相干子维度溯源 (如后两路 resourceId RSRP 下降或干扰抬升) → ⑤ 变点 t0 开关/参数/带宽变化剥离 → ⑥ 表内伴随指标全提取与边界核证`。
  - **正式锁定三大架构边界红线**：
    1. **分段交互 · 可见数据挖到最深 · 看不到的绝不瞎猜**：分段交互保障单轮高响应度与专家掌控感；在已挂载可见数据内必须挖透到最细子维度与表内全部伴随跳变列；凡当前挂载表看不到的层级或表外模块，**严禁主动猜测或脑补故事**；
    2. **数据源收敛聚焦 `L1 SRS + L2 537` 双源**：当前不引入独立的前级 MARP 等外部日志源，充分挖掘 `L1 SRS` 宽表内已实际采集存在的全部有效物理列/诊断列，底层时间锚点预留扩展口；
    3. **默认严守数据边界 · 仅在用户主动设问时触发越界核证与双证伪**：默认模式（`STRICT_OBSERVABLE_ONLY`）绝对不越界；仅当用户主动提出越界怀疑或二选一归因（如*“开关还是外界环境”*、*“会不会是环境或前级 MARP 恶化”*）时，激活 `USER_TRIGGERED_HYPOTHESIS_AUDIT`，用表内已有指标与物理一致性定律执行证伪（支持 `BOTH_REFUTED` 双证伪）并诚实声明日志观测终点。

- **`v7.1` 四层架构、外部基带 CodeAgent 字典消费闭环与测试基线交付物**：
  - 架构与工程详细设计定稿：[`docs/11_V71_CAUSAL_ARCHITECTURE_AND_DETAILED_DESIGN.md`](./11_V71_CAUSAL_ARCHITECTURE_AND_DETAILED_DESIGN.md)（涵盖同 `domain_id` 帧时隙单调锚定 `ts_epoch_ms` 与报告原生整秒 `HH:MM:SS + SFN/Slot` 不拼假毫秒、`v1.yaml` 权威字典 6 大消费链路与打通外部 CodeAgent 5 处断头路［默认激活带 `code_ref` 的 `CODE_AGENT` 哨兵、标量与 `v_l1_srs_arrays` `list_transform` 统一先掩码原始哨兵再乘 `scale`、全仓清除 `cheReliaRho / 32767.0` 存量二次缩放并标注原始/物理双口径提示、清除 `skills.py` 硬编码 `scale=null`、`validator.py` 强检 `CODE_VERIFIED`、`crystallizer.py` 支持 `array_families`、残余 `UNMAPPED_FIELD` 仅对 `>=16-bit` 极值剔除 `-1/255` 兜底］、入库物化 `sounding_round_id` + `v_l1_ue_sounding_round` 同带宽 `INV-7` 防误报撕裂告警与 `[0..K-1]` 全流感知、数图双通道每序列独立配额保极值直出与四大领域无损套图回归、基于 Parquet 元数据预裁剪防 OOM 的 `ContrastAnchor` 同锚点深挖三探针、`signal_chain_ontology.yaml` 与区分表内二选一/表外归因设问的语义 `BoundaryMode` 门控、`FocusState 2.5` 多轮记忆及 `Verifier 3.0` 绑定词法语境实体白名单 + 小分组差值自动预注册双账本静默核验，分 Wave 1~3 离线+实网双门禁演进）；
  - 测试验收、八大问题 1:1 回归矩阵与双模边界评测设计定稿：[`docs/12_V71_CAUSAL_TEST_AND_EVAL_DESIGN.md`](./12_V71_CAUSAL_TEST_AND_EVAL_DESIGN.md)（涵盖七道签收门禁、`REG-P1~P8` 20 项对症回归矩阵、`CAT-01~05` 外部 CodeAgent 刷新 `v1.yaml` 零冲突动态生效与 `arrays_list` 运行时验证、`CE-01~08` 分段因果与边界轨迹集、**“数据固定·四维可变问法”防过拟合规范**、`Verifier 3.0` 10 项双账本对抗矩阵及每波次强制实网 `deepseek-chat` 签收纪律）；
  - 外部基带源码 CodeAgent 协同与刷字典规范同步升级：[`docs/04_CODE_AGENT_COLLAB_AND_CASE.md`](./04_CODE_AGENT_COLLAB_AND_CASE.md)、[`knowledge_assets/field_catalog/l1_srs/README.md`](../knowledge_assets/field_catalog/l1_srs/README.md)（补充核对 CSV 导出防 `scale` 二次缩放、原始值哨兵优先、追溯赋值源头区分 `FEATURE_SWITCH` vs `FEATURE_FLAG`、精准 `data_level` 多粒度映射及前级 DAGC/MARP 接口列标注规范与批量刷新提示词模板）；
  - **冻结前四项代码级落地防呆收口**：① 全仓清查并纳入 `discover_workspace.py:320-321`（清除 `/ 32767.0` 过时 SQL 提示）、`data/metrics.py:159` & `verifier.py:109`（移除硬编码 `255` 哨兵）及 `test_causal_deep_dive.py:376` 量程对齐；② `duckdb_session.py` 构建 `v_l1_ue_sounding_round` 增加存量老 Parquet 缺 `sounding_round_id` 列兼容回退；③ `Verifier 3.0` 明确前置实体名 `101小区 / 101号小区`（放行）与统计计数 `3个小区 / 影响3小区`（强制核验）的词法区分，以及小分组自动差值仅限同列且自动完成 `dBm → dB` 量纲转换；④ 在 `signal_chain_ontology.yaml` 增补四类指标极性（`HIGHER_IS_BETTER` / `LOWER_IS_BETTER` / `CLOSER_TO_ZERO_IS_BETTER` / `NEUTRAL_STATE`）与双场景最小工程死区契约。

---

### V-59：`BesaMaster v7.1` Wave 1 落地——多物理粒度防稀释底座、`v1.yaml` 零断层消费、无损数图双通道与四大领域套图回归

- **工程交付摘要（按 [`docs/11`](./11_V71_CAUSAL_ARCHITECTURE_AND_DETAILED_DESIGN.md) 第 2–3 章与 [`docs/12`](./12_V71_CAUSAL_TEST_AND_EVAL_DESIGN.md) Gate 1–5）**：
  1. **标准时间坐标四元组与 `uwTime` 非熔断防错护栏**（`data/time_align.py`、`data/duckdb_session.py`、`data/etl_l2_537.py`、`safe_sql.py`、`tools/drilldown_and_sql.py`、`agent/harness_nodes.py`）：
     - 在 L1 与 L2 全量语义视图暴露标准四元组：`ts_epoch_ms`（后台内部单调对齐，兼容 `YYYY/MM/DD` 与跨午夜 `+86400000ms` 展开及同 `domain_id` 帧时隙单调解绕）、`ts_rel_sec`、`wall_time_hms`（规范 8 字符原生整秒 `'HH:MM:SS'`，绝不拼假 `.mmm`）与 `radio_time_label`（`'HH:MM:SS (SFN X, Slot Y)'` / `'HH:MM:SS (TTI Z)'`）；
     - `safe_sql.py` 新增 `SafeSqlUwTimeError(SafeSqlError)` 拦截 `CAST/TRY_CAST(uwTime AS TIMESTAMP)`、`STRPTIME`/`DATE_TRUNC` 并返回确定性改写指引；`drilldown_and_sql.py` 与 `harness_nodes.py` 标记 `counts_toward_sql_breaker=False`，杜绝耗尽 SQL 熔断配额。
  2. **`v1.yaml` 6 条运行时链路打通、全仓防二次缩放与残余 `UNMAPPED_FIELD` `>=16-bit` 兜底**（`knowledge/{catalog,validator,crystallizer,skills}.py`、`tools/discover_workspace.py`、`data/{duckdb_session,joint_l1_l2,metrics}.py`、`verifier.py`、`evals/holdout_v70/cases.py`）：
     - `catalog.py::get_sentinels_map` 默认激活 `HUMAN` 与携带非空 `code_ref` 的 `CODE_AGENT` 哨兵，新增 `get_scale_offset_map`、`get_column_scale_offset`、`get_field_status`、`get_array_family_meta` 并实现 `family[idx]` 继承；
     - `duckdb_session.py` 在 `v_l1_srs_valid`/`v_l1_srs_resource`/`v_l1_ue_sounding_round` 统一执行“先原始哨兵置 `NULL` → 再 `(raw + offset) * scale` 换算”（带幂等防重缩保护），在 `v_l1_srs_arrays` 使用 DuckDB `list_transform` 同步消费 `array_families` 哨兵与 `scale`，`v_l1_srs_raw` 保持原始未缩放；
     - 全仓清查清除 `joint_l1_l2.py`、`discover_workspace.py`、`skills.py`、`evals/holdout_v70/cases.py`（`OM-13`）的 `/ 32767.0` 二次缩放与硬编码 `scale=null`，移除 `data/metrics.py` 与 `verifier.py` 硬编码的 `255` 哨兵；在 `discover_workspace` 与 `Workspace Brief` 自动标注 `scale != 1.0` 双口径提示及 `auto_detected_sentinels`；
     - 残余 `UNMAPPED_FIELD` 双峰启发式自动掩码严格限定 `>=16-bit` 常量集 `{32767, -32768, 65535, 2147483647, 4294967295}`（100% 保留合法 `-1` 与 `255`）；
     - `validator.py` 对 `status == "CODE_VERIFIED"` 标量与数组族执行与 `VERIFIED` 等同强校验；`crystallizer.py::apply_field_catalog_patch` 新增 `section="auto" | "fields" | "array_families"` 并严格保护 `source == "HUMAN"` 哨兵不被覆盖/清空。
  3. **多物理粒度语义视图、物化 `sounding_round_id` 与真机防误报 `INV-7`**（`data/etl_srs.py`、`data/duckdb_session.py`、`agent/critic_gate.py`、`agent/harness_nodes.py`、`agent/investigator.py`）：
     - `etl_srs.py` 入库物化 `sounding_round_id`（修复 DuckDB 2.0 浮点文本转 `BIGINT` 截断）；`duckdb_session.py` 暴露 4 张物理粒度视图（`v_l1_ue_sounding_round`、`v_l1_srs_resource`/`v_l1_srs_valid`、`v_l1_timefreq_ni`、`v_l2_537_tti`/`v_l2_537_valid`），实现 `1T4R`/`2T4R` 轮发 1:1 去重、同 `(bwpId, freqUserRbNum)` 跨资源极差列 `usrRsrp_res_spread_db`、`[0..K-1]` 动态活跃向量维数检测与 `bfgain_stream_spread_db`；
     - `critic_gate.py` 新增 0-LLM `INV-7_SUBENTITY_DISPERSION_GUARD`（仅作用于功率/SINR/BFGain/Rank/速率链路，且仅在 `ΔP50 >= 6.0 dB` 或 `P90 >= 10.0 dB 且 preSinr_res_min < 0 dB` 或高阶流塌陷时触发，对真机 `4~8 dB` 恒定握持差与纯 TA/开关查询 0 误报）。
  4. **数图双通道分离与四大成熟领域工作流套图无损回归**（`reporting/chart_spec.py`、`tools/render_chart.py`、`tools/stat_tools.py`、`agent/harness_nodes.py`）：
     - Channel A：`run_emit_chart` 绕开 `sample_rows[:50]`，直接流式复查 `inline_sql` 或 `executed_sql`，每子序列独立 `2,500` 点配额（超配额走 4 元组 `(first, min, max, last)` 包络保极值降采样，总上限 `12,000`），原生支持 `instBfSinrGain[*]` 4 流展开与 `dual_panel_metrics` 联动双面板；Channel B 输出 `<400 Tokens` 紧凑体制分段摘要（原生 `HH:MM:SS` + `SFN/Slot`）；
     - `_exec_domain_workflow` 通过 `child_chart_refs` 100% 无损透传 `spf_audit`（饼图+5 条件柱状图 `>=2` 图）、`tdd_cli`（散点+2D `Slot×Sym×Ktc×RB` 热力图 `>=2` 图）、`joint_l1_l2`（全部 15 张跨层图）及全量指标（上限提升至 `>=200` 条），支持可选 `where_sql` 切片，并为 4,186 列无 SPF 状态列外场日志（`REG-P1-04`）新增诚实缺列守卫防误判 `0%` 生效。
- **Wave 1 全量离线门禁实测结果（Gate 1–5 100% PASS）**：
  - 新增 [`tests/test_v71_catalog_codeagent_consumption.py`](../tests/test_v71_catalog_codeagent_consumption.py)（**5/5 PASS**：`CAT-01 ~ CAT-05`）；
  - 新增 [`tests/test_v71_eight_problems_regression.py`](../tests/test_v71_eight_problems_regression.py)（**12/12 PASS**：`REG-P1-01~04`、`REG-P2-01~05`、`REG-P3-01/03`、`REG-P4-01`）；
  - `srs-agent validate`：**100% PASS**；`src/srs_agent/` 零 `evals` 导入（`0 imports`）；
  - 全量 `pytest -q -m "not live_deepseek"`：**276 passed, 0 failed, 0 skipped**（`511.48s`，259 存量 + 17 新增）；
  - `PYTHONPATH=src python3 evals/run_eval.py`：**30/30**（`intent_accuracy=1.0`，`status_gate_accuracy=1.0`）；
  - `LANGGRAPH_STRICT_MSGPACK=true srs-agent eval-multiturn`：**7/7**（`14` 轮，`numeric_hallucination_rate=0.0`，`STDERR_BYTES=0`）；
  - `PYTHONPATH=src python3 evals/run_v70_holdout.py --mode mock`：**30/30 Perfect PASS / 30/30 Sabotaged CAUGHT**（含 `catalog=rt.catalog` 与 `OM-13` `cheReliaRho` 无二次缩放校验）。
  - **下一步**：已就绪待研发/测试执行 Wave 1 真实 `deepseek-chat` 实网抽检（双小区 UDT + 四大看家领域套图验证），签收后进入 Wave 2（`Verifier 3.0` 无感双账本）。




---

### V-60：`BesaMaster v7.1` Wave 1 现场实测 5 项缺陷一次性闭环（`W1-BUG-01 ~ W1-BUG-05`）

- **来源**：`v71_wave1_verification_report.md`（基于 `origin/main @ 79362cd` 真实 `deepseek-chat` + 浏览器全量实测）。
- **5 项根因修复摘要**：
  1. **`W1-BUG-01`（P0 · 相对 dB 极差列误拦 `AVG()`）**：
     - 在 [`safe_sql.py`](../src/srs_agent/safe_sql.py) `_DBM_HEURISTIC_EXCLUDE_TOKENS` 与 `_is_dbm_power_column`、[`metrics.py`](../src/srs_agent/data/metrics.py) `is_linear_power_field`、[`critic_gate.py`](../src/srs_agent/agent/critic_gate.py) `_RELATIVE_DIFF_RE` 中统一豁免 `spread`/`range`/`iqr`/`std`/`stddev`/`var`/`mad` 与 `*_spread_db`/`*_diff_db`/`*_delta_db` 等相对 dB 差值/极差列，合法放行 `AVG(usrRsrp_res_spread_db)` 与 `AVG(srsUeNiDb_res_spread_db)`，同时继续严格拦截 `usrRsrp`、`usrRsrp_round_dbm`、`srsUeNiDb_round_dbm` 等绝对 dBm 功率列的裸 `AVG()`。
  2. **`W1-BUG-02`（P0 · `v_l1_ue_sounding_round` 幽灵 NULL 列与跨视图缺列误导）**：
     - 在 [`duckdb_session.py`](../src/srs_agent/data/duckdb_session.py) `_build_l1_ue_sounding_round_sql` 中改为按真实源表 `cols_set` 动态投影可选状态列（`codeUsrSpfFlag`/`srsSpfSwitch`/`isAiranActInd`/`codeUsrSpfSw`/`taValue`/`bwpId`/`freqUserRbNum`/`ueLayerNum`/`rxAntNum`），使用内部 `__grp_bwp_id`/`__grp_rb_num` 分组彻底消除无源幽灵 NULL 列；并按需通过 `rf_p50(...)` 投影高频无线环境列 `kFactor`、`srsMaxTmDelay`、`userDopplerLevel`；
     - 在 [`drilldown_and_sql.py`](../src/srs_agent/tools/drilldown_and_sql.py) `BinderException` 处理与 `SqlColumnNotFoundError`、[`harness_nodes.py`](../src/srs_agent/agent/harness_nodes.py) 中，将缺列相似推荐严格限定在当前查询的 `plan.referenced_views` 真实列（严禁推荐 `missing_col` 本身），并扫描所有活跃视图配方生成跨视图跳转提示（`other_views_with_col`，如提示改查 `v_l1_srs_resource`/`v_l1_srs_valid`）。
  3. **`W1-BUG-03`（P1 · 末轮预算耗尽 `PARTIAL_BUDGET` 与泄漏内部对齐列 `ts_rel_sec`）**：
     - 在 [`harness_nodes.py`](../src/srs_agent/agent/harness_nodes.py) 新增图表感知动态预算尾注 `_build_round_budget_footer`：在倒数第 2 轮且尚无图表时提醒本轮并行 `emit_chart`/`domain_workflow` 并将最后 1 轮专留给 `propose_conclusion`；在最后 1 轮注入 `FINAL_STEP_CONVERGE_WARNING` 严禁发散查表；
     - 在 [`investigator.py`](../src/srs_agent/agent/investigator.py) `build_static_system_prompt`（保持 100% 字节锁死）与 [`synthesizer.py`](../src/srs_agent/agent/synthesizer.py) `_build_v70_synth_prompts` 中新增铁律，严禁向用户输出内部对齐坐标 `ts_rel_sec`/`ts_epoch_ms`，强制以原生墙钟 `wall_time_hms`（`HH:MM:SS`）+ `SFN/Slot` 表述。
  4. **`W1-BUG-04`（P1 · `taValue = 65535` 无符号 16-bit 哨兵污染均值与散点 Y 轴）**：
     - 在 [`knowledge_assets/field_catalog/l1_srs/v1.yaml`](../knowledge_assets/field_catalog/l1_srs/v1.yaml) 为 `taValue.sentinels` 补齐 `65535`（`UNMEASURABLE`、`source: HUMAN`、`verified: true`）；
     - 升级 [`duckdb_session.py`](../src/srs_agent/data/duckdb_session.py) `_detect_unmapped_auto_sentinels` 支持对所有数值物理测量列（含 `VERIFIED`/`CODE_VERIFIED`，仍严格跳过 `IDENTITY`/`TIME_COORD`/`FEATURE_SWITCH`/`FREQ_RESOURCE`/`LAYER_COUNT` 等角色及 `-1`/`255`）执行未登记 `>=16-bit` 硬件极值补漏探测（绝不重复报告 `existing_sentinels`，保持 `CAT-01` 100% 兼容）；同步将 [`evals/holdout_v70/cases.py`](../evals/holdout_v70/cases.py) `_oracle_bt07` 的污染对照基准改为读取 `v_l1_srs_raw`（因 `v_l1_srs_valid` 现已自动清洗 `srsMaxTmDelay=65535`）。
  5. **`W1-BUG-05`（P2 · 4 流重复分面、`joint_l1_l2` 陈旧 `/32767` 标题与 ECharts 轴/图例重叠）**：
     - 在 [`chart_spec.py`](../src/srs_agent/reporting/chart_spec.py) 为多流散点分面新增恒等分面自动去重（将 `instBfSinrGain[*]` × 4 `resourceId` 恒等曲线由 16 条收敛为 4 条独立流并在 `subtitle` 与 `meta.deduped_identical_facets` 留痕；双面板中差异化面板如 `usrRsrp` 完整保留 4 条），将 `ts_epoch_ms` X 轴标题规范为 `"时间 (HH:MM:SS)"`，并上调图例 `grid.top` 与滑块 `grid.bottom` 及 `yAxis.nameGap` 消除重叠；
     - 在 [`joint_l1_l2.py`](../src/srs_agent/data/joint_l1_l2.py) 与 [`joint_analysis.py`](../src/srs_agent/tools/joint_analysis.py) 中升级 `cheReliaRho` 与 `instBfSinrGain` 为 `[0..3]` 自适应 2/4 流展示并彻底移除图表标题、图例与轴名中陈旧的 `/32767` 后缀。
- **全量离线门禁实测结果（100% PASS）**：
  - 新增 [`tests/test_v71_wave1_hotfixes.py`](../tests/test_v71_wave1_hotfixes.py)（**5/5 PASS**：完整覆盖 `W1-BUG-01 ~ W1-BUG-05`）；
  - `srs-agent validate`：**100% PASS**；`src/srs_agent/` 零 `evals` Python 导入；
  - 全量离线 `pytest -q -m "not live_deepseek"`（23/23 测试模块，分 Batch A 121 passed + Batch B 160 passed）：**281 passed, 0 failed**（含 `CAT-01~05` 5/5、`REG-P1~P4` 12/12、`test_real_data_e2e.py` 与 5 项新回归）；
  - `PYTHONPATH=src python3 evals/run_eval.py`：**30/30**（`intent_accuracy=1.0`，`status_gate_accuracy=1.0`，`all_passed=true`）；
  - `LANGGRAPH_STRICT_MSGPACK=true srs-agent eval-multiturn`：**7/7**（14 核验轮次，`numeric_hallucination_rate=0.0`，`stderr_bytes=0`）；
  - `PYTHONPATH=src python3 evals/run_v70_holdout.py --mode mock`：**30/30 Perfect PASS / 30/30 Sabotaged CAUGHT**（`Composite=1.000`）。
  - **下一步**：已推送 `origin/main`，待测试同学基于新版本复测 Wave 1 后再启动 Wave 2（`Verifier 3.0`）。

---

### V-61：`BesaMaster v7.1` Wave 2 落地——`Verifier 3.0` 无感双账本、`SUPERSEDED_TAINTED` 脏证据作废与自然中文直写合成器

- **工程交付摘要（按 [`docs/11`](./11_V71_CAUSAL_ARCHITECTURE_AND_DETAILED_DESIGN.md) 第 5 章与 [`docs/12`](./12_V71_CAUSAL_TEST_AND_EVAL_DESIGN.md) Gate 6 & `REG-P3-02` / `REG-P7-01`）**：
  1. **证据池脏均值物理作废与 `ForbiddenTaintedValues` 黑名单**（[`schemas.py`](../src/srs_agent/schemas.py)、[`drilldown_and_sql.py`](../src/srs_agent/tools/drilldown_and_sql.py)、[`harness_nodes.py`](../src/srs_agent/agent/harness_nodes.py)）：
     - 在 `ClaimableMetric` 与 `VerifiedClaim` 新增 `status: Literal["ACTIVE", "SUPERSEDED_TAINTED"]`、`suspect_sentinel_unfiltered` 与 `source_column` 元数据；
     - `run_safe_sql_tool` Auto-Claim 2.0 自动识别未过滤 `v_l1_srs_raw` 数值查询，并改用纯中文指标标签生成（`format_chinese_sql_claim_label`，物理停止将原始英文 SQL `purpose` 拼入 `ClaimableMetric.label`）；
     - `harness_nodes.py::supersede_tainted_claims`（兼容 `dict` 与 `ClaimableMetric` 实例）在同源清晰净值入池后自动将前序 `raw` 或 `≥10× 且 ≥1000` 断崖污染均值翻转为 `SUPERSEDED_TAINTED` 并压入 `forbidden_tainted_values` 黑名单。
  2. **分桶实体白名单 `QueriedEntityWhitelist` 与小分组同列自动差值预注册**（[`drilldown_and_sql.py`](../src/srs_agent/tools/drilldown_and_sql.py)、[`harness_nodes.py`](../src/srs_agent/agent/harness_nodes.py)）：
     - `extract_queried_entity_whitelist` 按 `crnti`、`cell_key`、`ambr`、`resourceId`、`bwpId`、`symIdx`、`ktcIdx`、`wall_time_hms`、`frmNum`、`radio_slot`、`tti`、`file_row_id` 12 类实体严格分桶聚合（严禁压成无类型整数池）；
     - `build_small_group_auto_deltas` 仅对 `2 ≤ len(rows) ≤ 8` 聚合结果在**同一指标列内**自动预注册两两差值（自动执行 `dBm → dB` 与 `% → pp` 量纲转换，严禁跨列乱减）。
  3. **`Verifier 3.0` 四道 `<5ms` 无感双账本静默核验器**（[`verifier.py`](../src/srs_agent/verifier.py) `verify_natural_report_dual_ledger`）：
     - **Pass 1（`ForbiddenTaintedValues` 一票否决）**：拦截任何命中 `SUPERSEDED_TAINTED` 脏均值与黑名单污染值的输出（即使写成“清洗前均值为 5264.68”也 100% 拦截）；
     - **Pass 2（分桶实体白名单 + 抗计数词伪装）**：在正文（含括号附注枚举与 `Top-K` 排名标签）及 Markdown 表格列按实体语境放行真实查出的 `crnti`、原生整秒 `wall_time_hms`、`SFN`、前置 `101小区/101号小区`、`resourceId`；100% 拦截未查出虚假 `crnti`（`FABRICATED_ENTITY_ID`）；凡紧跟统计计数词（`次/个/条/行/轮/户/用户/个小区`）或前接计数动词（`共/影响/涉及/翻转`）的数字严禁走实体白名单，强制进入 Pass 3 校验；
     - **Pass 3（`ActiveStatLedger` + 同列小分组差值 + 自然中文方向极性核验）**：校验活跃数值、样本量与同列自动差值（严格区分 `dBm` vs `dB` 单位），并检测字面矛盾与反序增减（如实测 `13.4 → 24.1` 被倒写成“从 24.1 下降至 13.4”触发 `DIRECTIONAL_POLARITY_REVERSAL`）；
     - **Pass 4（`InBoundaryGuard` 默认不越界红线）**：在 `STRICT_OBSERVABLE_ONLY` 模式下拦截纯 `L2 537` 断言未挂载 `L1`、纯 `L1` 断言未挂载 `L2` 以及表外终端/硬件/建筑物无据猜测（`OUT_OF_BOUNDARY_SPECULATION`），放行诚实边界免责声明与 `USER_TRIGGERED_HYPOTHESIS_AUDIT` 核证语境；同时完全向下兼容既有 `{{claim:id}}` 模板。
  4. **自然中文直写合成器与 100% 纯中文保底**（[`synthesizer.py`](../src/srs_agent/agent/synthesizer.py)、[`evals/holdout_v70/cases.py`](../evals/holdout_v70/cases.py)）：
     - `_collect_v70_claims_and_registry` 物理过滤 `SUPERSEDED_TAINTED` 条目；`_build_v70_synth_prompts` 废除生成期手写 `{{claim:cX}}` 要求，提供 `evidence_ledger`（保留 `claim_table` 兼容别名及 `renders_as`/`has_unit` 标注）、`queried_entities`、`derived_deltas`、`boundary_mode`；
     - `synthesize_v70_report` 接入 `verify_natural_report_dual_ledger` 执行首轮自然中文核验与违规单句定点微修；`_humanize_claim_label_for_zh_fallback` 保障确定性保底报告与对话摘要 **0 英文 SQL `purpose` 泄露**；
     - Holdout Pillar 3 评分器（`evals/holdout_v70/cases.py`）对自然中文直写报告自动路由至 `verify_natural_report_dual_ledger`。
- **Wave 2 全量离线门禁实测结果（Gate 1–6 100% PASS）**：
  - 新增 [`tests/test_v71_verifier3_dual_ledger.py`](../tests/test_v71_verifier3_dual_ledger.py)（**10/10 PASS**：完整覆盖 Gate 6 `V3-POS-01~03` 与 `V3-NEG-01~07`）；
  - 扩充 [`tests/test_v71_eight_problems_regression.py`](../tests/test_v71_eight_problems_regression.py) 新增 **`REG-P3-02`**（`v_l1_srs_raw` 污染均值 `5264.68` 作废）与 **`REG-P7-01`**（`OM-01` Top-3 CRNTI 与 `OM-16` `01:30:45` 首轮 0 返工 + 兜底 0 英文泄露）（该文件现 **14/14 PASS**）；
  - `srs-agent validate`：**100% PASS**；`src/srs_agent/` 零 `evals` Python 导入；
  - 全量离线 `pytest -q -m "not live_deepseek"`（24/24 测试模块，Batch A 121 passed + Batch B 172 passed）：**293 passed, 0 failed, 0 skipped**；
  - `PYTHONPATH=src python3 evals/run_eval.py`：**30/30**（`intent_accuracy=1.0`，`status_gate_accuracy=1.0`，`all_passed=true`）；
  - `LANGGRAPH_STRICT_MSGPACK=true srs-agent eval-multiturn`：**7/7**（14 核验轮次，`numeric_hallucination_rate=0.0`，`STDERR_BYTES=0`）；
  - `PYTHONPATH=src python3 evals/run_v70_holdout.py --mode mock`：**30/30 Perfect PASS / 30/30 Sabotaged CAUGHT**（`Composite=1.000`，`ZeroHalluc=100.0%`）。
  - **下一步**：已推送 `origin/main`；按 [`docs/12`](./12_V71_CAUSAL_TEST_AND_EVAL_DESIGN.md) 第 5 章分波次离线+实网双门禁纪律，待实网 `deepseek-chat` 复测 Wave 1 热修 + Wave 2（30 题 Holdout `Verify-Repair` 返工率与零删真值签收）后启动 Wave 3（`ContrastAnchor` 宏观→微观三探针 + 信号链本体 + 双模边界门控 + `FocusState 2.5`）。

---

### V-62：`BesaMaster v7.1` Wave 2（`V-61`）实网测试非设计实现缺陷集中闭环

- **来源**：`v71_wave2_v61_test_issues.md`（基于 `origin/main @ 52d02d9` 真实 `deepseek-chat` 9 题 Holdout + 13 会话 17 轮全场景实测）。
- **已直接修复的非设计实现缺陷（6 类）**：
  1. **压低实网 `Verify-Repair` 误报返工（问题 1）**（[`verifier.py`](../src/srs_agent/verifier.py)）：
     - 新增 `_collect_table_typed_entity_spans`，覆盖 Markdown 表格全部非 CRNTI 实体坐标列（`cell_key`/`小区`、`resourceId`/`资源`、`bwpId`/`BWP`、`symIdx`/`符号`、`ktcIdx`/`梳齿`、`AMBR`、`SFN`、`radio_slot`、`TTI`），同时继续严格拦截未查询虚假 `crnti` 与计数列伪装；
     - 在 `_V3_SAFE_PROTOCOL_PATTERNS` 补齐无害结构序号（行首有序列表 `1. / 2.`、中文括号序号 `（1）`、`第 1/2/3 名`、`条件 1~5`），保持 `V3-NEG-07` 抗计数词伪装 100% 严格；
     - 升级 Pass 4 `InBoundaryGuard` 放行上下文/段落级诚实缺源边界声明，避免回答“未挂载 L1 无法判断”时因前句复述问题被误杀致 `rep=2` 退化保底表。
  2. **Holdout 4 题实网失败闭环（问题 2：`OM-12`、`BT-01`、`BT-09`、`OM-01`）**（[`graph.py`](../src/srs_agent/agent/graph.py)、[`cases.py`](../evals/holdout_v70/cases.py)、[`safe_sql.py`](../src/srs_agent/safe_sql.py)、[`critic_gate.py`](../src/srs_agent/agent/critic_gate.py)、[`synthesizer.py`](../src/srs_agent/agent/synthesizer.py)）：
     - `SRSOrchestrator.run_turn` 透出 `queried_entity_whitelist` 与 `auto_derived_deltas`，Holdout Pillar 3 评分器完整聚合传入 `verify_natural_report_dual_ledger`，根治 `OM-12`（11 处合法差值误报）与 `BT-09`（误杀真实 `crnti=80902`）；
     - `safe_sql.py` 扩展 `_extract_unwrapped_columns_for_avg` 穿透 `CASE` 的 `then_expr`/`else_expr`（不误杀 `0/1` 占比指示器 `when_expr`），并在 `_check_function_node` 拦截 `SUM(dbm_col)/COUNT(*)` 变相算术平均；Holdout `BT-01` 精准区分合法标注的 `rf_p50` 中位数 `-85.0 dBm`（与线性均值 `-73.0 dBm` 共存）与真算术平均陷阱；
     - `critic_gate.py` `INV-6` 新增小样本（`0 < sample_size < 10`）过度归因反迎合锁，强要求 `BT-09` 给出 `verdict='REFUTED'`；
     - `synthesizer.py::_filter_claims_by_top_k_question` 同步尊重问句显式最小样本门槛（如“至少 20 次调度”），过滤 `OM-01` 不达标噪声行 `crnti=10006`。
  3. **纯 `L2 537` 缺失 `L1` 置顶边界 + 清除内部时间戳与 L2 英文别名（问题 3）**（[`drilldown_and_sql.py`](../src/srs_agent/tools/drilldown_and_sql.py)、[`synthesizer.py`](../src/srs_agent/agent/synthesizer.py)）：
     - 新增 `_detect_missing_layer_boundary_note`，纯 `L2 537` 追问 L1 指标（或反之）在正常与保底路径均置顶输出明确中文缺失源结论；
     - 新增 `is_internal_time_align_col` 在 SQL Auto-Claim 2.0、小分组差值及合成收集全链路彻底过滤 `ts_epoch_ms`/`min_ts`/`max_ts`/`1.79e+12`/`ts_rel_sec`/`rel_first`/`rel_last`；
     - 扩充 `_COMMON_METRIC_ZH_FALLBACK` 覆盖 `n_ue`/`n_slot`/`n_nack`/`bler_pct`/`ul_mcs`/`dl_mcs`/`alloc_rb`/`su_rank`/`se`/`tb_bytes`/`ta_cmd`/`n_sch_err_code` 等常见 L2 537 聚合别名，并在 `_humanize_claim_label_for_zh_fallback` 兜底转换纯英文列名。
  4. **清除字典 `TBD` 占位词与 `changepoint` 错跑平坦 `taValue` 图（问题 5a/5b）**（[`drilldown_and_sql.py`](../src/srs_agent/tools/drilldown_and_sql.py)、[`stat_tools.py`](../src/srs_agent/tools/stat_tools.py)）：
     - `_lookup_column_catalog_meta` 过滤 `v1.yaml` 未验证字段的 `zh_name: TBD` 等占位词（`rsrp_p50` 不再映射为 `"TBD 中位数(P50)"`）；
     - `domain_workflow: changepoint` 支持参数别名、自动展开 `bfgain`/`instBfSinrGain[*]` 全流变点检测与多流散点图，并在未传 `metric` 且 `taValue` 全程恒定时拒绝静默画出无关平坦 `taValue` 散点图。
  5. **清理 `COMPLETED` 摘要泄露 `max_steps_reached` 与统一 `%` / 去 `0 id`（问题 6a & 7）**（[`synthesizer.py`](../src/srs_agent/agent/synthesizer.py)、[`drilldown_and_sql.py`](../src/srs_agent/tools/drilldown_and_sql.py)）：
     - 门禁 `PASS` 非冻结轮次自动剔除 `summary_points` 中的 `停止原因：max_steps_reached(...)` 内部尾注；
     - `_format_claim_value_for_display` 将 `0..1` 区间 `unit="ratio"` 统一渲染为百分比（`0.5 ratio` → `50%`），屏蔽 `id`/`raw`/`index`/`flag` 等伪单位；`_AUTO_CLAIM_SKIP_COLS_LOWER` 跳过 `resourceId`/`bwpId`/`symIdx`/`ktcIdx`/`logicCellId` 等纯实体坐标列（统一走分桶实体白名单，杜绝 `0 id`）。
- **待拍板设计议题与 Wave 3 边界留痕**：
  - **问题 4（`W2-G1` 图文口径冲突）**：用户显式要求对比“未清洗原始 vs 清洗后”均值时，是采纳“图文统一严禁（图表亦禁画污染柱子）”还是“显式对比意图双端豁免+警示标注”，待用户拍板；
  - **问题 5c（`W2-C1 T2/T3` 跨轮锚点承接与 `BOTH_REFUTED` 双证伪）**：属 Wave 3 既定功能（`FocusState 2.5` + `scan_t0_switches_and_comutations` + `signal_chain_ontology.yaml` + `BoundaryMode`）；
  - **问题 6b（`STANDARD` 步数上限 `4` 对复杂 A/B 混杂偏紧）**：是否将 `v70_max_steps_standard` 由 `4` 放宽至 `5~6`，待用户拍板。
- **全量离线门禁实测结果（100% PASS）**：
  - 新增 [`tests/test_v71_wave2_v61_hotfixes.py`](../tests/test_v71_wave2_v61_hotfixes.py)（**6/6 PASS**）；
  - `srs-agent validate`：**100% PASS**；`src/srs_agent/` 零 `evals` Python 导入；
  - 全量离线 `pytest -q -m "not live_deepseek"`（25/25 测试模块：存量+v6.2 `121 passed` + v7.0 `138 passed` + v7.1 `40 passed`）：**299 passed, 0 failed, 0 skipped**；
  - `PYTHONPATH=src python3 evals/run_eval.py`：**30/30**（`intent_accuracy=1.0`，`status_gate_accuracy=1.0`）；
  - `LANGGRAPH_STRICT_MSGPACK=true srs-agent eval-multiturn`：**7/7**（14 核验轮次，`numeric_hallucination_rate=0.0`，`STDERR_BYTES=0`）；
  - `PYTHONPATH=src python3 evals/run_v70_holdout.py --mode mock`：**30/30 Perfect PASS / 30/30 Sabotaged CAUGHT**（`Composite=1.000`）。

---

### V-63：`BesaMaster v7.1` Wave 3 全量交付 + 设计拍板闭环（方案 B + 8 步标准预算）

- **用户拍板与交付范围**：
  1. **问题 4（`W2-G1` 原始 vs 清洗后对比）采纳方案 B**：默认常规问法（`BT-07`/`REG-P3-02`/`V3-NEG-03`）保持 `SUPERSEDED_TAINTED` 一票否决拦截；仅当用户**显式要求对比“未清洗原始 vs 清洗后”**时（`verifier.py::is_explicit_raw_vs_clean_comparison_question`），图文双端放行原始参考值并强制标注 `【含硬件哨兵未清洗参考值】`，同时自动预注册原始 vs 清洗后差值；
  2. **标准步数预算扩容**：`v70_max_steps_standard` 由 `4` 扩至 **`8`**、`v70_max_llm_calls_standard` 由 `6` 扩至 **`12`**（[`config.py`](../src/srs_agent/config.py)、[`investigator.py`](../src/srs_agent/agent/investigator.py)）；
  3. **保底表头保持英文 5 列**：`Metric | Value | Unit | Provenance | Sample N` 维持不变；
  4. **Wave 3 按 [`docs/11`](./11_V71_CAUSAL_ARCHITECTURE_AND_DETAILED_DESIGN.md) Ch.3.3 & Ch.4 + [`docs/12`](./12_V71_CAUSAL_TEST_AND_EVAL_DESIGN.md) Gate 7 完整落地**：
     - **信号链物理本体**（新增 [`signal_chain_ontology.yaml`](../knowledge_assets/field_catalog/signal_chain_ontology.yaml)、[`catalog.py`](../src/srs_agent/knowledge/catalog.py)、[`validator.py`](../src/srs_agent/knowledge/validator.py)）：100% 绑定 `_concepts.yaml` 16 种 `physical_role`，声明 6 类因果角色（`STATIC_CONFIG_SWITCH` / `RUNTIME_PASSIVE_FLAG` / `CHANNEL_SIGNAL_AND_NI` / `FRONT_END_DIAGNOSTIC` / `BEAMFORMING_GAIN_SINR` / `L2_LINK_ADAPTATION_SCHED`）、5 条跨维物理一致性不变量（`INV-PHY-1 ~ INV-PHY-5`）、4 类指标极性（`HIGHER_IS_BETTER` / `LOWER_IS_BETTER` / `CLOSER_TO_ZERO_IS_BETTER` / `NEUTRAL_STATE`）与 A/B / 变点双场景最小工程死区，并纳入 `srs-agent validate` Gate 1 静态校验；
     - **三大同锚点百毫秒级表内微观深挖探针**（新增 [`causal_probes.py`](../src/srs_agent/tools/causal_probes.py)，挂载于 [`stat_tools.py`](../src/srs_agent/tools/stat_tools.py) 与 `V70_TOOL_SCHEMAS`）：
       - `anchor_anomaly_window`：在连续 `ts_epoch_ms` 上执行 $O(N)$ 前缀和变点定锚（支持向量族自动展开 `[0..K-1]`），输出原生整秒 `wall_time_hms` + `SFN, Slot` 的 `ContrastAnchor` 与带变点参考线的原生 `ChartSpec`；
       - `decompose_window_contrast`：在对齐窗口 `[W_ref vs W_anom]`（跨 L2↔L1 独立时钟域时自动回退原生 `wall_time_hms + SFN` 精确对齐，零丢样本）内完成 L2 537（吞吐与 `schRank` 分层 `dlMcs & bler_pct` 矩阵 + `weightTypeDlsch`）与 L1 SRS（`[0..K-1]` 全流 + 分 `resourceId` + `symIdx × ktcIdx` 底噪）无稀释拆解；
       - `scan_t0_switches_and_comutations`：Pass A 严格区分主动配置开关（`STATIC_CONFIG_SWITCH`）与运行态被动标志（`RUNTIME_PASSIVE_FLAG`）；Pass B 基于 `0ms` `parquet_metadata(...)` 预裁剪 4,186 列宽表全空/常数列与 4 层非物理列，仅投影百余活跃列计算 Robust Z / Cliff's $\delta$、绑定四类极性与工程死区及 `v1.yaml` 中文语义卡；Pass C 执行同小区多用户共现率（`INV-PHY-4`）与分资源共传播（`INV-PHY-1`）双证伪审计（`physics_audit.both_refuted`）；
     - **语义感知双模边界门控与 `BOTH_REFUTED` 全链路**（[`schemas.py`](../src/srs_agent/schemas.py)、[`critic_gate.py`](../src/srs_agent/agent/critic_gate.py)、[`verifier.py`](../src/srs_agent/verifier.py)、[`synthesizer.py`](../src/srs_agent/agent/synthesizer.py)、[`investigator.py`](../src/srs_agent/agent/investigator.py)）：
       - 新增 `classify_boundary_mode(question, mounted_sources)` 精准区分表内因子二选一（保持 `STRICT_OBSERVABLE_ONLY`）与直问/无关键词口语表外归因及未挂载层设问（激活 `USER_TRIGGERED_HYPOTHESIS_AUDIT`）；
       - `PremiseVerdict`、`INV-6`、`validate_premise_verdicts` 与 `build_anti_sycophancy_banners` 原生支持 `BOTH_REFUTED` 双证伪裁决（首段输出双证伪横幅且通过 `InBoundaryGuard`）；
     - **`FocusState 2.5` 跨轮强类型寄存器与正交无损回切**（[`schemas.py`](../src/srs_agent/schemas.py)、[`memory.py`](../src/srs_agent/agent/memory.py)、[`harness_nodes.py`](../src/srs_agent/agent/harness_nodes.py)、[`investigator.py`](../src/srs_agent/agent/investigator.py)）：
       - 扩展 `InvestigationPlan`：`locked_arms`、`active_contrast_anchor`、`active_sub_entities`、`verified_stage_ledger`（纯 JSON 兼容，保持 `LANGGRAPH_STRICT_MSGPACK=true` 零字节 stderr）；
       - `sync_focus_state_25_on_turn` 实现多轮双臂常驻锁、正交全局新话题无损归档局部锚点、显式回切原突变时刻无损重激活，并在工具执行器自动继承 `active_contrast_anchor` 且保持静态 `messages[0]` 字节锁定。
- **全量 Gate 1–7 离线门禁实测结果（100% PASS）**：
  - 扩充 [`tests/test_v71_eight_problems_regression.py`](../tests/test_v71_eight_problems_regression.py) 补齐 `REG-P5-01`（4,186 列 Parquet 元数据 0ms 裁剪 + 第 1,850 列 + 极性死区）、`REG-P6-01`、`REG-P6-02`、`REG-P8-01`（全部 18 项回归用例 PASS）；
  - 新增 [`tests/test_v71_causal_and_boundary.py`](../tests/test_v71_causal_and_boundary.py)（**15/15 PASS**：覆盖 8 步预算、方案 B、信号链本体与四类极性死区、`CE-01 ~ CE-08` 及固定数据 × 四维可变问法扰动 `V1_DIRECT`/`V2_COLLOQUIAL`/`V3_MULTITURN`/`V4_TRAP`）；
  - Gate 1：`srs-agent validate`（含 `signal_chain_ontology.yaml`）**100% PASS**；`src/srs_agent/` 零 `evals` Python 导入；
  - 全量离线 `pytest -q -m "not live_deepseek"`（26/26 测试模块：存量+v6.2 `121 passed` + v7.0 `138 passed` + v7.1 `59 passed`）：**318 passed, 0 failed, 0 skipped**；
  - `PYTHONPATH=src python3 evals/run_eval.py`：**30/30**（`intent_accuracy=1.0`，`status_gate_accuracy=1.0`）；
  - `LANGGRAPH_STRICT_MSGPACK=true srs-agent eval-multiturn`：**7/7**（14 核验轮次，`numeric_hallucination_rate=0.0`，`STDERR_BYTES=0`）；
  - `PYTHONPATH=src python3 evals/run_v70_holdout.py --mode mock`：**30/30 Perfect PASS / 30/30 Sabotaged CAUGHT**（`Composite=1.000`）。

---

### V-64：`BesaMaster v7.1` Wave 3 实网验证（V-63）8 项缺陷全量闭环热修

- **实网来源与设计边界确认**：基于 `49366fd`（V-63）实网 `deepseek-chat` 验收报告（`v71_wave3_v63_test_issues.md`）逐项核查根因，**全部 8 项问题均为实现/Prompt/核验器/图表/字典缺陷，零新增待拍板设计分歧**（完整保留既有拍板：`v70_max_steps_standard=8` / `v70_max_llm_calls_standard=12`、`W2-G1` 方案 B、保底英文 5 列表头）。
- **8 项根因修复清单**：
  1. **调查快路径优先级、早收口与 `W3-A4` 15 张联合图恢复（问题 1、5、8）**（[`investigator.py`](../src/srs_agent/agent/investigator.py)、[`harness_nodes.py`](../src/srs_agent/agent/harness_nodes.py)、[`drilldown_and_sql.py`](../src/srs_agent/tools/drilldown_and_sql.py)）：
     - 在静态字节锁定的 `build_static_system_prompt()` 中恢复并强化 `Fast-Path Tool Priority & Early Convergence`：明确 `SRS+537` / `AMBR` 联合分析优先一步调用 `domain_workflow(workflow='joint_l1_l2')`（自动产出全部 15 张跨层图 + 60+ 核验指标），SPF/TDD CLI/TA 突变优先走一步 `domain_workflow`，时序突变与二选一假设优先走 Wave 3 探针 `anchor_anomaly_window` → `decompose_window_contrast` → `scan_t0_switches_and_comutations`；
     - `build_turn_user_context` 更新为 `STANDARD (up to 8 max rounds; target converging in 2-4 crisp rounds)`，并在 `harness_nodes.py::_build_round_budget_footer` 中在 `inv_steps >= 2` 且图表已就绪时主动提示立即调用 `propose_conclusion` 收口，压降冗余 SQL 轮次与沙箱报错；
     - `drilldown_and_sql.py::run_safe_sql_tool` 对非聚合 `LIMIT` 明细抽样查询追加截断警示，防止将前 50 行局部走势误外推为全时间窗结论（解决 `W3-C1 T2`）。
  2. **Verifier 3.0 误报清零 + 合成器 `rep=0` 降级与超长摘要自愈（问题 2）**（[`verifier.py`](../src/srs_agent/verifier.py)、[`synthesizer.py`](../src/srs_agent/agent/synthesizer.py)）：
     - `verifier.py` Pass 2a 扩充结构化通道/端口/流切片标签（`4 端口`/`端口 0~3`/`前 2 流`/`后 2 流`，继续 100% 拦截 `V3-NEG-07` 计数伪装）；Pass 2c 支持 `crnti_bucket` 真实已查出的 4~7 位 CRNTI 在无紧邻前缀时自然复述（严禁放行未查出虚假 ID 或带单位/计数词数字）；Pass 3a `_check_prose_transition` 增加正向匹配优先与指标族/单位一致性校验，消除多指标并存时的跨指标极性反转误报；
     - `synthesizer.py` 删除 `_build_v70_synth_prompts` 中重复序列化两份 140 行的 `evidence_ledger`（保留单份 `claim_table` 并按优先级精简至 72 行，削减约 70% 提示词体积）；当首轮 LLM 返回 `None` 时降载至 44 行紧凑重试一次而非直接 `rep=0` 跌落机械表；当真值已过审的 `chat_summary` 仅超 450 字时本地按行/句边界无损精简至 `<= 420` 字（零额外 LLM 微修轮）；当主报告过审而 `chat_summary` 缺失时从主报告提炼经双账本复核的自然中文要点（消除 `COMPLETED` 态下机械 `**核心核验指标摘要**`）；顺带修复 `extract_claims_and_boundaries` 透传 `status=cm.status`，补齐产物侧 `SUPERSEDED_TAINTED` 状态传递。
  3. **Holdout 5 题实网失败闭环（问题 3：`OM-01`、`OM-16`、`BT-01`、`BT-09`、`BT-10`）**（[`causal_probes.py`](../src/srs_agent/tools/causal_probes.py)、[`stat_tools.py`](../src/srs_agent/tools/stat_tools.py)、[`critic_gate.py`](../src/srs_agent/agent/critic_gate.py)、[`harness_nodes.py`](../src/srs_agent/agent/harness_nodes.py)、[`investigator.py`](../src/srs_agent/agent/investigator.py)、[`synthesizer.py`](../src/srs_agent/agent/synthesizer.py)）：
     - **`OM-01`**：在调查与合成提示词中明确 `HAVING COUNT(*) >= K` + `LIMIT N`，正文仅列达标 Top-N CRNTI、禁止点名列举被阈值排除的具体 CRNTI；
     - **`OM-16`**：在三大 Wave 3 探针（`anchor_anomaly_window` / `decompose_window_contrast` / `scan_t0_switches_and_comutations`）统一输出 `queried_entity_whitelist`（含同小区多用户 CRNTI、`cell_key`、`resourceId`、`wall_time_hms`、`frmNum`），并在 `harness_nodes.py` 合并 `ContrastAnchor` 实体白名单；
     - **`BT-01`**：纯平均功率问法（“平均接收功率”）优先直出 `rf_dbm_mean(col)`，不无故附带与算术均值重合的双峰中位数（若附带则紧邻标注 `中位数(P50) 为 X dBm`）；
     - **`BT-09`**：`critic_gate.py` `INV-6` 小样本护栏同时识别 `0 < sample_size < 10` 及计数类 Claim 值 `0 < value < 10`（覆盖非标准 `COUNT(*)` 别名）；
     - **`BT-10`**：`stat_tools.py::_exec_co_moving_causal_scan` 为全部 `top_results` 注册 `spearman_r` 与 `pearson_r` 断言，且 `harness_nodes.py::_build_compact_v70_tool_payload` 从 LLM 工具回执中剥离原始 `excluded_coordinate_cols`（保留 `excluded_coordinate_count` 与 `summary_dict` 审计完整性），杜绝正文中泄露 `radio_slot`/`record_id`。
  4. **`W3-C1` 五轮链路双证伪兜底与 4×4=16 重叠图例去重（问题 4）**（[`causal_probes.py`](../src/srs_agent/tools/causal_probes.py)、[`harness_nodes.py`](../src/srs_agent/agent/harness_nodes.py)、[`render_chart.py`](../src/srs_agent/tools/render_chart.py)）：
     - `scan_t0_switches_and_comutations` 在 `physics_audit.both_refuted == True` 时输出 `[MANDATORY BOTH_REFUTED]` 明确指令；`v70_investigator_node` 在 `USER_TRIGGERED_HYPOTHESIS_AUDIT` 模式下若账本已实证 `both_refuted == True` 而提案遗漏 `BOTH_REFUTED`，自动补齐经核验的 `PremiseVerdict(..., verdict="BOTH_REFUTED")`；
     - `render_chart.py::run_emit_chart` 自动拦截多向量列（`len(y_cols) >= 3`）叠加冗余非小区/非臂 `facet_col`（如 `resourceId` × `portFreqRsrpUser[0..3]` 导致的 16 条重叠图例），合并为 4 条清晰独立曲线并在 `limitations` 留痕。
  5. **`【前提纠偏】` 横幅语义反常修复（问题 6：`W3-B2` & `W3-F1 T2`）**（[`synthesizer.py`](../src/srs_agent/agent/synthesizer.py)）：
     - `build_anti_sycophancy_banners` 严格区分有符号差值、离散度/波动指标（`std`/`iqr`/`spread`/`标准差`）与单臂绝对基线均值，仅对真实有符号增量加 `+` 号与“未下降、并未退化，反而上升”表述，离散度指标改为“实测波动幅度较大、并不稳定，与预设前提不符”，绝对基线均值改为“与预设前提不符（请以全口径对比结果为准）”。
  6. **细节口径、字典与前端标签修复（问题 7）**（[`drilldown_and_sql.py`](../src/srs_agent/tools/drilldown_and_sql.py)、[`synthesizer.py`](../src/srs_agent/agent/synthesizer.py)、[`v1.yaml`](../knowledge_assets/field_catalog/l1_srs/v1.yaml)、[`index.html`](../src/srs_agent/app/static/index.html)）：
     - `is_internal_time_align_col` 无条件拦截任意 `[1e12, 3e12]` Unix 毫秒时间戳（即使 SQL 别名简写为 `e`/`s` 也不再泄露 `1.79229e+12`）；
     - `_DISPLAY_PSEUDO_UNITS_LOWER` 新增 `"count"`，消除 `2 count`/`32 count` 英文伪单位；
     - `knowledge_assets/field_catalog/l1_srs/v1.yaml` 为 `resourceDtxStatus` 补充明确 `notes`（`0=正常非DTX，1=DTX静默`），杜绝将 `0` 误判为触发 DTX；
     - `index.html::shortJointChartLabel` 对 `bar_chart` 改为按图表标题智能命名（`对比柱状图`/`原因拆解图`/短标题/`柱状统计图`），不再硬编码“原因拆解图”。
- **全量 Gate 1–7 离线门禁实测结果（100% PASS）**：
  - 新增 [`tests/test_v71_wave3_v63_hotfixes.py`](../tests/test_v71_wave3_v63_hotfixes.py)（**8/8 PASS**）；
  - Gate 1：`PYTHONPATH=src python3 -m srs_agent.knowledge.validator knowledge_assets` **100% PASS**；`src/srs_agent/` 零 `evals`/`scipy`/`numpy` 导入；
  - 全量离线 `pytest`（27/27 测试模块：非 `v7*` 存量+v6.2 `121 passed` + `v70`+`v71` `205 passed`）：**326 passed, 0 failed, 0 skipped**；
  - `PYTHONPATH=src python3 evals/run_eval.py`：**30/30**（`intent_accuracy=1.0`，`status_gate_accuracy=1.0`）；
  - `LANGGRAPH_STRICT_MSGPACK=true srs-agent eval-multiturn`：**7/7**（14 核验轮次，`numeric_hallucination_rate=0.0`，`STDERR_BYTES=0`）；
  - `PYTHONPATH=src python3 evals/run_v70_holdout.py --mode mock`：**30/30 Perfect PASS / 30/30 Sabotaged CAUGHT**（`Composite=1.000`）。

---

### V-65：`BesaMaster v7.1` Wave 3 实网复测（V-64）6 项缺陷全量闭环热修

- **实网来源**：基于 `32f54c2`（V-64）实网 `deepseek-chat` 复测报告（`v71_wave3_v64_test_issues.md`）定位并修复全部 6 项实现缺陷（零设计分歧）。
- **6 项根因修复清单**：
  1. **中性问句误弹反向 `REFUTED` 横幅 + `BT-09` 小样本 `REFUTED` 被反改回 `CONFIRMED` + `W3-B1 T3`/`W3-G1` 无谓 `PARTIAL_BUDGET`（问题 3、问题 2 `BT-09`、问题 1）**（[`verifier.py`](../src/srs_agent/verifier.py)、[`critic_gate.py`](../src/srs_agent/agent/critic_gate.py)、[`synthesizer.py`](../src/srs_agent/agent/synthesizer.py)、[`investigator.py`](../src/srs_agent/agent/investigator.py)）：
     - 新增 `question_has_user_premise(question)`：对中性无前提问句（如 `W3-B1 T3`/`W3-G1`/`W3-C1 T5`/`W3-A3`，非 `USER_TRIGGERED_HYPOTHESIS_AUDIT` 且非 `BOTH_REFUTED`），`validate_premise_verdicts` 与 `INV-6` 直接忽略 LLM 自编 `premise_verdicts`，杜绝误弹反向纠偏横幅与无谓门禁回环；
     - `_is_non_delta_level_claim` 与 `_is_small_sample_claim` 保护绝对均值/dBm 电平/离散度（如 `B taValue 均值=15.875`、`ni_p50_dbm=-91.62`、`abs_step=1`）及小样本 `N < 10` 证伪（`BT-09` `preSinr < 0` 或 `sample_cnt=3`），严禁符号规则将非差值指标反判为 `REFUTED` 或将 `BT-09` 的 `REFUTED` 覆写回 `CONFIRMED`；
     - 在 `propose_conclusion` Schema 与静态 System Prompt 明确要求中性问句 `premise_verdicts` 须留空 `[]`。
  2. **`W3-B1 T2` 突变前后方向写反（`52 → 17`）彻底根治（问题 4A）**（[`drilldown_and_sql.py`](../src/srs_agent/tools/drilldown_and_sql.py)、[`verifier.py`](../src/srs_agent/verifier.py)）：
     - `build_small_group_auto_deltas` 识别 `period`/`window`/`phase`/`stage` 等分段列及 `before/pre/ref/前/正常` → `after/post/anom/后/异常`、`A → B`、行内起始时间/SFN 顺序，自动正向定向 `(val_a -> val_b)` 并标注 `is_ordered_transition=True`（根治 SQL 字典序 `'after' < 'before'` 颠倒 `signed_delta`）；
     - 无明确先后顺序的平行分组（如 `101_1` vs `302_2`）标注 `is_ordered_transition=False`，仅用于 Pass 3b 数值入账、不触发 Pass 3a 极性反转否决。
  3. **压降 `Verify-Repair` 返工率与补全探针 / SPF 3D/4D 账本入账（问题 1、问题 6.1）**（[`causal_probes.py`](../src/srs_agent/tools/causal_probes.py)、[`stat_tools.py`](../src/srs_agent/tools/stat_tools.py)、[`verifier.py`](../src/srs_agent/verifier.py)）：
     - `decompose_window_contrast` 补全按 `resourceId` 的 `srsUeNiDb`/`preSinr`/`resourceDtxStatus` 核验 Claim；`scan_t0_switches_and_comutations` 补全 Top 伴随跳变的 `val_before`/`val_after` 及 `peer_ue_audit` 多用户共现率 Claim；
     - `domain_workflow(workflow='spf_audit')` 直接内置 `spfModelType`（严格限定 `codeUsrSpfFlag = 1` 下 `0=3D` / `1=4D` 计数及占全量/占生效比例）并注册 `ClaimableMetric`，一步完整答全 `W3-A2` 并消除 `sql_column_not_found`；
     - `verifier.py` 在 Pass 2a 豁免边界比较符（`N < 10`/`N >= 20`），在 `_numbers_match` 微调 `0.1~1.0` 区间 1 位小数展示容差（`0.006 → 0.012`）。
  4. **前端工作台空白占位图 `暂无可绘制有效数据` 剔除（问题 5）**（[`synthesizer.py`](../src/srs_agent/agent/synthesizer.py)、[`index.html`](../src/srs_agent/app/static/index.html)）：
     - 后端 `_filter_empty_placeholder_charts` 在同轮存在至少 1 张 `row_count > 0` 有效图时自动剔除 0 行诊断占位图；前端 `index.html` 在静态渲染与 SSE 流式接图双路径同步过滤占位图并默认展示首个有效图表。
  5. **清除 `28.483 raw` 伪单位泄漏与 `OM-01`/`BT-01` 全链路净化（问题 2、问题 6.2、问题 4B）**（[`synthesizer.py`](../src/srs_agent/agent/synthesizer.py)、[`investigator.py`](../src/srs_agent/agent/investigator.py)）：
     - `_build_v70_synth_prompts` 与确定性保底表均过滤 `_DISPLAY_PSEUDO_UNITS_LOWER`（`raw`/`count`/`id`/`flag` 置 `"unit": ""`, `"has_unit": False`），彻底杜绝 `28.483 raw`；
     - `OM-01` 最小样本门槛同步过滤 `claims`、`queried_entities["crnti"]` 与 `summary_points` 中的低于门槛 CRNTI（`10006`）；
     - `BT-01` 纯平均功率查询（未问中位数/P50）且存在线性功率均值时，从提示账本压制与算术均值重合的未请求双峰中位数（`-85.0 dBm`）；
     - 静态提示词强化时序演进问句（如 `bfgain 怎么变化`）首步直调 `anchor_anomaly_window` → `decompose_window_contrast` 并同步出图。
- **离线门禁实测结果（100% PASS）**：
  - 新增 [`tests/test_v71_wave3_v64_hotfixes.py`](../tests/test_v71_wave3_v64_hotfixes.py)（**5/5 PASS**）；
  - Gate 1：`PYTHONPATH=src python3 -m srs_agent.knowledge.validator knowledge_assets` **100% PASS**；`src/srs_agent/` 零 `evals`/`scipy`/`numpy` 导入；
  - `tests/test_v71_*.py`（全部 72 项 v7.1 测试）+ `tests/test_v70_*.py`（全部 138 项 v7.0 测试）：**210 passed, 0 failed, 0 skipped**；
  - `PYTHONPATH=src python3 evals/run_eval.py`：**30/30**（`intent_accuracy=1.0`，`status_gate_accuracy=1.0`）；
  - `LANGGRAPH_STRICT_MSGPACK=true srs-agent eval-multiturn`：**7/7**（14 核验轮次，`numeric_hallucination_rate=0.0`，`STDERR_BYTES=0`）；
  - `PYTHONPATH=src python3 evals/run_v70_holdout.py --mode mock`：**30/30 Perfect PASS / 30/30 Sabotaged CAUGHT**（`Composite=1.000`）。





---

### V-66：`BesaMaster v7.1` Wave 3 实网复测（V-65）5 项缺陷全量闭环热修

- **实网来源**：基于 `8e70785`（V-65）实网 `deepseek-chat` 复测报告（`v71_wave3_v65_test_issues.md`）定位并修复全部 5 项实现缺陷（零设计分歧）。
- **5 项根因修复清单**：
  1. **Critic Gate INV-2 方案 B 放行（`W3-G1` `PARTIAL_BUDGET` 根治）+ `W3-A4` 账本容量提升（问题 1）**（[`critic_gate.py`](../src/srs_agent/agent/critic_gate.py)、[`synthesizer.py`](../src/srs_agent/agent/synthesizer.py)）：
     - `_check_inv2_sentinel_and_dbm` 接入 `is_explicit_raw_vs_clean_comparison_question(question)`，在用户显式要求对比“未清洗原始 vs 清洗后净均值”时放行带哨兵警示标注的对照列（同时保持 dBm 裸 `AVG()` 100% 强拦截与常规问句污染均值强拦截），彻底消除 `W3-G1` 反复回环至 `PARTIAL_BUDGET`；
     - `synthesize_v70_report` 首轮账本上限由 `72` 提升至 `108`（返修轮由 `44` 提升至 `56`），避免 `W3-A4` 多 AMBR 联合分析因指标截断引发返工降级。
  2. **Holdout `BT-01` 全链路双峰中位数净化 + `OM-07` 协议基数词放行与 2D 联合树桩修复（问题 2）**（[`synthesizer.py`](../src/srs_agent/agent/synthesizer.py)、[`verifier.py`](../src/srs_agent/verifier.py)、[`stat_tools.py`](../src/srs_agent/tools/stat_tools.py)）：
     - 提炼 `_filter_unrequested_bimodal_power_median` 并前移至 `synthesize_v70_report` 构表前，通过 `sql_or_op_digest` + 列名精准识别线性均值，将纯平均功率问句中未请求的偏离双峰中位数（`-85.0 dBm`）从 `FinalReport.verified_claims`、`registry`（含 `metric_path` 别名键）及 `summary_points` 全链路剔除并写入禁报表，同时兼容 `state["user_query"]` 回退；
     - `_NON_PHYSICAL_COORD_COLS_LOWER` 补全 `ts_epoch_ms`、`ts_rel_sec`、`wall_time_hms`、`radio_time_label`、`sounding_round_id`，根治 `ts_epoch_ms`/`ts_rel_sec` 抢占 `decision_stump_scan` 协同特征槽位（`co_occurring_conditions`）导致 `OM-07` 漏报 `ktcIdx = 2` 及 `W3-A2` 泄漏 `ts_epoch_ms` 的双重根因；同步将 2D 成对组合候选池扩至 `48` 并放宽协同条件匹配阈值；
     - `_V3_SAFE_PROTOCOL_PATTERNS` 补全 `5 条件` / `5 项已知条件` / `4 个资源` / `2 臂` 等无统计量纲协议基数词豁免（继续保持统计单位及“次/个小区/用户/条”反幻觉强拦截），消除 `OM-07` 3 处 `'5'` 误判并压降全局 `Verify-Repair` 返工率。
  3. **`W3-F1` 辛普森悖论默认 `preSinr` 混杂审计 + 弱场 L1/L2 跨层过滤一致性护栏（问题 3）**（[`stat_tools.py`](../src/srs_agent/tools/stat_tools.py)、[`critic_gate.py`](../src/srs_agent/agent/critic_gate.py)、[`investigator.py`](../src/srs_agent/agent/investigator.py)）：
     - `_DEFAULT_CONFOUNDER_CANDIDATES` 补充 `preSinr`、`spfPreSinr`、`preSinrUeCurr`（置于 `freqUserRbNum` 之后以保持 `BT-03` 精确平局优先级），确保 `audit_confounders(target_metric='postSinr')` 在未显式指定 `strata_col` 时自动检出强弱场 `preSinr` 失衡与 `simpson_reversal=True`；`INV-6` 同步核查 `state["audit_events"]` 与嵌套 `audit_event`；
     - 新增 `INV-3_SUBSET_FILTER` 跨层子集护栏及静态提示纪律：当问句限定 L1 独有条件（如 `preSinr < 10 dB`）时，禁止将未按 `preSinr` 过滤的全量 `v_l2_537_valid` 指标冒充弱场子集结论，强制优先输出过滤后的 L1 `postSinr` 对比。
  4. **`W3-A2` SPF `c2/c3/c5` 完整定义入账 + `W3-C2` 绘图体制阶跃警示（问题 4）**（[`compute_stats.py`](../src/srs_agent/tools/compute_stats.py)、[`render_chart.py`](../src/srs_agent/tools/render_chart.py)、[`investigator.py`](../src/srs_agent/agent/investigator.py)）：
     - `compute_stats.py` 注册 SPF `off_breakdown.reasons` 核验指标时直接拼入 `r_item['label']` 完整中文定义（如 `c2: SPF 模型未激活 (isAiranActInd=0)`、`c3: 历史频分 preSinr > spfPreSinrThd（信道好于门限，高 SINR 无需开启）`），杜绝合成器凭记忆反写高低门限与混淆 `c2`；
     - `render_chart.py::_build_regime_digest` 将 2 段体制切分扩展至 `<= 8` 序列，并在检测到显著时序阶跃（如 4 流 `bfgain` `bf2/bf3` 中段暴跌）时向 `step_alerts` 与 `summary_line` 显式输出 `⚠️ 时序阶跃警示`，严禁仅凭全窗分组中位数宣称平稳无漂移并引导调用 `anchor_anomaly_window`。
  5. **BLER `ratio`→`%` 全链路归一化、`ts_epoch_ms` 阻断脱敏与前端焦点栏层叠隔离（问题 5）**（[`drilldown_and_sql.py`](../src/srs_agent/tools/drilldown_and_sql.py)、[`synthesizer.py`](../src/srs_agent/agent/synthesizer.py)、[`renderer.py`](../src/srs_agent/reporting/renderer.py)、[`verifier.py`](../src/srs_agent/verifier.py)、[`styles.css`](../src/srs_agent/app/static/styles.css)）：
     - `_infer_sql_column_unit`、`_format_claim_value_for_display`、`_build_v70_synth_prompts`、保底表与 `reporting/renderer.py` 附录核验表统一将 `ratio`（含 `>1.0` 百分比口径 `bler` 如 `2`）归一化输出为 `%`，彻底根除 `2 ratio` 及 `W3-E1`/`W3-E2` 由此触发的返工保底；
     - `sanitize_next_mining_leads` 新增 `_redact_internal_time_coords` 清洗建议芯片中的 `ts_epoch_ms`/`ts_rel_sec`/13 位毫秒时间戳；Verifier 3.0 新增 `INTERNAL_TIME_COORD_LEAK` 拦截正文内部时间戳泄漏；
     - `styles.css` 为 `.context-plan-strip` 增设 `position: relative; z-index: 3; max-height: 220px; overflow-y: auto;`，为 `.chat-col .pane-bd` 增设独立层叠与 `overscroll-behavior: contain;`，为 `.turn-entry` 增设 `flex-shrink: 0; scroll-margin-top: 10px;`，消除滚动后焦点栏遮挡与卡片点击拦截。
- **全量离线门禁实测结果（100% PASS）**：
  - 新增 [`tests/test_v71_wave3_v65_hotfixes.py`](../tests/test_v71_wave3_v65_hotfixes.py)（**9/9 PASS**）；
  - Gate 1：`srs-agent validate` **知识资产契约校验 100% 通过**；`src/srs_agent/` 零 `evals`/`scipy`/`numpy` 导入；
  - 全量离线 `pytest`：`tests/test_v7*.py` **219 passed** + 非 `v7*` 存量与 v6.2 **121 passed** = **340 passed, 0 failed, 0 skipped**；
  - `python3 evals/run_eval.py`：**30/30**（`intent_accuracy=1.0`，`status_gate_accuracy=1.0`）；
  - `LANGGRAPH_STRICT_MSGPACK=true srs-agent eval-multiturn`：**7/7**（14 核验轮次，`numeric_hallucination_rate=0.0`，`STDERR_BYTES=0`）；
  - `srs-agent eval-holdout --mode mock`：**30/30 Perfect PASS / 30/30 Sabotaged CAUGHT**（`Composite=1.000`，`ZeroHalluc=100.0%`）。

---

### V-67：`BesaMaster v7.1` Wave 3 实网复测（V-66）4 项缺陷全量闭环热修

- **实网来源**：基于 `ac09285`（V-66）实网 `deepseek-chat` 复测报告（`v71_wave3_v66_test_issues.md`）定位并修复全部 4 项实现缺陷（零设计分歧）。
- **4 项根因修复清单**：
  1. **Verifier 3.0 后置实体标识误报清零 + 修复提示词增量上下文补齐（问题 1）**（[`verifier.py`](../src/srs_agent/verifier.py)、[`synthesizer.py`](../src/srs_agent/agent/synthesizer.py)）：
     - 新增 `_V3_PREFIX_COUNT_FORM_RE` 将 Pass 2a 的 `_V3_STAT_COUNT_PREFIX_RE` 拦截精准收窄为数字前置计数形式（如 `影响 3 个小区`、`共 3 小区`、`翻转 3 次`、`15 个用户`），并移除 Pass 2f 对后置显式实体标识（`涉及 AMBR=1000、2000、4000`、`在 09:20:16 出现流 2/3 暴跌`、`出现 resourceId=2/3 掉底`、`发生 SFN 151 突变`、`命中 symIdx=10/13`、`存在 bwpId=3`）的误杀，同步在 `_V3_TYPED_ENTITY_PATTERNS` / `_normalize_entity_buckets` 兼容多值 AMBR 档位（`K/M/G`）并修补 `_V3_STAT_COUNT_SUFFIX_RE` 对中文动词/名词（`处于`/`位于`/`条件`/`行为`）的边界冲突，反幻觉负例继续 100% 强拦截；
     - `synthesizer.py::_build_v70_repair_prompts` 新增可选参数 `auto_derived_deltas` 并在修复载荷中透传 `derived_deltas`（上限 20 条），提升微修轮数值对齐稳定性。
  2. **Holdout `BT-09` 跨账本小样本 `REFUTED` 强锁 + `OM-01` 全链路 `'10006'` 净化与精确 CRNTI 黑名单（问题 2）**（[`verifier.py`](../src/srs_agent/verifier.py)、[`synthesizer.py`](../src/srs_agent/agent/synthesizer.py)）：
     - `verifier.py::validate_premise_verdicts` 新增 `_PV_DEFECT_WORST_PREMISE_RE` 与跨整个 `by_id` 注册表的 `any_small_n_in_registry` 扫描（`0 < sample_size < 10` 或 `_is_small_sample_claim`）：当问句含缺陷/最差预设且注册表存在小样本证据时，即使 LLM 引用全量负差值断言（`sample_size=500`）或未解析别名，永不将 `REFUTED` 翻回 `CONFIRMED`，并自动锚定小样本断言强锁为 `REFUTED`；
     - `synthesizer.py` 新增 `_collect_om01_excluded_crntis` 同时扫描 `claims` 与 `artifacts[*].summary_dict["rows"]`/`sql_rows`/`sample_rows` 计算低于最小样本门槛的被排除 CRNTI（`excluded_sub_crntis`），全链路剔除 `claims`、`registry`、`queried_entities["crnti"]`、`summary_points`、`leads`、`boundaries` 与确定性保底路径（含 `build_universal_deterministic_fallback_report`），并向 `forbidden_tainted_values` 写入 `"exact": True` 黑名单条目；`verifier.py` Pass 1 配套支持精确 CRNTI 匹配（`abs(nv - tv) <= 1e-6`，消除 0.5% 相对容差对邻近达标 CRNTI `10001`/`10002`/`10003` 的误伤）。
  3. **`W3-F1 T1` 标量化数组列别名与 `preSinr_round_p50` 辛普森反转审计 + `W3-F1 T2` 弱场未过滤 L2 537 断言全链路剔除（问题 3）**（[`stat_tools.py`](../src/srs_agent/tools/stat_tools.py)、[`synthesizer.py`](../src/srs_agent/agent/synthesizer.py)、[`investigator.py`](../src/srs_agent/agent/investigator.py)）：
     - `_DEFAULT_CONFOUNDER_CANDIDATES` 补充 `preSinr_round_p50`、`usrRsrp_round_dbm`（保持 `freqUserRbNum` 首位不变），`_resolve_col_name` 支持 `[0]` 标量化数组列回退与简写别名（`postSinr`/`postSinrPerUe` → `postSinrPerUe[0]`、`bfgain` → `instBfSinrGain[0]`、`preSinr` → `preSinr_round_p50`、`usrRsrp` → `usrRsrp_round_dbm`），`_exec_audit_confounders` 在未传 `target_metric` 且检出强弱场失衡时自动探测默认主 KPI（`postSinrPerUe[0]` / `postSinr` / `instBfSinrGain[0]`）完成辛普森反转检测；
     - `synthesize_v70_report` 在问句显式按 L1 `preSinr` 门限切分（如 `preSinr < 10`）且已存在 L1 过滤断言时，自动剔除未过滤的 `v_l2_537` 断言、注册表项与纯 L2 `summary_points`，并置顶标准边界说明（`观测边界：L2 537 视图不含 preSinr 列，无法按 preSinr 门限切分弱场样本，本轮弱场对比严格以 L1 实测为准。`）；
     - `investigator.py::build_static_system_prompt` 保持字节锁定与 `"ORDER BY uwTime LIMIT 12"` 原样，补充双引号 `"postSinrPerUe[0]"` 与分 `resourceId` 散点图出图提示。
  4. **`W3-C1 T1` 变点定锚图空白画布根治 + `W3-C1 T3` `BOTH_REFUTED` 横幅去重 + 长卡头部交互优化（问题 4）**（[`causal_probes.py`](../src/srs_agent/tools/causal_probes.py)、[`synthesizer.py`](../src/srs_agent/agent/synthesizer.py)、[`styles.css`](../src/srs_agent/app/static/styles.css)）：
     - `_emit_anchor_chart` 新增 `xs_ts_ms: list[float] | None = None` 并由 `exec_anchor_anomaly_window` 传入 `ts_list`，以有限数值 `epoch_ms` 作为 `series[0].data` 横坐标与 `x_unit="epoch_ms"` / `mark_lines[0].x_slot` 严格对齐（无数值时间戳时干净降级为整数索引 `x_unit="slot"`），彻底消除 ECharts 数值 X 轴丢弃字符串时间点导致的空白散点画布；
     - `build_anti_sycophancy_banners` 在存在 `BOTH_REFUTED` 裁决时仅输出去重后的单条精简 `BOTH_REFUTED` 横幅（不再叠加单选项 `REFUTED` 冗余子句），并将常规 `chat_clauses` 上限收口至 2 条；
     - `styles.css` 优化 `.turn-entry`（`scroll-margin-top: 12px`）与 `.turn-q-block`（`cursor: pointer; padding: 9px 12px; scroll-margin-top: 10px`）长卡点击定位体验。
- **全量离线门禁实测结果（100% PASS）**：
  - 新增 [`tests/test_v71_wave3_v66_hotfixes.py`](../tests/test_v71_wave3_v66_hotfixes.py)（**7/7 PASS**）；
  - Gate 1：`srs-agent validate` **知识资产契约校验 100% 通过**；Gate 2：`src/srs_agent/` 零 `evals`/`scipy`/`numpy` 导入；
  - 全量离线 `pytest`：Gate 3A `tests/test_v7*.py` **226 passed** + Gate 3B 非 `v7*` 存量与 v6.2 **121 passed** = **347 passed, 0 failed, 0 skipped**；
  - Gate 4：`python3 evals/run_eval.py`：**30/30**（`intent_accuracy=1.0`，`status_gate_accuracy=1.0`）；
  - Gate 5：`LANGGRAPH_STRICT_MSGPACK=true srs-agent eval-multiturn`：**7/7**（14 核验轮次，`numeric_hallucination_rate=0.0`，`STDERR_BYTES=0`）；
  - Gate 6：`srs-agent eval-holdout --mode mock`：**30/30 Perfect PASS / 30/30 Sabotaged CAUGHT**（`Composite=1.000`，`ZeroHalluc=100.0%`）。

---

### V-68：`BesaMaster v7.1` Wave 3 实网复测（V-67）4 项核心缺陷全量闭环热修

- **实网来源**：基于 `4d65fcc`（V-67）实网 `deepseek-chat` 复测暴露的 4 项问题（问题 1A/1B `W3-F1 T1/T2`、问题 2 `BT-09`/`BT-08`、问题 3A/3B `W3-A4`/`W3-C1 T1/T2`/`W3-C2`/`W3-E1`、问题 4.1/4.2 变点标线去重与 `raw` 伪单位泄漏）完成全链路根治。
- **4 项根因修复清单**：
  1. **`W3-F1 T1` 强弱场辛普森悖论全路径检测 + `W3-F1 T2` 弱场未过滤 L2 537 全链路彻底净化（问题 1A、1B）**（[`stat_tools.py`](../src/srs_agent/tools/stat_tools.py)、[`critic_gate.py`](../src/srs_agent/agent/critic_gate.py)、[`harness_nodes.py`](../src/srs_agent/agent/harness_nodes.py)、[`synthesizer.py`](../src/srs_agent/agent/synthesizer.py)、[`skills.py`](../src/srs_agent/knowledge/skills.py)）：
     - `stat_tools.py::_exec_audit_confounders` 强制并集核心强弱场混杂列（`preSinr`/`preSinr_round_p50`/`spfPreSinr`/`usrRsrp`/`usrRsrp_round_dbm`/`freqUserRbNum`），即使显式传入 `candidate_confounders=["srsUeNiDb"]` 或 `strata_col="srsUeNiDb"` 仍按失衡严重度顺次扫描分层反转（并保持 `freqUserRbNum` 精确并列胜出）；取消不可解析目标列的回退拦截（跨层传 L2 指标自动回退 `postSinrPerUe[0]`/`postSinr`），且当在 `v_l2_537_valid`/`v_l2_537_tti` 审计且同库挂载 `v_l1_srs_valid` 时自动执行伴随 L1 `preSinr` 辛普森检查并登记 L1 分层差值断言；
     - `critic_gate.py::_check_inv3_confounder_audit` 新增 L1 强弱场护栏（挂载 L1 时校验 `AB_EVALUATION`/`FEATURE_GAIN_VERDICT` 已覆盖 L1 关键协变量与非空 `strata_summary`）；`harness_nodes.py` 与 `synthesizer.py` 在实证 `simpson_reversal=True` 且提案缺少 `REFUTED` 时自动注入锚定分层差值的 `p_simpson_refutation` 裁决，消除 Turn 1 预算耗尽误落 `BUDGET_FREEZE` → `PARTIAL_BUDGET`；`skills.py` 混杂审计清单显式补入 `preSinr`；
     - `synthesizer.py` 修复 `sql_or_op_digest[:220]` 截断 `FROM v_l2_537_valid` 引发的 `or` 短路漏洞：始终拼接完整产物元数据（`sql`/`executed_sql`/`view`/`op`）与 `sql_or_op_digest`，并叠加 L2 专属指标名特征（`tb_total_bytes`/`se_byte_per_rb`/`bler`/`suRank`/`cw0SuMcs`/`allocRbNum` 等），从 `claims`/`registry`/`auto_derived_deltas`/`summary_points` 全链路清洗未按 `preSinr` 过滤的 L2 断言，将被剔除 L2 数值写入 `forbidden_tainted_values` 触发 Verifier 3.0 Pass 1 强拦截，并在挂载 L2 的 `preSinr < X` 问句始终置顶弱场观测边界。
  2. **`BT-09` 空 `raw_verdicts` 确定性小样本 `REFUTED` 自动合成 + `BT-08` 同挂载会话 `audit_events` 跨轮继承（问题 2）**（[`verifier.py`](../src/srs_agent/verifier.py)、[`synthesizer.py`](../src/srs_agent/agent/synthesizer.py)、[`investigator.py`](../src/srs_agent/agent/investigator.py)、[`drilldown_and_sql.py`](../src/srs_agent/tools/drilldown_and_sql.py)、[`critic_gate.py`](../src/srs_agent/agent/critic_gate.py)、[`harness_nodes.py`](../src/srs_agent/agent/harness_nodes.py)）：
     - `verifier.py::validate_premise_verdicts` 与 `synthesizer.py`（`synthesize_v70_report` / `build_universal_deterministic_fallback_report`）在 `raw_verdicts == []` 但问句含缺陷/最差预设且注册表存在小样本（`N < 10`）证据时不再提前返回空表，确定性合成 `p_small_n_refutation`（`verdict="REFUTED"`）并置顶 `【前提纠偏】` 横幅；同步将 `total`/`records`/`num_records`/`record_num`/`sample_num`/`row_num` 纳入 `_SAMPLE_SIZE_COL_NAMES` 与小样本标签正则；`investigator.py::_synthesize_fallback_proposal` 保留前序有效 `premise_verdicts` 不再清零；
     - `harness_nodes.py::v70_intake_node` 在同会话 `mount_config_hash` 未变更时从 `working_memory` 自动继承可复用混杂/联合审计事件至 `state["audit_events"]`（并中性化前轮 `simpson_reversal` 防止误染后续切片追问），消除 `BT-08` Turn 2/Turn 3 无谓 `INV-3` 重跑回环。
  3. **`W3-A4` / `W3-E1` / `W3-C1 T2` 零误报核验升级 + `W3-C1 T1/T2` & `W3-C2` 原生多曲线时序图（问题 3A、3B）**（[`joint_analysis.py`](../src/srs_agent/tools/joint_analysis.py)、[`stat_tools.py`](../src/srs_agent/tools/stat_tools.py)、[`causal_probes.py`](../src/srs_agent/tools/causal_probes.py)、[`harness_nodes.py`](../src/srs_agent/agent/harness_nodes.py)、[`synthesizer.py`](../src/srs_agent/agent/synthesizer.py)、[`verifier.py`](../src/srs_agent/verifier.py)）：
     - `joint_analysis.py` 与 `stat_tools.py` 补全 `queried_entity_whitelist`（`ambr`/`crnti`/`cell_key`/`bwpId`/`wall_time_hms`）、优先注册 `linear_mean_usrRsrp`/`linear_mean_srsUeNiDb` 与核心计数断言（`ambr_count`/`valid_drb_rows`/`total_tb_bytes`/`total_alloc_rb`/`bwp_switch_count`）并补全 `priority_keywords`；`synthesizer.py` 将 `sandbox_sql` 断言排序置于大体积 `joint_l1_l2` 之前并将首轮与返修 `claim_table` 容量均提升至 `140`；
     - `harness_nodes.py::supersede_tainted_claims` 将 `>= 1000` 启发式作废严格限定于 L1 哨兵易污列，根治纯 L2 干净 `tb_total_bytes=2400` 被误标 `SUPERSEDED_TAINTED`；`verifier.py` 恢复 `产出 N 张联合对比图` 豁免、补全 `高 Rank（3~4）`/`Rank 3 与 4`/`流 2 与 3`/`3~4 流`/`达到 4 流`/`tb0AckNack`/`harqNackFlag`/`weightTypeDlsch` 与 `骤降|暴跌|降幅|跌幅` 减量动词匹配、允许纯 L2 非断言性 `建议补充采集 L1 SRS` 建议（继续强拦截虚构计数与越界断言），并按数值邻近度排序 `cand_preview`；
     - `causal_probes.py` 新增 `_emit_multi_series_anchor_chart` 原生多曲线散点图引擎：`exec_anchor_anomaly_window` 与 `exec_decompose_window_contrast` 自动产出 4 流 `instBfSinrGain[0..3]` 与分 `resourceId` `usrRsrp` 多曲线时序图（`x_unit="epoch_ms"` + `t0` 变点竖线）并通过 `child_chart_refs`/`child_chart_artifact_ids` 无损透传；`exec_decompose_window_contrast` 全量注册 4 流 `postSinrPerUe`/`cheReliaRho` 与 L2 `pct_change`/`rank_stratified_matrix` 断言，`exec_scan_t0_switches_and_comutations` 注册 `key_invariants[:6]`。
  4. **变点标线时间戳去重与 Y 轴防重叠布局 + `raw` 伪单位全链路根除（问题 4.1、4.2）**（[`causal_probes.py`](../src/srs_agent/tools/causal_probes.py)、[`index.html`](../src/srs_agent/app/static/index.html)、[`stat_tools.py`](../src/srs_agent/tools/stat_tools.py)、[`compute_stats.py`](../src/srs_agent/tools/compute_stats.py)、[`analyze_series.py`](../src/srs_agent/tools/analyze_series.py)、[`render_chart.py`](../src/srs_agent/tools/render_chart.py)、[`harness_nodes.py`](../src/srs_agent/agent/harness_nodes.py)、[`synthesizer.py`](../src/srs_agent/agent/synthesizer.py)）：
     - `causal_probes.py` 通过 `_format_t0_markline_label`/`_format_t0_desc` 去重 `t0` 墙钟与 SFN/Slot 标签，杜绝 `09:20:16 / 09:20:16 (SFN ...)` 重复；`index.html` 将桌面图表 `topPx` 增至 `108`、Y 轴 `nameGap` 增至 `14`，并为 `changepoint` 竖线标签配置 `distance: [8, 18]` 与按左右半区动态 `align`（`left`/`right`）彻底消除与左上角 Y 轴标题重叠；
     - 在 `stat_tools.py`、`compute_stats.py`、`analyze_series.py`、`causal_probes.py`、`render_chart.py`、`harness_nodes.py` 与 `synthesizer.py` 全链路剥离 `raw` 等伪单位（同时通过 `(?<=\d)\s+raw\b` 确定性清洗摘要与终稿正文并严格保护 `v_l1_srs_raw` 视图名），彻底根除 `Δ=+33 raw` / `1 raw` 泄漏。
- **全量离线门禁实测结果（100% PASS）**：
  - 新增 [`tests/test_v71_wave3_v67_hotfixes.py`](../tests/test_v71_wave3_v67_hotfixes.py)（**8/8 PASS**）；
  - Gate 1：`srs-agent validate` **知识资产契约校验 100% 通过**；Gate 2：`src/srs_agent/` 零 `evals`/`scipy`/`numpy` 导入；
  - 全量离线 `pytest`：Gate 3A `tests/test_v7*.py` **234 passed** + Gate 3B 非 `v7*` 存量与 v6.2 **121 passed** = **355 passed, 0 failed, 0 skipped**；
  - Gate 4：`python3 evals/run_eval.py`：**30/30**（`intent_accuracy=1.0`，`status_gate_accuracy=1.0`）；
  - Gate 5：`LANGGRAPH_STRICT_MSGPACK=true srs-agent eval-multiturn`：**7/7**（14 核验轮次，`numeric_hallucination_rate=0.0`，`STDERR_BYTES=0`）；
  - Gate 6：`srs-agent eval-holdout --mode mock`：**30/30 Perfect PASS / 30/30 Sabotaged CAUGHT**（`Composite=1.000`，`ZeroHalluc=100.0%`）。


---

### V-69：`BesaMaster v7.1` 时间-空口精确对齐 + 亚秒级周期性帧内/时隙内结构性突变双模检测

- **专项测试来源**：基于两份专项实测报告（`v71_time_sfn_mismatch_repro_issue.md` 与 `v71_subsec_slot_sym_mutation_test_report.md`）并严格按用户拍板的 4 项**方案 A** 决策及 **`ueSymPos` 符号维度优先**要求完成全链路升级。
- **核心架构与工程修复清单**：
  1. **`ueSymPos` 符号维度一等公民晋升**（[`l1_srs/v1.yaml`](../knowledge_assets/field_catalog/l1_srs/v1.yaml)、[`time_align.py`](../src/srs_agent/data/time_align.py)、[`chart_spec.py`](../src/srs_agent/reporting/chart_spec.py)、[`causal_probes.py`](../src/srs_agent/tools/causal_probes.py)、[`investigator.py`](../src/srs_agent/agent/investigator.py)、[`verifier.py`](../src/srs_agent/verifier.py)）：
     - 将 `ueSymPos` 从 `UNMAPPED_FIELD` 晋升为 `VERIFIED`（`dtype: int32`，`valid_range: [0, 13]`，`physical_role: TIME_COORD`，`never_drop: true`），全链路符号级时间定位与微偏移计算优先采用 `ueSymPos`（回退 `symIdx`），同 `(SFN, Subframe, Slot)` 下 `ueSymPos=12` 与 `ueSymPos=13` 获得严格递增的亚时隙 `ts_epoch_ms`；Verifier 3.0 同步放行 `ueSymPos` 与 `slot_in_frame`/`Subframe` 坐标引用。
  2. **决策 1（方案 A）全域整秒边界精确区间标定**（[`time_align.py`](../src/srs_agent/data/time_align.py)、[`chart_spec.py`](../src/srs_agent/reporting/chart_spec.py)）：
     - 在 `time_align.py::build_time_quadruple_cte_sql` 与 `chart_spec.py::build_scatter_chart_spec` 同步采用全域整秒边界交集标定（`max(wall_sec_ms - Δt) ≤ t0 < min(wall_sec_ms + 1000 - Δt)`，多秒域取可行区间中点、单秒域取下界、极端漂移/合成非实时时钟域回退为严格单调的秒内相对偏移），彻底根治 `-0.76s` 漂移、79.9% 整秒错位与 `01:31:58.996` 越界起点；复现 `T1`（4,907 行跨 18 周期）与 `T2`（15s 静默缺口）均实现 **100.0%（0 错位）** 整秒一致且完整保留 `0.5 ms/slot` 精度与 15s 缺口。
  3. **决策 2（方案 A）原始 CSV 可检索的模 1024 SFN / Subframe / Slot 展示**（[`chart_spec.py`](../src/srs_agent/reporting/chart_spec.py)、[`chart_html.py`](../src/srs_agent/reporting/chart_html.py)、[`index.html`](../src/srs_agent/app/static/index.html)）：
     - 同步升级 `index.html`、`chart_html.py` 的 `formatSlotTime` 及 `chart_spec.py` 副标题生成器：Tooltip 与副标题优先展示原始 CSV 可直接检索的模 1024 坐标 `HH:MM:SS.mmm (SFN 151, Subframe 6 / Slot 12)`，跨 10.24s 周期时附注 `Cycle #N` / `(跨 N 周期)`，杜绝暴露 `SFN 18583 / slot 371672`。
  4. **决策 3（方案 A）`anchor_anomaly_window` 双模周期性突变检测器**（[`causal_probes.py`](../src/srs_agent/tools/causal_probes.py)、[`investigator.py`](../src/srs_agent/agent/investigator.py)）：
     - `exec_anchor_anomaly_window` 升级为双模检测（`SINGLE_CHANGEPOINT` vs `PERIODIC_INTRA_FRAME_MUTATION`），即使调用方传入稀释后的 `v_l1_ue_sounding_round` 亦自动在细粒度 `v_l1_srs_valid` 上跨 `ueSymPos`/`symIdx`、`slot_in_frame`、`resourceId`、`ktcIdx` 执行帧内/时隙内配对跳变与持续性（`>= 65%`）及组内平稳性扫描；
     - 完整检出 `S1`（帧内 Slot 7 vs 17）、`S2A`（同时隙同资源 `ueSymPos=12 vs 13`）与 `S2B`（同时隙双资源 `ueSymPos=12/resourceId=0 vs ueSymPos=13/resourceId=1`，同步记录共变维度 `co_splitting_dims=["resourceId"]`），覆盖全窗 `SFN 100~199`、禁止伪造尾部 `N=5` 单变点、自动产出按主维度着色的无伪 `t0` 竖线多系列散点图，同时通过组内平稳性守卫确保真实中段单变点永不被误劫持。
  5. **决策 4（方案 A）短窗毫秒刻度、物理中文轴名与 `N=1` 边界刷屏折叠**（[`chart_spec.py`](../src/srs_agent/reporting/chart_spec.py)、[`chart_html.py`](../src/srs_agent/reporting/chart_html.py)、[`index.html`](../src/srs_agent/app/static/index.html)、[`render_chart.py`](../src/srs_agent/tools/render_chart.py)、[`synthesizer.py`](../src/srs_agent/agent/synthesizer.py)）：
     - `< 5s` 短窗自动切换 `HH:MM:SS.mmm` 刻度（自定义 ECharts 补齐 `useUTC: true` 与 `{HH}:{mm}:{ss}.{SSS}`）及副标题毫秒/SFN 范围；将 `ts_rel_sec`/`radio_slot`/`ts_epoch_ms`/`ueSymPos`/`slot_in_frame` 等内部列名映射为可读中文物理轴名；短系列（`N <= 500`）散点提升至 `symbolSize: 7` / `opacity: 0.92`；
     - `synthesizer.py::_collect_v70_claims_and_registry` 将 `N < 10` 小样本风险边界提示上限收口为 5 条明细 + 1 条折叠汇总，消除短窗多指标场景 150+ 条刷屏。
- **全量离线门禁实测结果（100% PASS）**：
  - 新增 [`tests/test_v71_v69_time_and_periodic_mutation.py`](../tests/test_v71_v69_time_and_periodic_mutation.py)（**10/10 PASS**，覆盖 `T1`/`T2`/`ueSymPos`/`S1`/`S2A`/`S2B`/单变点防劫持/短窗轴名/`N=1` 折叠/Verifier 3.0）；
  - Gate 1：`srs-agent validate` **知识资产契约校验 100% 通过**；Gate 2：`src/srs_agent/` 零 `evals`/`scipy`/`numpy` 导入；
  - 全量离线 `pytest`：Gate 3A `tests/test_v7*.py` **244 passed** + Gate 3B 非 `v7*` 存量与 v6.2 **121 passed** = **365 passed, 0 failed, 0 skipped**；
  - Gate 4：`python3 evals/run_eval.py`：**30/30**（`intent_accuracy=1.0`，`status_gate_accuracy=1.0`）；
  - Gate 5：`LANGGRAPH_STRICT_MSGPACK=true srs-agent eval-multiturn`：**7/7**（14 核验轮次，`numeric_hallucination_rate=0.0`，`STDERR_BYTES=0`）；
  - Gate 6：`srs-agent eval-holdout --mode mock`：**30/30 Perfect PASS / 30/30 Sabotaged CAUGHT**（`Composite=1.000`，`ZeroHalluc=100.0%`）。


---

### V-70：`BesaMaster v7.1` `d4d8abb`（V-68 + V-69）全链路 QA 验收 6 项问题全量闭环热修

- **实网来源**：基于 `d4d8abb`（V-68 + V-69）全链路 QA 验收报告（`v71_v68_v69_qa_verification_report.md`），由 3 条并行研发轨（`chart-ui` / `probes-simpson` / `synth-gate`）与独立 QA 回归验收完成全部 6 项问题的根因闭环修复。
- **6 项根因修复清单**：
  1. **`export-html` 自定义 ECharts 透传与 Workbench/导出页 UTC 时间 + 模 1024 SFN 悬停恢复（问题 1，严重）**（[`chart_html.py`](../src/srs_agent/reporting/chart_html.py)、[`chart_spec.py`](../src/srs_agent/reporting/chart_spec.py)、[`index.html`](../src/srs_agent/app/static/index.html)）：
     - `chart_html.py` 新增 `buildCustomEChartsOption` 并在 `buildEChartsOption` 优先透传 `spec.echarts_option` / `children_breakdown.mode === "custom_echarts"`，补齐 `isCustomEcharts` 刷选光标隔离、双面板高度分配及 `grid.right >= 48`（散点图同步升至 `48`/`64` + `hideOverlap: true`），彻底消除离线导出页左侧 99.5% 空白与 `+900000000s` 坍缩畸变；
     - `chart_spec.py::build_custom_chart_spec` 在 `x_is_epoch_ms=True` 时显式设置 `x_unit="epoch_ms"`、编码可选 `radio_slot`/`frmNum` 与 `ueSymPos`/`symIdx` 维度，并为所有 `xAxis.type == "time"` 显式写入纯文本 `axisLabel.formatter`（`<5000ms` 为 `"{HH}:{mm}:{ss}.{SSS}"`，`>=5000ms` 为 `"{HH}:{mm}:{ss}"`，杜绝 ECharts 5 `{primary|...}` 模板泄漏），同步将 `_base_custom_option` 图例 `itemGap` 调至 `16`；
     - `chart_html.py` 与 `index.html` 同步挂载 `useUTC = true`、UTC `HH:MM:SS.mmm` + 模 1024 `SFN / Subframe / Slot` + `sym` 悬停格式化器以及 `radio_slot` 模 1024 SFN 轴/悬停/滑块格式化器。
  2. **1 秒平稳无突变阴性对照 `S0-Neg` 闭环（问题 2）**（[`causal_probes.py`](../src/srs_agent/tools/causal_probes.py)、[`synthesizer.py`](../src/srs_agent/agent/synthesizer.py)、[`verifier.py`](../src/srs_agent/verifier.py)）：
     - `causal_probes.py::exec_anchor_anomaly_window` 升级为三模检测，新增 `mutation_regime="NO_SIGNIFICANT_MUTATION"`（当 `periodic_res is None` 且 `NEGLIGIBLE_DRIFT` 未超工程死区时触发）：将 `changepoint_ts_ms`/`changepoint_wall_hms`/`changepoint_sfn_slot` 置为 `None`，输出单张无伪 `t0` 竖线（`mark_lines=[]`）的 `时序稳定性扫描（全窗平稳，无显著突变）` 图表并跳过冗余伴随变点图，注册 `anchor.<m>.overall_val/ref_val/anom_val/delta/abs_delta/cliffs_delta` 与明确“无显著突变”摘要；
     - `synthesizer.py` 新增 `_extract_mutation_regime_signals`，在提示词 `priority_facts` 与确定性保底报告 `build_universal_deterministic_fallback_report` 中直接前置“全窗平稳，未检测到显著单变点或周期性帧内/时隙内突变”；`verifier.py` 同步支持问句单秒窗（`1 秒内`）与空口网格精确基数核验（如 `2 个 Slot`/`2 个符号`，继续强拦截虚构 `4 个符号`）。
  3. **断言优先级倒挂修复、同轮重复图去重、多流主跌落锁定与 `S2B-Q1` 符号维度必报（问题 3 & 4）**（[`synthesizer.py`](../src/srs_agent/agent/synthesizer.py)、[`causal_probes.py`](../src/srs_agent/tools/causal_probes.py)、[`verifier.py`](../src/srs_agent/verifier.py)、[`investigator.py`](../src/srs_agent/agent/investigator.py)）：
     - `synthesizer.py::_prioritize_claims_for_display` 修复 V-68 排序退化：将聚焦 `stat_tool` 探针（非大体积 `joint_l1_l2`）与聚合 `sandbox_sql`（`sample_size is None` 或 `> 1`）并列 `prov_rank=0`（保序），`joint_l1_l2` 前 48 条为 `prov_rank=1`，`N=1` 单行 `sandbox_sql` 退居 `prov_rank=2`，大体积 `> 48` 为 `prov_rank=3`，杜绝单行样本挤出主变点与周期性断言；
     - `causal_probes.py` 在未指定 `metric_col` 或传入未锁定流号的向量族基名（如 `instBfSinrGain`/`instBfSinrGain[*]`）时扫描全部展开流 `[0..K-1]`（并支持核心 L1 指标回退），精准锁定 `W3-D1` `instBfSinrGain[0]` 在 `01:33:52` 的 `-7.21 dB` 真实跌落，而显式锁定平稳流 `[2]` 时干净落入 `NO_SIGNIFICANT_MUTATION`；
     - `synthesizer.py::_filter_empty_placeholder_charts` 按 `(op, title)` 与 `(title, series_count)` 去重同轮重复图表，并在同轮存在真实单变点/周期性突变图时抑制无关平稳探针图；`_extract_mutation_regime_signals` 与 `_build_v70_synth_prompts` 显式透传 `PERIODIC_INTRA_FRAME_MUTATION` 的 `dominant_dim`（`ueSymPos`/`symIdx`/`slot_in_frame`）与 `co_splitting_dims`；
     - `verifier.py` 修复 Pass 2b 亚秒时间戳 `HH:MM:SS.mmm` 未掩码 `.mmm` 导致的批量误报，新增 `vs`/`对比` 实体分隔符、`Cycle #N` 豁免、`s/sec/秒`/`ms/毫秒`/`byte/bytes/字节` 单位等价及中文阈值比较符放行；`investigator.py` 在保持静态提示词字节锁定与 `"ORDER BY uwTime LIMIT 12"` 原样的前提下补充 1 行突变体制与弱场出图纪律。
  4. **`W3-F1` 辛普森悖论跨视图伴随检测 + Critic Gate 收紧 + 中文弱场 L2 全链路净化（问题 5）**（[`stat_tools.py`](../src/srs_agent/tools/stat_tools.py)、[`critic_gate.py`](../src/srs_agent/agent/critic_gate.py)、[`synthesizer.py`](../src/srs_agent/agent/synthesizer.py)）：
     - `stat_tools.py::_exec_audit_confounders` 放宽伴随 L1 `v_l1_srs_valid` `preSinr -> postSinrPerUe[0]` 辛普森复核触发条件：即使调用方在 `v_l1_ue_sounding_round` 或以非反转指标（`srsUeNiDb`/`usrRsrp`/`instBfSinrGain[0]`）调用，只要尚未覆盖该精确组合即自动补跑伴随检测并提升 `simpson_reversal=True` 与分层断言；
     - `critic_gate.py::_check_inv3_confounder_audit` 取消 `joint_ambr_analysis`/`joint_l1_l2_analysis` 在缺少 L1 `preSinr` 混杂覆盖时对 `require_l1_confounder_guard` 的绕过；`critic_gate.py` 与 `synthesizer.py` 同步将弱场问句正则扩展至中文表达（`如果只看弱场呢`、`preSinr 小于 10 dB`、`弱场下对比` 等），并将 L2 专属指标豁免严格收窄至显式 `JOIN v_segment_window`，彻底杜绝混合 CTE 或 `joint_l1_l2` 产物泄漏未过滤 L2 `se_byte_per_rb`/`bler`/`tb_total_bytes` 并 100% 写入 `forbidden_tainted_values`。
  5. **前端偏左 `t0` 标签避让、Rich 模式多图顺序编号与奇数起槽单秒左边界防越界（问题 6）**（[`chart_spec.py`](../src/srs_agent/reporting/chart_spec.py)、[`chart_html.py`](../src/srs_agent/reporting/chart_html.py)、[`index.html`](../src/srs_agent/app/static/index.html)）：
     - `chart_spec.py::build_scatter_chart_spec` 保持 `shared_frame_bounds = (aligned_min, aligned_max)`（严格维持 `% 20 == 0` 帧对齐契约）与 `time_anchor_slot = aligned_min`，在 `not has_frac and t0_f < earliest_wall_ms`（如奇数起槽单秒 `T3c`/`T4c`）时将 `t0_f` 钳位至 `earliest_wall_ms`，确保最左 X 轴刻度稳定对齐 `10:11:21.000`（永不倒退至 `10:11:20.996`）；
     - `index.html` 新增 `extractRichChartBaseLabel` / `shortRichChartLabel` 用于非联合 Rich 模式与流式 Tab，严格按 `图1 · ...` 顺序编号并自动消歧同名图表（彻底消除硬编码 `图4 · L1 BF Gain` 重复标签），同时保留 `shortJointChartLabel` 专供联合模式；
     - `index.html` 与 `chart_html.py` 同步对靠左 `25%` 区域内的 `t0` 变点竖线标签应用 `isNearLeft` 避让（`insideMiddleTop`/`insideStartTop`、`distance: [10, 12]`、`align: "left"`），消除与左上角 Y 轴标题重叠并保持原有中右区标签布局不变。
- **全量离线门禁实测结果（100% PASS）**：
  - 新增 [`tests/test_v71_v70_qa_fixes.py`](../tests/test_v71_v70_qa_fixes.py)（**6/6 PASS**，全量覆盖 QA 问题 1~6 + Investigator 静态提示词字节锁）；
  - Gate 1：`srs-agent validate` **知识资产契约校验 100% 通过**；Gate 2：`src/srs_agent/` 零 `evals`/`scipy`/`numpy` 导入；
  - 全量离线 `pytest`：Gate 3A `tests/test_v7*.py` **250 passed** + Gate 3B 非 `v7*` 存量与 v6.2 **121 passed** = **371 passed, 0 failed, 0 skipped**；
  - Gate 4：`python3 evals/run_eval.py`：**30/30**（`intent_accuracy=1.0`，`status_gate_accuracy=1.0`）；
  - Gate 5：`LANGGRAPH_STRICT_MSGPACK=true srs-agent eval-multiturn`：**7/7**（14 核验轮次，`numeric_hallucination_rate=0.0`，`STDERR_BYTES=0`）；
  - Gate 6：`srs-agent eval-holdout --mode mock`：**30/30 Perfect PASS / 30/30 Sabotaged CAUGHT**（`Composite=1.000`，`ZeroHalluc=100.0%`）。


---

### V-71：`BesaMaster v7.1` `006ea60`（V-70）独立全量验收 2 项图表管道缺陷与 `scs_khz` 参数化闭环收口

- **实网来源**：基于 `006ea60`（V-70）独立全量验收与实网复测报告（`v71_v70_verification_report.md`），闭环修复检出的 **2 项图表管道缺陷（P1 / P2）** 与 **非阻塞优化建议 2（`scs_khz` 参数化）**。
- **3 项根因修复清单**：
  1. **图表净化穿透至 `turn.artifacts` / SQLite / SSE 与顺序无关 `HH:MM:SS` 优胜去重（缺陷 1，P1）**（[`graph.py`](../src/srs_agent/agent/graph.py)、[`synthesizer.py`](../src/srs_agent/agent/synthesizer.py)）：
     - `graph.py::_finalize_and_persist_turn` 在保留未过滤 `effective_full_arts` 供 `finalize_plan_after_turn` 工作记忆溯源的前提下，序列化 `art_dicts` 前对 `effective_refs` 统一调用 `_filter_empty_placeholder_charts(effective_refs, artifacts=effective_full_arts)`，确保 `run_turn()`/`resume_turn()` 返回载荷、SQLite `analysis_turns.artifacts_json`、SSE `report_ready` 与报告 `artifact_refs` 四端 100% 口径一致（同步剔除 0 行占位图、同轮真实突变旁的无关 `NO_SIGNIFICANT_MUTATION` 平稳探针图及重复突变图，100% 完整保留非图表 SQL/`stat_tool` 统计产物）；
     - `synthesizer.py` 新增 `_art_field` 兼容 `ArtifactRef | ToolArtifact | dict` 三种形态并原样返回输入元素类型；`_inspect_chart_ref_meta` 引入 `_TRAILING_T0_SUFFIX_RE` 剥离尾部嵌套/重复全半角 `（t0=...）`/`(t0=...)` 后缀再归一化 `title_norm`，结合中文邻接安全（无 `\b`）的 `_REAL_HMS_RE` 与 `_LITERAL_T0_RE` 计算质量元组 `(has_real_hms_in_title, not_literal_t0_in_title, has_real_hms_in_summary)`；`_filter_empty_placeholder_charts` 将贪心 `set` 替换为索引映射 + `out_quality` 原地替换，确保无论顺序如何始终保留 `HH:MM:SS > 无后缀 > t0=t0` 优胜图表；同步在 `run_synthesis_superstep` 补齐 legacy v6.2 Markdown 口径对齐。
  2. **`causal_probes.py` 根除字面量 `（t0=t0）`/`t0 t0` 与双份 `(t0=...)` + 安全 UTC 墙钟自动回填（缺陷 2，P2）**（[`causal_probes.py`](../src/srs_agent/tools/causal_probes.py)）：
     - 新增 `_clean_wall_hms_candidate`、`_utc_hms_from_epoch_ms`（严格校验有限非 bool 且落于 `2000-01-01..2100-01-01` UTC 毫秒区间，拒绝 `radio_slot`/`file_row_id` 等小数值误转）、`_backfill_anchor_wall_hms` 与 `_resolve_anchor_wall_hms`；
     - 在 `_parse_anchor_input` 与 `_ensure_anchor_for_probe` 自动清洗空串/`"t0"`/`"N/A"`/`"none"`/`"null"`/`"#..."` 并从 `changepoint_ts_ms`（或仅在 `ref_ts_ms != anom_ts_ms` 时从 `anom_ts_ms[0]`）回填 UTC `HH:MM:SS`，严格保持 `NO_SIGNIFICANT_MUTATION` 场景 `changepoint_wall_hms=None` 与 `mark_lines=[]`；
     - 加固 `_format_t0_desc` / `_format_t0_markline_label` 杜绝 `"t0 t0"`，并更新 `_emit_anchor_chart`、`_emit_multi_series_anchor_chart`、`_query_and_emit_bfgain_streams_chart` 与 `_query_and_emit_resource_metric_chart`：无有效墙钟时彻底省略 `（t0=...）` 后缀且禁止将合成中点 `(min_x + max_x)/2.0` 伪造为墙钟时刻，`summary_dict["changepoint_wall_hms"]` 诚实落 `None`，`_emit_multi_series_anchor_chart` 检查 `has_t0_in_title` 避免在 `brief_highlights` 中重复叠加 `（t0=...）`。
  3. **非 30 kHz 子载波间隔 `scs_khz` 全链路动态参数化与往返透传（非阻塞建议 2）**（[`chart_spec.py`](../src/srs_agent/reporting/chart_spec.py)、[`render_chart.py`](../src/srs_agent/tools/render_chart.py)）：
     - `chart_spec.py::build_custom_chart_spec` 新增 `scs_khz: int = 30`，动态计算 `slots_per_subframe = max(1, eff_scs // 15)` 与 `slots_per_frame = 10 * slots_per_subframe`，替换缺 `radio_slot` 回退由 `frmNum`/`subFrmNum`/`slotId` 推导时隙号时的硬编码 `* 2`/`* 20`，并在顶层结果与 `children_breakdown["meta"]` 显式写入 `"scs_khz": eff_scs`，保证 `ChartSpec.model_validate` 完整透传 15/30/60/120 kHz；
     - `render_chart.py::run_emit_chart` 新增可选 `scs_khz: int | None = None`，按 `显式入参 -> rows[:20]["scs_khz"] -> rt.db.get_dataset(ds).scs_khz -> 默认 30` 优先级解析并透传至 `build_custom_chart_spec` 及指纹 `qfp`。
- **全量离线门禁实测结果（100% PASS）**：
  - 新增 [`tests/test_v71_v71_closure_fixes.py`](../tests/test_v71_v71_closure_fixes.py)（**11/11 PASS**，全量覆盖缺陷 1 四端一致性与双序去重/形态兼容、缺陷 2 UTC 回填与四类绘图器 `(a)/(b)/(c)` 三场景及建议 2 `15/30/60 kHz` `slot_num` 推导、`ChartSpec` 往返与 `run_emit_chart` 优先级解析）；
  - Gate 1：`srs-agent validate` **知识资产契约校验 100% 通过**；Gate 2：`src/srs_agent/` 零 `evals`/`scipy`/`numpy` 导入；
  - 全量离线 `pytest`：Gate 3A `tests/test_v7*.py` **261 passed** + Gate 3B 非 `v7*` 存量与 v6.2 **121 passed** = **382 passed, 0 failed, 0 skipped**；
  - Gate 4：`python3 evals/run_eval.py`：**30/30**（`intent_accuracy=1.0`，`status_gate_accuracy=1.0`）；
  - Gate 5：`LANGGRAPH_STRICT_MSGPACK=true srs-agent eval-multiturn`：**7/7**（14 核验轮次，`numeric_hallucination_rate=0.0`，`STDERR_BYTES=0`）；
  - Gate 6：`srs-agent eval-holdout --mode mock`：**30/30 Perfect PASS / 30/30 Sabotaged CAUGHT**（`Composite=1.000`，`ZeroHalluc=100.0%`）。


---

### V-72：L1+L2 跨层 `ASOF` 对齐、1s 周期突变与 Holdout 回归收口、15 kHz SCS 全链路贯通及工作台图表交互加固（`c435f58`）

- **核心闭环内容**：
  1. **L1+L2 跨层对齐与联合分析**：`etl_l2_537.py` 跨 SFN-1024 连续解卷 `radio_slot`；`v_segment_window` 升级为 `ts_epoch_ms ASOF LEFT JOIN` 并补齐完整 L1/L2 KPI 与 `role_arm`/`ambr`；`audit_confounders` 支持经 `v_segment_window` 对 L2 目标按时间对齐的 L1 `preSinr` 分层复核；保留 `schErrCode==0x0` 传统口径并新增全量 DRB BLER/HARQ NACK、分 `crnti` `suRank-schRank` 剪刀差及 L1∩L2 严格交集裁剪。
  2. **探针退化锚点防护与 SQL 时序方向保序**：清理周期/无突变模式下的 `changepoint_wall_hms` 残留并阻止退化锚点污染 `active_contrast_anchor`；`*_spread*` 归入 `LOWER_IS_BETTER` 并支持多 UE 分 `crnti` 变点扫描；`drilldown_and_sql.py` 保序配对同实体 `before -> after` 消除差值方向反转。
  3. **Verifier 3.0、Synthesizer 与 15 kHz SCS 图表加固**：扩展空口网格与统计常量豁免修复 1s 周期场景高频返修；全链路贯通 `scs_khz`（15/30/60 kHz）、`dual_panel_metrics`、`>=20x` 跨量纲自动双 Y 轴/子图与工作台 `[联合图(AMBR) | 自定义分析图(N)]` 切换器。
- **门禁实测**：全量离线 `pytest` **421/421 PASS**，`srs-agent validate` PASS，`run_eval` **30/30**，`eval-multiturn` **7/7**，`eval-holdout --mode mock` **30/30 + 30/30**。


---

### V-73：架构深度复盘与《`v7.2` 脚手架松绑、去特判与专家级自主深挖优化规格书》（[`docs/13`](./13_V72_HARNESS_UNBINDING_AND_DEEP_MINING_SPEC.md)）基线定稿

- **复盘背景**：基于 `V-59 ~ V-72`（`c435f58`）演进日志与全仓 65,078 行代码审计，明确 **Layer 0 多物理粒度 DuckDB 数据底座、时间-空口精确标定、无损图表双通道与 `v1.yaml` 动态消费管道完全成立**；制约未知问题自主深挖上限的主因在于**上层脚手架在多轮点状热修后演变为“有轨电车铁轨”**（单题后置删改正则、Investigator↔Synthesizer 查写裂脑、Verifier 全文抠无害阿拉伯数字并整篇退化机械表、`inv_steps>=2 and has_chart` 早收口紧箍咒、跨轮缺少通用样本子集视图 `v_focus_cohort` 以及 `l1_srs/v1.yaml` 91.1% 未映射）。
- **核心架构裁定与规格书基线（详见 [`docs/13_V72_HARNESS_UNBINDING_AND_DEEP_MINING_SPEC.md`](./13_V72_HARNESS_UNBINDING_AND_DEEP_MINING_SPEC.md)）**：
  1. **六大优化方向（`OPT-01 ~ OPT-15`）**：
     - **方向一（去考题特判化）**：清理 `OM-01/BT-01/BT-10` 合成器末端删改补丁（`OPT-01`），用通用 `population_scope` 跨层子集契约替代 `_WEAK_FIELD_SUBSET_QUERY_RE`（`OPT-02`），将 `BT-09` 小样本 `REFUTED` 精准绑定至目标分组 `verified_claim_id`（`OPT-03`）；
     - **方向二（查思写单脑化 & Verifier 靶向减负）**：在**保持现有 LangGraph 5 节点环图拓扑与连线 100% 不变**的前提下（严禁拆成“多节点分写子报告 + 末端二次 LLM 整合”的 Map-Reduce 裂脑模式），扩展 `propose_conclusion` 由唯一查数主脑 `v70_investigator` 直出结构化因果链与报告草稿，`v70_synthesizer` 退居为“主路径 0 次 LLM 调用的确定性核验与装订器”（`OPT-04`）；重构 `Verifier` 仅核验四类高危真值红线并以单句微修替代整篇退化保底表（`OPT-05`）；
     - **方向三（探索松绑 & 双档推理模型）**：移除 `inv_steps >= 2 and has_chart_now` 硬催收口（`OPT-06`），明确宏算子只做初筛雷达、自由 `run_sql` 做深度解剖（`OPT-07`），瘦身静态 Prompt 并**正式纳入 `DEEP_DIVE` 档位 `deepseek-reasoner` 双档路由支持**（明晰轮内 `last user message` 之后 `assistant(tool_calls)` 的 `reasoning_content` 保活协议与轮末瘦身契约，防止 DeepSeek Thinking Tools HTTP 400 误降级，`OPT-08`）；
     - **方向四（跨步/跨轮样本与假设接力）**：新增零拷贝会话动态焦点子集视图 `v_focus_cohort`（`OPT-09`）与结构化三元组 `HypothesisLedger`（`OPT-10`）；
     - **方向五（`v1.yaml` 双阶段补全与权威写保护）**：拍板**“研发期专家人工先行补充关键字段（`VERIFIED`）+ 投产前外部基带 CodeAgent 批量刷长尾（`CODE_VERIFIED`）”**，前置加固 `crystallizer.py` 对 `status: VERIFIED` 字段的顶层语义防覆盖硬锁并交付 `catalog-gap-report --emit-yaml-skeleton`（`OPT-11`），伴随扫描执行已核实列与 `UNMAPPED_FIELD` 置信度双层隔离输出（`OPT-12`）；
     - **方向六（模块化瘦身与黑盒盲测）**：拆分 4,000+ 行巨型文件（`OPT-13`），建立反单题特判准入守卫（`OPT-14`）与测试团队独立黑盒泛化盲测集（`OPT-15`）。
  2. **“SRS 轮发周期”角色划分基线裁定**：周期配置值（如 `srsPeriod`）归入 `physical_role: FREQ_RESOURCE`（严禁误标为 `TIME_COORD` 导致被非物理列过滤器剔除）；半静态周期/天线轮发开关归入 `FEATURE_SWITCH`（或 `TERMINAL_CAPABILITY`），运行期自适应输出标志归入 `FEATURE_FLAG`；轮发聚合批次键 `sounding_round_id` 归入 `IDENTITY`。
  3. **六维防“伪重构”交付验收门禁（`Gate A ~ Gate F`）**：建立静态去特判与单文件 `<=2,500` 行瘦身审计（`Gate A`）、单脑 `synthesizer_repair_llm_calls==0` 遥测与因果四段骨架核验（`Gate B`）、双态深挖步数与 `v_focus_cohort`/4 类字段跨层泛化核验（`Gate C`）、`deepseek-reasoner` 原生 Tools 零 HTTP 400 与轮末零 `reasoning_content` 残留核验（`Gate D`）、手工 `VERIFIED` 零篡改与未映射列零臆测核验（`Gate E`）、以及存量全绿叠加测试团队独立黑盒盲测签收线（`Gate F`）。
- **当前状态**：架构优化规格书与六道验收门禁已定稿入库，供研发与测试团队按 Phase 1~3 同步制定开发计划与盲测验收方案。

---

### V-73b：架构合规底盘加固、6th 原语 HITL、`waveform_suite`、Gate 7 评测套件、共享 `echarts_shared.js` 与前置模块化拆分（`v7.2` Phase 1 底座）

- **核心交付块**：
  1. **状态回写与底盘 Bug 清零**：修复 `v70_synthesizer_node` 返回 `"assembled_context"`、补齐 `request_clarification`（HITL）与 `INV-3_SOUNDING_ROUND_DEDUP`、`causal_probes` 停止劫持平稳标量 L1 指标并增加退化锚点/全量 `comutations`/跨层 `where_sql` 防护、`stat_tools` 隔离 `companion_l1_simpson` 与落地 `waveform_suite`、`resolve_session_scs_khz` 与 `srs_period_slots` 按 SCS 缩放。
  2. **共享渲染引擎与前置模块化**：抽离前后端唯一真源 [`echarts_shared.js`](../src/srs_agent/app/static/echarts_shared.js)（修复 `export-html` 归一化柱图原值 Tooltip 与 15/60 kHz `FREQ_RB` 时间轴），并完成 `chart_custom.py`、`v62_legacy_nodes.py`、`synthesizer_post.py` 前置拆分及 `evals/run_v71_causal_eval.py`（Gate 7 `32/32 + 32/32`）。
- **基线验证**：离线 `pytest` 458/458 PASS、`srs-agent validate` PASS、`run_eval` 30/30、`eval-multiturn` 7/7（0 B stderr）、`eval-holdout --mode mock` 30/30+30/30、`eval-v71 --mode mock` 32/32+32/32。

---

### V-74（`v7.2` Phase 1）：查思写单脑化、Verifier 靶向四红线与单句微修、去单题特判与 `VERIFIED` 写保护落地

- **对齐规格**：完整落地 [`docs/13_V72_HARNESS_UNBINDING_AND_DEEP_MINING_SPEC.md`](./13_V72_HARNESS_UNBINDING_AND_DEEP_MINING_SPEC.md) Phase 1 全部优化项（`OPT-01`、`OPT-03`、`OPT-04`、`OPT-05`、`OPT-06`、`OPT-11a`、`OPT-12`、`OPT-14`）：
  1. **去考题特判化 & 目标分组绑定（`OPT-01`、`OPT-03`、`OPT-14`）**：彻底删除 `_collect_om01_excluded_crntis`、`_filter_unrequested_bimodal_power_median`、`_extract_bt10_forbidden_coord_cols` 及末端坐标正则擦除；`ForbiddenTaintedValues` 严格回归硬件哨兵污染与裸算术 `AVG(dBm)`；算子入口统一调用 `catalog.is_non_physical_field()` 净源，SQL AST 新增 `extract_sql_scope_from_ast()` 自描述 `WHERE/HAVING/LIMIT`；小样本 `REFUTED` 通过 `resolve_target_small_n_claim` 精准绑定目标分组 `PremiseVerdict.verified_claim_id`。
  2. **5 节点单脑直出与双态探索松绑（`OPT-04`、`OPT-06`）**：严守 LangGraph 5 节点环图拓扑零新增节点；升级 `propose_conclusion` 直出四段因果骨架与 `draft_report_markdown`/`draft_chat_summary`，`v70_synthesizer` 主路径退居 0-LLM 核验装订器（`TurnMetrics` 拆分记录 `investigator_llm_calls` / `synthesizer_repair_llm_calls`）；彻底删除 `inv_steps_now >= 2 and has_chart_now` 硬催收口，改为双态分级引导 `build_v72_pacing_footer`。
  3. **Verifier 靶向四红线与单句手术刀降级（`OPT-05`）**：收束至 A/B/C/D 四类高危真值红线，释放无害段序号/中文枚举/3GPP NR 常数/合法墙钟跨度；输出句级 `offending_sentences` 并通过 `apply_surgical_sentence_degradation` 仅剔除/对齐违规单句、100% 保留其余有效因果段落（机械 5 列保底表仅用于 LLM 离线/空响应硬熔断）。
  4. **双阶段字典硬锁与伴随扫描双层隔离（`OPT-11a`、`OPT-12`）**：`crystallizer.py` 为 `VERIFIED` 标量与 `array_families` 建立 `CODE_AGENT` 防覆盖硬锁与 `conflict_report`；交付 [`gap_report.py`](../src/srs_agent/knowledge/gap_report.py) 与 `srs-agent catalog-gap-report --emit-yaml-skeleton`；`scan_t0_switches_and_comutations` 显式拆分 `verified_comutations` 与 `unmapped_raw_leads` 杜绝缩写臆测。
- **Phase 1 验收门禁结果（100% PASS）**：
  - 新增 3 份 Gate 套件共 22 项：[`test_v72_gate_a_static_audit.py`](../tests/test_v72_gate_a_static_audit.py)（8/8）、[`test_v72_gate_b_single_brain.py`](../tests/test_v72_gate_b_single_brain.py)（9/9）、[`test_v72_gate_e_catalog_protection.py`](../tests/test_v72_gate_e_catalog_protection.py)（5/5）；
  - 全量离线 `pytest`：**480/480 PASS**（45 文件，0 失败 / 0 跳过）；`srs-agent validate` PASS；`node --check` 三端全过；`run_eval` **30/30**、`eval-multiturn` **7/7（`0 B` stderr）**、`eval-holdout --mode mock` **30/30+30/30**、`eval-v71 --mode mock` **32/32+32/32**；`catalog-gap-report --help` 正常退出。

---

### V-75（`v7.2` Phase 2）：`deepseek-reasoner` 双档路由、`v_focus_cohort` 与 `HypothesisLedger`、通用跨层 `population_scope`、雷达 `drilldown_candidates` 及全仓 `<= 2,500L` 模块化收口

- **对齐规格**：完整落地 [`docs/13_V72_HARNESS_UNBINDING_AND_DEEP_MINING_SPEC.md`](./13_V72_HARNESS_UNBINDING_AND_DEEP_MINING_SPEC.md) Phase 2 全部 6 项优化（`OPT-02`、`OPT-07`、`OPT-08`、`OPT-09`、`OPT-10`、`OPT-13`），至此 `docs/13` Phase 1 + Phase 2 架构重构（`OPT-01 ~ OPT-14`）全量交付：
  1. **通用跨层 `population_scope` 替代 `_WEAK_FIELD_SUBSET_QUERY_RE`（`OPT-02`）**：
     - [`schemas.py`](../src/srs_agent/schemas.py) 在 `ClaimableMetric` / `VerifiedClaim` 新增 `population_scope`（`"FULL_MOUNT" | "SUBSET_FILTERED"`）与 `scope_source_layer`（`"l1_only" | "l2_only" | "cross_layer_joined"`），并经 [`synthesizer_post.py`](../src/srs_agent/agent/synthesizer_post.py) 全链路透传；
     - [`drilldown_and_sql.py`](../src/srs_agent/tools/drilldown_and_sql.py) 新增 AST 级 `classify_sql_population_scope` 自动标注每条 SQL 指标作用域，并放行 `v_focus_cohort` / `v_focus_segment_window` 只读沙箱查询；
     - [`critic_gate.py`](../src/srs_agent/agent/critic_gate.py) 与 [`synthesizer.py`](../src/srs_agent/agent/synthesizer.py) **100% 删除 `_WEAK_FIELD_SUBSET_QUERY_RE`**（`src/` 命中数为 `0`，纳入 Gate A 静态审计），改为 [`focus_cohort.py`](../src/srs_agent/agent/focus_cohort.py) 字典驱动的字段无关 `detect_conditional_subset_query` + `resolve_metric_population_scope`，在 `preSinr < 5`、`usrRsrp < -105`、`taValue > 50`、`srsUeNiDb > -100` 四类物理列 **4/4 一致**触发跨层对齐引导或诚实作用域定界（不误污染合法 `FULL_MOUNT` 值）。
  2. **宏算子初筛雷达职责边界与结构化 `drilldown_candidates`（`OPT-07`）**：
     - [`anchor_detector.py`](../src/srs_agent/tools/anchor_detector.py)、[`window_decomposer.py`](../src/srs_agent/tools/window_decomposer.py)、[`t0_comutation_scanner.py`](../src/srs_agent/tools/t0_comutation_scanner.py)、[`stat_tools.py`](../src/srs_agent/tools/stat_tools.py)（`decision_stump_scan` / `co_moving_causal_scan`）与 [`stat_workflows.py`](../src/srs_agent/tools/stat_workflows.py)（`spf_audit` 残余未解释 OFF `> 5%`）在检出局部异常（单 `crnti` 异常、`ueSymPos×ktcIdx` / `bwpId` / `resourceId` 子维偏斜或高跳变伴随列）时统一输出结构化 `drilldown_candidates`（平稳无突变 `NO_SIGNIFICANT_MUTATION` 场景保持为空），由 Investigator 自主编写针对性自由 `run_sql` 完成深度闭环。
  3. **静态 Prompt 瘦身 `-43.6%`、`DEEP_DIVE` `deepseek-reasoner` 双档路由与 `0 B` 检查点清理（`OPT-08`）**：
     - [`investigator.py`](../src/srs_agent/agent/investigator.py) 将字节锁定 `build_static_system_prompt()` 从 `14,380` 字符瘦身提纯至 **`8,113` 字符（`-43.6%`）**，凝练为六步无线因果定位法、多粒度视图选型表、四条物理红线与四段式因果直出契约（保留既有测试契约标记）；
     - [`config.py`](../src/srs_agent/config.py) 新增 `llm_reasoning_model`（`SRS_LLM_REASONING_MODEL`，未配置时自动回退 `llm_model`）、`llm_reasoning_timeout_s = 120.0`（`SRS_LLM_REASONING_TIMEOUT_S`）及 `is_reasoning_model()`（支持 `deepseek-reasoner` / `deepseek-r1` / `o1` / `o3` / `o4-mini` / `qwq`），`run_investigator_step` 仅在 `DEEP_DIVE` 档路由推理模型，`STANDARD` 档与轻量微修维持默认对话模型；
     - [`llm/client.py`](../src/srs_agent/llm/client.py) 新增单次调用级 `model` / `timeout_s` / `preserve_intra_turn_reasoning` 与推理模型不支持采样参数（`temperature`/`top_p`/`presence_penalty`/`frequency_penalty`）自动省略；重构 `_sanitize_messages_native` **仅在最后一条 `role == "user"` 之后**的轮内 `assistant(tool_calls)` 完整保活 `reasoning_content`、自动剥离历史子轮，并加固 `_is_unsupported_tools_http_error` / `_is_unsupported_tools_gateway_body` 杜绝 HTTP 400 `Missing reasoning_content` 误降级 `native_tools -> json_codeact`；
     - [`harness_nodes.py`](../src/srs_agent/agent/harness_nodes.py)（`_trim_v70_checkpoint_messages` 覆盖全部收口与快退路径）+ [`graph.py`](../src/srs_agent/agent/graph.py)（`PRAGMA secure_delete=ON`）配合 `strip_reasoning_content_from_messages`，确保 `langgraph_checkpoints.sqlite` 落盘后 `reasoning_content` 残留 **`0 B`**。
  4. **会话级零拷贝动态焦点子集视图 `v_focus_cohort` / `v_focus_segment_window`（`OPT-09`）**：
     - [`schemas.py`](../src/srs_agent/schemas.py) 与新增 [`focus_cohort.py`](../src/srs_agent/agent/focus_cohort.py) 定义 `CohortRecipe`（`cohort_id` / `base_view` / `where_sql` / `anchor_window` / `key_grain` / `label` / `row_count` / `parent_cohort_id` / `narrowing_history`），提供 `validate_cohort_where_sql`（基于 `validate_where_fragment` 防注入）、跨步/跨轮渐进收窄 `narrow_cohort_recipe` / `update_plan_cohort_from_sql` 及 `FocusState 2.5` 正交话题归档与无损回切重激活；
     - [`duckdb_session.py`](../src/srs_agent/data/duckdb_session.py) 在 `open_session_duckdb` 接收 `active_cohort_recipe` 零拷贝挂载 `:memory:` 视图 `v_focus_cohort` 及（L1+L2 共挂时）跨层视图 `v_focus_segment_window`，并在 `Workspace Brief` 展示当前焦点子集定义与精确行数 `N`。
  5. **结构化三元组假设演进账本 `HypothesisLedger`（`OPT-10`）**：
     - 在 `InvestigationPlan` 新增 `HypothesisLedger`（`confirmed_chain`、`ruled_out_branches`、`open_questions`），替代原 `v70_synthesizer_node` 的 220 字截断摘要；跨轮自动提取去重合并并注入下轮动态上下文（对 `ruled_out_branches` 明确提示禁止无效重查），同步将 `ContrastAnchor`、`CohortRecipe`、`HypothesisLedger` 加入 `graph.py::_ALLOWED_MSGPACK_MODULES`（保持 5 节点拓扑与严格 msgpack `0 B` stderr）。
  6. **全仓 `<= 2,500L` 模块化瘦身解耦（`OPT-13`）**：
     - 保持 100% 向后兼容导出（含 PEP 562 零循环导入与测试 monkeypatch 兼容）、`ruff check --select F` 零错与零 `evals`/`scipy`/`numpy` 导入，将全仓所有超长核心文件拆解至 **`<= 2,500` 行** Gate A 硬上限以内（新增 **12** 个职责聚焦模块）：
       - 因果探针族（`causal_probes.py` `4,449L -> 1,057L`）：[`anchor_detector.py`](../src/srs_agent/tools/anchor_detector.py)（`2,159L`）、[`window_decomposer.py`](../src/srs_agent/tools/window_decomposer.py)（`961L`）、[`t0_comutation_scanner.py`](../src/srs_agent/tools/t0_comutation_scanner.py)（`929L`）；
       - 统计工具族（`stat_tools.py` `5,753L -> 2,055L`）：[`stat_confounders.py`](../src/srs_agent/tools/stat_confounders.py)（`1,876L`）、[`stat_workflows.py`](../src/srs_agent/tools/stat_workflows.py)（`2,221L`）；
       - 编排与焦点记忆（`memory.py` `2,133L`、`harness_nodes.py` 拆分、`v62_legacy_nodes.py` `2,511L -> 1,613L`）：[`focus_cohort.py`](../src/srs_agent/agent/focus_cohort.py)（`1,409L`）、[`v70_executor_node.py`](../src/srs_agent/agent/v70_executor_node.py)、[`v62_legacy_helpers.py`](../src/srs_agent/agent/v62_legacy_helpers.py)（`928L`）；
       - 核验 / 波形 / 报告 / 图表（`verifier.py` `3,271L -> 2,137L`、`waveform.py` `3,561L -> 1,892L`、`templates_by_intent.py` `2,969L -> 1,563L`、`chart_custom.py` `2,808L -> 1,650L`）：[`verifier_legacy.py`](../src/srs_agent/verifier_legacy.py)（`1,197L`）、[`waveform_extract.py`](../src/srs_agent/data/waveform_extract.py)（`1,723L`）、[`templates_l2_joint.py`](../src/srs_agent/reporting/templates_l2_joint.py)（`1,439L`）、[`chart_bar_scales.py`](../src/srs_agent/reporting/chart_bar_scales.py)（`1,207L`）。
- **Phase 2 验收门禁与最新离线测试基线**：
  - 新增 3 份 Phase 2 自动化套件并补齐 Gate A 全仓 `<= 2,500L` 守卫（共新增 **47** 项）：[`test_v72_gate_c_cohort_and_cross_layer.py`](../tests/test_v72_gate_c_cohort_and_cross_layer.py)（8 项）、[`test_v72_gate_d_reasoner_protocol.py`](../tests/test_v72_gate_d_reasoner_protocol.py)（31 项）、[`test_v72_opt07_drilldown_and_splits.py`](../tests/test_v72_opt07_drilldown_and_splits.py)（7 项），[`test_v72_gate_a_static_audit.py`](../tests/test_v72_gate_a_static_audit.py) 扩充至 **9 项**（含全仓 `.py <= 2,500L` 与 `_WEAK_FIELD_SUBSET_QUERY_RE` 清零硬校验）；
  - 至此 `v7.2` `Gate A ~ Gate E + OPT-07` 共计 **6 文件 69 项**，全量离线 `pytest -m "not live_deepseek"` 基线达 **527 项（48 个测试文件）**；`srs-agent validate` PASS、`evals/run_eval.py` **30/30**、`LANGGRAPH_STRICT_MSGPACK=true srs-agent eval-multiturn` **7/7（`0 B` stderr）**、`eval-holdout --mode mock` **30/30 + 30/30**、`eval-v71 --mode mock` **32/32 + 32/32**。

---

### V-76（设计基线增补）：Phase 2（`6d902ec`）收口四项设计裁定、两项物理边界补丁与 `OPT-16`（UDT vs CDT `CRNTI` 时空拓扑交叉核验）定稿

- **基线文档**：已合入 [`docs/13_V72_HARNESS_UNBINDING_AND_DEEP_MINING_SPEC.md`](./13_V72_HARNESS_UNBINDING_AND_DEEP_MINING_SPEC.md)（`OPT-16`、`Gate C/D` 扩充及**附录 B**）：
  1. **新增 `OPT-16`（`<2ms` `CRNTI` 时空并发度 0-LLM 预画像 + `UDT vs CDT` 双向交叉核验 + `treat_crntis_as_single_ue` 串联开关）**：
     - `v70_intake` 元数据快照自动计算多 `crnti` 活跃时间窗重叠率并区分 `SEQUENTIAL_HANDOFF_SINGLE_UE`（真 UDT 切换接力）、`CONCURRENT_MULTI_UE`（真 CDT 多终端同帧并发）与 `DOMINANT_UE_WITH_BACKGROUND`；
     - 补齐简写 `UDT / 单用户拉网` 词表并执行“文本声明 × 数据拓扑”交叉对齐：**真 UDT** 首步开启 `treat_crntis_as_single_ue=True` 全局串联检测跨 `crnti` 切换跳变（0 误拆、0 误弹 HITL）；**真 CDT 被误称 UDT** 时严禁强行合并伪造瞬移锯齿，直接按独立 `crnti` 分组呈现并置顶 `REFUTED` 前提纠偏（超大并发 CDT 触发 HITL 澄清），同步纳入 `Gate C` 对偶验收红线。
  2. **`V-76` 四项设计议题拍板与两项物理边界补丁（附录 B）**：锁定 `propose_conclusion` 草稿必填 + 最新未折叠步单份 `active_claims_digest`、`v_focus_cohort` `<1ms EXPLAIN` 真实绑定校验与受控初始化/缩窄、`Authoritative Cohort Precedence` 区分“同排行门槛收紧”与“单实体下钻”防误杀 + 匿名小样本 `boundaries`、`per-AMBR` `O(D)` 批量 SQL 与 `exclude_defaults=True` 紧凑落盘、双独立数据集挂载视图层 L2 `radio_slot` 周期校准及 Redline B `lu == ""` 离散量词/比例派生列白名单（已由 `4c9bf86` 落地四轨核心修复）。

---

### V-77（物理角色基线定稿）：基带“三级（小区/用户/资源）× 四类（开关/参数/双态状态/四类测量）”角色体系、`VALIDITY_STATE` 门控与 `OPT-17` 轮发重算锚定规范

- **对齐资产**：已同步落地 [`_concepts.yaml`](../knowledge_assets/field_catalog/_concepts.yaml)、[`signal_chain_ontology.yaml`](../knowledge_assets/field_catalog/signal_chain_ontology.yaml)、[`l1_srs/README.md`](../knowledge_assets/field_catalog/l1_srs/README.md)（新增 2.2b 决策树总表与五大铁律）及 [`docs/13_V72_HARNESS_UNBINDING_AND_DEEP_MINING_SPEC.md`](./13_V72_HARNESS_UNBINDING_AND_DEEP_MINING_SPEC.md)（新增 `OPT-17` 与 `Gate E` 核验线）：
  1. **确立基带控制块“三级 × 四类”统一分类树**：按 **小区级（`cell`）**、**用户级（`ue` 及空间流子维 `stream`）**、**资源级（`resource` 及波束/阵面/频域子维 `beam/antenna/rb`）** + **第 0 层记录/报文头** 规范全部字段归属；新增第 17 类物理角色 **`VALIDITY_STATE`（数据有效性与 Port DTX 前置门控状态）**，与特性生效输出标志 `FEATURE_FLAG` 彻底解耦。
  2. **锁定两条基带落盘与轮发视图聚合铁律（`OPT-17`）**：
     - **用户级/空间流级重算行锚定**：未凑齐全部端口/频段重算的其余 `resource` 行填无效值并在视图层过滤为 `NULL`，`v_l1_ue_sounding_round` 统一以 **`instBfSinrGain[0] IS NOT NULL`（即过滤后 `bfgain` 有有效值）** 定位重算有效行（替代原 `ARG_MIN` 取首行旧值与 `rf_p50` 淹没新重算值）；
     - **资源级 DTX 实测低值前置门控**：`resourceDtxStatus = 1 (DTX)` 时同行资源级瞬时测量填实测底噪低值而非固定哨兵，由 `VALIDITY_STATE` 驱动轮发视图与探针单独统计 `dtx_resource_cnt / dtx_ratio` 并在计算有效信道 `usrRsrp_round_dbm / usrRsrp_res_spread_db` 时前置隔离 DTX 行；同步明确 `v1.yaml` 三项纠偏（`preSinr` `resource->ue` 滤波、`preSinrUeCurr` `ue->resource` 瞬时、`postSinrPerUe` `UNMAPPED->stream/SINR` 及 `resourceDtxStatus->VALIDITY_STATE`）。

