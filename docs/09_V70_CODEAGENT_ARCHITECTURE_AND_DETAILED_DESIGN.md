# 09. BesaMaster v7.0-Lean 智能体架构与工程详细设计（定稿版）：SQL-First + 参数化统计工具 + 统一单环 CodeAgent

版本基线：**v7.0-Lean（QA Sign-off 定稿版，基于 `97d9676` 与评审修订规约全面收敛）**  
运行环境约束：**本地 Windows 单进程极速运行（零 Docker、零子进程冷启、零 OOM、零文件锁）** + **DeepSeek / 内网 OpenAI 兼容模型（2~4 次 LLM 低延迟控成本、双协议自动降级、KV Cache 静态前缀锁）** + **离线零 LLM 100% 确定性回退**  
关联测试与评测详设：[`docs/10_V70_CODEAGENT_TEST_AND_EVAL_DESIGN.md`](./10_V70_CODEAGENT_TEST_AND_EVAL_DESIGN.md)  

---

## 第 0 章 执行摘要、评审收敛决策与核心架构哲学

### 0.1 v6.2 现状复盘：为何需要向 CodeAgent 范式演进？

BesaMaster v6.2 已沉淀了高可靠的数据底座与安全防线（4,000 列 L1 SRS + L2 537 无损 ETL、`:memory:` DuckDB 安全视图、C++ `libpg_query` AST 沙箱 `safe_sql.py`、四层工作记忆 `M1~M4`、双 SQLite 物理隔离、`{{claim:id}}` 零幻觉核验器 `verifier.py`、异步 SSE 与 ECharts 5 工作台）。但在面对未见外场泛化问题（如实测探针 `G2~G5`）与多轮自由追问时暴露出 4 个结构性瓶颈：

1. **规划器空心化**：`harness_planner_node` 虽调用 `ContextAssembler` 装配上下文，但全程未调用 LLM 自主规划，仅按静态 `Playbook` 列表做 `if/elif` 硬编码工具派发，无法观察中间数据结果动态调整下一步查询。
2. **前置正则劫持与状态割裂**：`redlines.py` 积累了 1,433 行正则护栏，未知复合问法易被误判进 `DATA_AUDIT` 或 `5 步联合分析`（如 `G2`/`G3`、`V-53`），且多轮追问下偶发隐式丢弃 B 组数据集（`SOL-01`）。
3. **自由关系计算被锁死**：`safe_sql.py` 具备完整的三层只读 AST 安全防线，但此前仅执行 2 条硬编码语句；同时 `drilldown_and_sql.py` 在锁死外部文件访问前对全部 5 张视图做 `SELECT *` 全表物化，在 4,000 列宽表高频查询下存在严重内存瓶颈。
4. **差值计算与核验器张力**：`verifier.py` 严禁 LLM 心算加减法，当固定工具未预算出特定跨符号/跨时段差值（如 `G4` 中 `sym10 - sym13` 的前后半段变化）时，模型被迫放弃定量结论或误套相近指标。

### 0.2 v7.0-Lean 架构收敛核心决策（研发 × 测试联合评审定稿）

为在**本地 Windows 环境**与 **DeepSeek API 成本/延迟约束**下以最小复杂度交付 **90%+ 自由度、100% 引擎级零幻觉与无偏差科学诊断**，v7.0-Lean 确立五大架构定稿决策：

| 架构维度 | 弃用方案（高风险/高复杂度） | v7.0-Lean 定稿方案 | 核心工程收益 |
| :--- | :--- | :--- | :--- |
| **1. 计算执行核心** | 本地 Windows `spawn` Python 沙箱 + 自研 CPython AST 黑白名单 + 手写统计脚本 | **SQL-First（受控自由 DuckDB SQL + `rf_*` 防偏差宏 + AST 按需列裁剪物化） + `run_stat_tool`（6 大参数化确定性统计原语）** | **0 CPython 逃逸面、0 子进程冷启（省 1.5~3.5s）、0 宽表全量物化 OOM、研发周期缩短 50%** |
| **2. 路由与状态机** | 在线 Node 1 独立 LLM 分类 + 在线 `FAST_TRACK` 自然语言白名单 + 中途跨轨升级 | **在线统一单环**：`Node 1 (intake_guard)` 100% 0-LLM（仅处理 `RL-1~3`、`Tier-0` 纯事实复用与显式按钮参数），**所有在线自然语言提问 100% 进入唯一主脑 `investigator_agent`** | **直省 1 次串行 LLM（省 4~6s），彻底根除白名单误劫持与 `SOL-01` 双臂状态割裂** |
| **3. 证据与零幻觉边界** | 允许 LLM 在脚本内手填 `emit_claim(key, value, is_exact_ratio)` | **100% 引擎级单向真相**：所有 `ClaimableMetric` 仅由 DuckDB SQL 结果集（限 Top-12）或 `run_stat_tool` 引擎自动生成，**严禁 LLM 手填数值**；AST 层直接拦截 `dBm` 功率列裸 `AVG()`；差值列在 SQL `SELECT` 内直出 | **真正守住 `verifier.py` 零幻觉底线，同时根治 `G4` 口算冲突与 `dBm` 算术平均失真** |
| **4. 反偏差门禁与时延** | 每轮默认串联独立 `Skeptic Critic` LLM（总计 6~12 次 LLM，35~80s） | **日常 `STANDARD` 默认 0-LLM `Layer A` 科学不变量门禁（< 5ms）**，整轮收敛至 **2~4 次 LLM（P50 ≤ 12s，P95 ≤ 22s）**；独立 `Skeptic Critic` 仅在用户主动开启 `DEEP_DIVE`（深度审计）时触发 | **端到端耗时压降 50%+，DeepSeek KV Cache 前缀命中率 ≥ 65%** |
| **5. 研发与测试顺序** | 先写完全部代码再补评测集 | **Phase 0 测试先行**：开工前先冻结 30 题 Holdout 盲测基准（`OM-01~20` + `BT-01~10`）与独立 DuckDB Ground-Truth 自动评测器，每日以实网真值分数驱动阶段签收 | **杜绝“单测全绿、外场撞墙”** |

### 0.3 “受控自由 SQL + 参数化统计工具”的黄金分工与五重控制机制

v7.0-Lean 并非在“死板模板”与“放任自由 SQL”之间二选一，而是建立严格职责分工：
- **`run_stat_tool`（固定算法骨架 + LLM 填参 + 直接走 `TEMP VIEW` 零复制）**：承接公式复杂、易产生统计偏差的专业射频与非参数检验流程（双组 Mann-Whitney/KS/Bootstrap 对比、6 维混杂体检、通用阈值树桩挖掘、双小区 DiD 因果扫描、64 天线长数组按 `rxAntNum` 流式截断、成熟领域复合工作流）。
- **`run_sql`（标准 DuckDB SQL 语法自由 + 五重确定性铁笼控制）**：承接无法预先穷举的长尾多步 CTE 差值（如 `G4`）、跨层自由 `JOIN`/Top-N（如 `G2`）、多条件切片（如 `G3`）与 What-If 条件聚合反事实估算（如 `G5`）。其“受控”精确锁定 5 道边界：
  1. **控安全与内存**：C++ AST 只放行单条只读 `SELECT/WITH` → **AST 按需提取引用表与列做极窄物化（<2MB, <20ms）** → `SET enable_external_access = false` 物理断盘 → `15s` 超时 `con.interrupt()` 强中断；
  2. **控脏数据口径**：禁止查裸 Parquet，仅允许查预清洗视图（流控坏行已剥离、字典与会话哨兵已置 `NULL`、`role_arm` 与 `crnti→ambr` 已自动绑定）；
  3. **控射频物理量纲**：预注册带防溢出保护的 `rf_dbm_mean`/`rf_p50`/`rf_p95`/`rf_iqr` 宏；AST 检测到对 `dBm` 绝对功率列调裸 `AVG()` 直接阻断并回传改写指令；
  4. **控报错收敛**：缺列 `Binder Error` 自动匹配真实表头返回 Top-5 相似列名辅助 1 步自修；同类错误满 2 次立即熔断降级；
  5. **控上下文与证据真相**：返回超过 15 行时仅取排序前 12 行由引擎自动注册 `ClaimableMetric 2.0`（自动注入流控 `partial` 与样本量 `N`），其余通过 `verifier.py` 严禁裸数字上报告。

---

## 第 1 章 v7.0-Lean 全景架构、功能、数据流、对话流与运行时视图

### 1.1 总体四层架构视图（System Architecture View）

```mermaid
flowchart TB
    subgraph L4["Layer 4: Web 工作台与异步 SSE (EXTEND)"]
        API["FastAPI + TurnExecutionHub\n支持 effort_tier (STANDARD / DEEP_DIVE) 与 explicit_shortcut"]
        SPA["单文件 SPA 工作台\nSQL/统计折叠轨迹 + Claim 溯源气泡 + 下一步深挖芯片"]
    end

    subgraph L3["Layer 3: LangGraph v7.0-Lean 统一单环引擎 (SLIMMED)"]
        N1["Node 1: intake_guard (100% 0-LLM 硬入口, <5ms)\nRL-1~3 硬快路 / Tier-0 纯事实零重算 / 显式快捷按钮\n0-LLM 事实抽取 + A/B 双臂常驻锁定 (根治 SOL-01)"]
        N2["Node 2: investigator_agent (唯一在线规划主脑)\n静态 System 前缀锁定 KV Cache + 双协议自适配\nStep 1 声明前提 & 并行查数 -> Step 2 下钻/绘图/收口 (2~4 次 LLM)"]
        N3["Node 3: deterministic_tool_executor\n6 大确定性安全原语 + AST 列裁剪物化 + 引擎单向 Auto-Claim"]
        N4["Node 4: anti_bias_gate\nLayer A: 0-LLM 科学/射频不变量 (<5ms, 默认必跑)\nLayer B: 独立无锚定 Skeptic Critic (仅 DEEP_DIVE 启用)"]
        N5["Node 5: verifier_synthesizer\nClaimableMetric 2.0 + verifier.py 零裸数字核验 (Verify-Repair <= 2)"]

        N1 -->|"RL-2/3 快路"| N5
        N1 -->|"RL-1 / Tier-0 / 显式按钮 / 离线回退"| N3
        N1 -->|"全部在线自然语言提问 (100% 统一入口)"| N2
        N2 <-->|"Loop 1: <= 5 步 SQL/统计工具迭代"| N3
        N3 -->|"快路/离线完结"| N4
        N2 -->|"propose_conclusion (含结构化 premise_verdicts)"| N4
        N4 -->|"Loop 2: LOOPBACK (最多 1 次)"| N2
        N4 -->|"PASS / BUDGET_FREEZE"| N5
        N5 <-->|"Loop 3: Verify-Repair <= 2"| N5
    end

    subgraph L2["Layer 2: 6 大高自由度安全原语 (100% 主进程确定性执行)"]
        P1["1. discover_workspace\n4000列语义搜索 + 覆盖率 + 样例值"]
        P2["2. load_skill\n按需加载无线诊断 SOP Skill"]
        P3["3. run_sql\nC++ AST + 按列裁剪物化 + rf_* 宏 + 禁 dBm 裸 AVG + Top12 Auto-Claim"]
        P4["4. run_stat_tool\n6 大参数化算子: 双组检验/混杂/树桩/因果/长数组/复合流"]
        P5["5. emit_chart\nSQL/统计结果 -> 通用 ECharts 5 ChartSpec"]
        P6["6. request_clarification\nLangGraph 原生 interrupt() HITL"]
    end

    subgraph L1["Layer 1: 无损数据与隔离存储底座 (100% FREEZE 复用)"]
        DB["不可变分源 Parquet + :memory: DuckDB 预清洗视图\n(自动哨兵掩码 / rf_* 射频宏 / AMBR 1:1 投影)"]
        SQLITE["srs_agent.sqlite (业务与 M1~M4 记忆) + langgraph_checkpoints.sqlite"]
    end

    API --> N1
    N3 --> L2
    L2 --> L1
    N5 --> API
```

---

### 1.2 功能架构视图（Functional Architecture View）

全系统收敛为 **6 大正交功能域**，无任何子进程管理负担或冗余多轨路由：

```mermaid
flowchart TB
    subgraph D1["1. 交互与可观测工作台域 (Layer 4)"]
        F11["双源 M:N 数据集管理\n(L1 SRS + L2 537 导入/补挂/A-B 角色绑定)"]
        F12["双层对话与记忆条\n(精简 chat_summary + 右栏详尽报告 + M1/M2 实时编辑)"]
        F13["审计档位与流式轨迹\n(标准模式/深度审计切换 + SSE 实时 SQL/工具折叠卡片)"]
        F14["同源 ECharts 5 可视化\n(分面散点/热力/CDF/多面板 + 框选回查 + Claim SQL 溯源气泡 + 深挖芯片)"]
    end

    subgraph D2["2. 0-LLM 入口护栏与四层记忆域 (Layer 3: Node 1 & Memory)"]
        F21["0-LLM 硬红线直通\n(RL-1 框选回查 / RL-2 会话控制 / RL-3 超域拒答 / RL-4 时钟与SFN预解析)"]
        F22["0-LLM 事实抽取与 Tier-0 复用\n(确定性频段/拓扑/单终端抽取 + 同焦点纯事实补充零重算直通)"]
        F23["A/B 双臂常驻防丢锁 (SOL-01)\n(has_ab_arms=True 时强制常驻双臂挂载态与上轮对比摘要)"]
        F24["四层持久化工作记忆\n(M1 事实纠错链 / M2 焦点与假设账本 / M3 归档与跨计划关联 / M4 技能库)"]
    end

    subgraph D3["3. 统一单环调查主脑域 (Layer 3: Node 2 & LLM Client)"]
        F31["双协议多轮 LLM 客户端\n(原生 tools + JSON-CodeAct 自动降级 + KV Cache 静态前缀锁 + 成本熔断)"]
        F32["首步一体化规划\n(Step 1 同步声明隐含前提 + 并行派发 SQL/Skill/统计工具, 省 1 轮 LLM)"]
        F33["自修复与防空转判重\n(SQL 相似列 Top-5 纠错 / dBm 单位纠错 / 变焦感知判重 / CancelToken)"]
    end

    subgraph D4["4. SQL-First 与参数化统计原语域 (Layer 2: 6 Primitives)"]
        F41["受控自由 SQL 引擎 (run_sql)\n(C++ AST 白名单 + 按需表/列裁剪物化 + enable_external_access=false)"]
        F42["DuckDB 射频防偏差宏\n(rf_dbm_mean 防溢出线性功率均值 / rf_p50 / rf_p95 / rf_iqr + 禁裸 AVG)"]
        F43["参数化统计工具 (run_stat_tool)\n(双组显著性 / 6维混杂审计 / 任意条件阈值树桩 / 双小区DiD / 64天线流式截断)"]
        F44["数据侦察与渐进式 Skills\n(4000列语义检索 discover_workspace + 按需 SOP 披露 load_skill)"]
    end

    subgraph D5["5. 反偏差门禁与引擎级零幻觉域 (Layer 3: Node 4 & 5)"]
        F51["引擎单向 Provenance 2.0\n(仅 SQL 结果 Top-12 与统计工具可注册 Claim, 自动注入 partial 与样本量 N)"]
        F52["Layer A 0-LLM 科学不变量\n(区分描述与因果的混杂门禁 / 结构化前提极性比对 / 轮发去重 / 残余下钻)"]
        F53["Layer B 按需 Skeptic Critic\n(仅 DEEP_DIVE 开启, 隔离思维链挑刺辛普森悖论, 最多回环 1 次)"]
        F54["Verifier 双层核验与兜底\n(100% {{claim:cX}} 禁裸数字 <=2轮差量自修 + 确定性表格模板兜底)"]
    end

    subgraph D6["6. 无损数据底座与离线回归域 (Layer 1)"]
        F61["无损分源 Parquet ETL\n(编码探测 / quote='' 零偏移 / 保守流控截断 / 迟滞 radio_slot)"]
        F62["双 SQLite 物理隔离\n(srs_agent.sqlite 真值库 + langgraph_checkpoints.sqlite 自动增量裁剪)"]
        F63["离线确定性保活轨\n(is_live=False 100% 兼容既有 121 单测 + 30 单轮 + 7 多轮基准)"]
    end

    D1 --> D2 --> D3 --> D4 --> D6
    D3 --> D5 --> D1
```

---

### 1.3 端到端数据处理流视图（End-to-End Data Processing Flow）

本视图展示数据从**原始宽表 CSV** 到**零幻觉报告与图表**的 4 阶段流转，重点体现 **`run_sql` 按需列裁剪物化**（兼顾物理断盘安全与 MB 级极低内存）与 **`run_stat_tool` 零复制门牌直查** 的双通道协同：

```mermaid
flowchart LR
    subgraph S1["Stage 1: 无损入库 (不可变磁盘层)"]
        CSV["原始测试文件\nNR_SRS*.csv (~4000列)\nDest_T537*.csv (L2调度)"]
        ETL["无损 ETL\n流控截断 / 迟滞 radio_slot\n长数组拆分 arrays.parquet"]
        PQ["分源只读 Parquet\nmain.parquet\narrays.parquet\naudit.parquet"]
        CSV --> ETL --> PQ
    end

    subgraph S2["Stage 2: 内存预清洗语义视图 (源头去偏层)"]
        CFG["会话挂载与作用域\nrole_arm (A/B 常驻)\nScopeFilter + M1 哨兵剔除"]
        VIEW[":memory: DuckDB 预清洗视图 + rf_* 宏\nv_l1_srs_valid (哨兵->NULL + AMBR投影)\nv_l2_537_valid / v_segment_window\nv_audit_rows / v_l1_srs_arrays"]
        PQ --> VIEW
        CFG --> VIEW
    end

    subgraph S3["Stage 3: 双通道确定性计算 (零子进程 / 零 OOM)"]
        AST["run_sql 前置 C++ AST 解析\n1. 校验只读白名单 & 拦截 dBm 裸 AVG\n2. 仅提取引用表与引用列 (如仅3列)\n3. 按列裁剪物化 (<2MB) + 锁死硬盘访问"]
        SQL["受控自由 SQL 执行\nCTE / JOIN / NTILE / FILTER\n直接算出 delta / ratio 列"]
        STAT["run_stat_tool 参数化统计\n(where_sql 经 AST 校验后直查 VIEW)\n双组检验 / 混杂 / 树桩 / 64天线流式聚合"]
        VIEW --> AST --> SQL
        VIEW --> STAT
    end

    subgraph S4["Stage 4: 引擎单向造 Claim 与零幻觉呈现"]
        CLAIM["引擎自动生成 ClaimableMetric 2.0\n(严禁 LLM 手填 value!)\nSQL 限 Top-12 行 + 自动注入 partial & N\n落盘 ToolArtifact + ChartSpec"]
        VER["Node 5 + verifier.py\n{{claim:cX}} 100% 核验回填\n双层报告 + ECharts 5 + 原始行毫秒溯源"]
        SQL --> CLAIM
        STAT --> CLAIM
        CLAIM --> VER
    end
```

#### 数据流四阶段防偏差与内存安全契约表

| 阶段 | 核心机制 | 内存与延迟表现（5 万行 × 4,000 列基准） | 根除的偏差与风险 |
| :--- | :--- | :--- | :--- |
| **Stage 1 入库** | `quote=''` 1:1 行号对齐，流控坏行入 `audit.parquet`，长数组入 `arrays.parquet` | 离线一次性入库，查询期 0 写锁 | 杜绝行号错位与脏行混入业务统计 |
| **Stage 2 语义视图** | 动态挂 `TEMP VIEW` + 注册 `rf_dbm_mean`/`rf_p50`/`rf_p95`/`rf_iqr` 宏 + `crnti→ambr` 投影 | 仅元数据开销（`< 5ms`） | 源头自动过滤 `32767/65535/-32768` 哨兵；防止 `10^(x/10)` 正大值 `Inf` 溢出 |
| **Stage 3 受控计算** | `run_sql`：**AST 按需提取引用表+列极窄物化**后锁死 `enable_external_access=false`；`run_stat_tool`：校验 `where_sql` AST 后流式直查视图（**严禁物化 `v_l1_srs_arrays`**） | 单次 `run_sql` 物化内存从 ~800MB 降至 **`< 2MB`（`< 20ms`）**；长数组流式扫描 `< 30MB` | 彻底消除 Windows 512MB/1GB OOM 与文件越权读取；拦截 `dBm` 裸算术平均 |
| **Stage 4 证据交付** | 引擎单向从结果行提取 `ClaimableMetric`（`>15` 行自动截断前 12 行防膨胀），自动打标 `coverage_status` 与 `sample_size` | `SqliteSaver` 检查点仅存 `ArtifactRef` 指针（`< 64KB`） | 杜绝 LLM 伪造 Claim、漏传流控 `partial` 标记、以及 `G4` 差值心算幻觉 |

---

### 1.4 端到端对话处理流视图（End-to-End Conversation Processing Flow）

#### 1.4.1 单轮对话处理时序图（0-LLM 入口 + 2~4 次 LLM 统一单环）

```mermaid
sequenceDiagram
    autonumber
    actor User as 无线专家 (SPA/CLI)
    participant Hub as TurnExecutionHub (SSE)
    participant N1 as Node 1: intake_guard (0-LLM)
    participant N2 as Node 2: investigator_agent
    participant N3 as Node 3: tool_executor
    participant N4 as Node 4: anti_bias_gate
    participant N5 as Node 5: verifier_synthesizer
    participant DB as 双 SQLite 持久化

    User->>Hub: POST /turns (question, effort_tier, explicit_shortcut)
    Hub->>DB: 毫秒前置写 status='RUNNING' 并绑定 CancellationToken
    Hub-->>User: SSE turn_started

    Hub->>N1: 进入 0-LLM 统一入口 (<5ms)
    N1->>DB: 加载 M1/M2/M3 工作记忆 + 挂载集 (检测 has_ab_arms)
    N1->>N1: 0-LLM 确定性事实/时钟/SFN 预解析 + 常驻锁定 A/B 双臂上下文

    alt 0-LLM 极速直通 A: RL-2 会话控制 / RL-3 纯超域拒答
        N1->>N5: 0-LLM 直接生成确定性响应
    else 0-LLM 极速直通 B: RL-1 框选回查 / Tier-0 纯事实复用 / explicit_shortcut 按钮 / 离线模式
        N1->>N3: 直接执行确定性工具或复用既有同焦点 Artifact
        N3-->>User: SSE tool_started -> artifact_ready
        N3->>N4: 进入 Layer A 确定性验收
    else 在线统一单环主轨 (100% 在线自然语言提问)
        N1->>N2: 注入静态 System 前缀 (锁 KV Cache) + 动态工作区/记忆/双臂摘要
        loop Loop 1: 自主调查环 (常规 1~2 步, 硬上限 <= 5 步)
            N2->>N2: Step 1 同步声明隐含前提 + 并行规划原语 (native_tools / json_codeact 双协议)
            N2->>N3: 派发 discover / load_skill / run_sql / run_stat_tool / emit_chart
            N3-->>User: SSE sql_or_tool_started (展示折叠 SQL/算子参数)
            alt 命中 request_clarification (真实挂载歧义)
                N3-->>DB: interrupt() 冻结检查点 (含 mount_config_hash), 不提交草稿记忆
                N3-->>User: SSE hitl_interrupt -> WAITING_HITL
            else 确定性执行与引擎造 Claim
                N3->>N3: AST 校验 + 按列裁剪查数/统计 + 引擎单向注册 ClaimableMetric 2.0
                N3-->>User: SSE artifact_ready (含注册 Claim 数与耗时)
                N3-->>N2: 回传紧凑表格/统计摘要 (或相似列名/dBm 改写提示供 1 步自修)
            end
        end
        N2->>N4: propose_conclusion (含 conclusion_kind + 结构化 premise_verdicts + mining_leads)
    end

    N4->>N4: Layer A: 0-LLM 科学不变量审计 (<5ms, 区分描述性 vs 因果/优劣定性)
    opt 仅当 effort_tier == DEEP_DIVE 且预算充裕时触发 Layer B
        N4->>N4: 独立无锚定 Skeptic Critic (隔离思维链挑刺混杂与过度归因)
    end
    N4-->>User: SSE gate_evaluated

    alt 门禁打回 LOOPBACK (缺失必要混杂审计或前提极性冲突, 最多 1 次)
        N4->>N2: Loop 2: 携带精确补证指令回环
    else PASS 或 BUDGET_FREEZE
        N4->>N5: 移交引擎生成的 VerifiedClaim 表 + 边界披露
    end

    loop Loop 3: Verify-Repair 零幻觉核验 (<= 2 轮, 目标首轮直通率 > 80%)
        N5->>N5: 生成双层草稿 + verifier.py 强核验 {{claim:cX}} 零裸数字
        opt 检出未核验裸数字或非法占位符
            N5-->>User: SSE verifier_repair
            N5->>N5: 差量精简修复 (满 2 轮仍违规 -> 确定性表格模板保底)
        end
    end

    N5->>DB: 原子提交 M1/M2/M3 + Turn + turn_metrics (含 cache_hit_tokens) + 裁剪旧检查点
    N5-->>User: SSE mining_leads_ready -> done (报告 + 图表 + SQL 溯源气泡)
```

#### 1.4.2 多轮会话、A/B 双臂防丢（`SOL-01`）与四层记忆演进视图

```mermaid
flowchart LR
    T1["T1 (挂载 A/B 双臂): 对比两组干扰和吞吐\n[统一主脑: 2步 SQL+run_stat_tool]\n自动执行 audit_confounders\n创建 Plan_1, 常驻标记 has_ab_arms=True"]
    T2["T2: 为什么 B 组在 sym10 差值反而缩小了?\n[统一主脑 + SOL-01 双臂常驻锁]\n自动继承 A/B role_arm 与上轮摘要(绝不丢B组!)\n1条 CTE SQL 直接算出前后半段差值 Claim"]
    T3["T3: 101是4.9G小区, 302是2.6G小区\n[0-LLM intake_guard -> Tier-0 零重算]\n确定性写入 M1 永久背景事实\nRL-6 锁定当前焦点, 0-DuckDB 复核物理结论"]
    T4["T4: 筛出 1000M 用户若限制 Rank<=2\n预估两组 BLER 会变多少?\n[统一主脑: What-If 反事实 SQL]\nFILTER (WHERE schRank<=2) 一次算出双臂变化量\n生成下一步深挖建议芯片"]
    T5["T5: 回到前面 sym10 干扰问题,\n如果 101 改成 3.5G 呢?\n[归档重激活 + superseded_by 纠错链]\n4.9G 标 SUPERSEDED -> 激活 3.5G\n重激活历史焦点无损续挖"]

    T1 -->|"常驻 A/B 双臂 + ArtifactRef"| T2
    T2 -->|"复用焦点产物"| T3
    T3 -->|"共享 M1 + 双臂视图"| T4
    T4 -->|"M3 重激活 + M1 纠错链"| T5
```

---

### 1.5 本地 Windows 单进程极简部署与运行时视图（Runtime & Deployment View）

移除 Python 子进程沙箱后，v7.0-Lean 在本地 Windows 上保持**纯单进程架构**，无任何跨进程序列化开销、无 `JobObject` 兼容性包袱、无孤儿进程风险：

```mermaid
flowchart TB
    subgraph WIN["本地 Windows 10/11 主机 (零 Docker / 零子进程冷启)"]
        BROWSER["本地浏览器 (127.0.0.1:8080)\n单文件 SPA + ECharts 5 + SSE 流式面板"]

        subgraph PROC["唯一主进程: python.exe (srs-agent serve / Uvicorn + FastAPI)"]
            HUB["TurnExecutionHub\n会话互斥锁 + 256帧 SSE 环形缓冲 + CancellationToken"]
            GRAPH["LangGraph v7.0-Lean 统一单环编排器\nintake_guard(0-LLM) -> investigator -> executor -> gate -> verifier"]
            DUCK["按需 :memory: DuckDB 会话连接\n1. run_stat_tool: 直查预清洗 TEMP VIEW (列裁剪零复制)\n2. run_sql: AST 按列极窄物化 (<2MB) + enable_external_access=false\n3. 绑定 con.interrupt() (<50ms 毫秒级取消/超时强中断)"]
            LLM["InternalLLMClient\nnative_tools / json_codeact 双协议 + KV Cache 前缀锁"]
        end

        subgraph STORAGE["本地磁盘 workspace_storage/ (Windows 零文件锁)"]
            PQ["parquet/\n只读分源 Parquet (main / arrays / audit)"]
            ART["artifacts/\nToolArtifact JSON + ChartSpec + 离线 HTML"]
            BIZ["srs_agent.sqlite (WAL)\n资产 / 会话 / M1~M4 记忆 / turn_metrics"]
            CKPT["langgraph_checkpoints.sqlite (WAL + INCREMENTAL)\n仅存轻量指针, 轮末自动裁剪 <1MB"]
            KB["knowledge_assets/\nfield_catalog / playbooks / features / causal_graphs / skills"]
        end
    end

    DEEPSEEK["DeepSeek API / 内网兼容模型网关"]

    BROWSER <-->|"REST + SSE"| HUB
    HUB --> GRAPH
    GRAPH --> DUCK
    HUB -.->|"点击停止 / 15s超时 -> con.interrupt()"| DUCK
    GRAPH <--> LLM
    LLM <-->|"HTTPS"| DEEPSEEK
    DUCK -.->|"仅只读按列扫描, 零长驻句柄"| PQ
    GRAPH <--> BIZ
    GRAPH <--> CKPT
    GRAPH --> ART
    GRAPH --> KB
```

---

### 1.6 存量代码仓模块演进边界矩阵

| 模块路径 | 演进策略 | 具体变更内容与零回归承诺 |
| :--- | :--- | :--- |
| `src/srs_agent/data/duckdb_session.py` | **EXTEND（轻量）** | 打开连接时自动注册防溢出 `rf_dbm_mean` / `rf_p50` / `rf_p95` / `rf_iqr` 四个只读 SQL 宏；其余视图与 `ambr` 投影逻辑 100% 保持不变。 |
| `src/srs_agent/safe_sql.py` | **EXTEND** | 在既有三层 C++ AST 校验上新增：① 提取 AST 实际引用的视图集合与列名集合（供按需列裁剪物化）；② 联动字段字典拦截对 `dBm` 绝对功率列的裸 `AVG()` 调用并返回精确改写提示。 |
| `src/srs_agent/tools/drilldown_and_sql.py` | **EXTEND** | 升级 `run_safe_sql_tool`：① 将全表 `SELECT *` 物化改为 **AST 按需表+列裁剪物化**（彻底消除 4,000 列 OOM）；② 缺列报错自动返回 Top-5 相似列名；③ `>15` 行结果自动截断 Top-12 注册引擎级 `ClaimableMetric 2.0`（含 `coverage_status` 与 `sample_size`）。 |
| `src/srs_agent/tools/stat_tools.py` | **NEW** | 新增 `run_stat_tool` 参数化确定性统计工具（封装 6 大算子，复用既有 `data/metrics.py`、`data/waveform.py`、`data/joint_l1_l2.py` 与 `scipy`/纯 Python 统计实现；所有 `where_sql` 片段强制过 `safe_sql` AST 校验）。 |
| `src/srs_agent/tools/discover_workspace.py` | **NEW** | 新增统一工作区侦察原语（4,000 列关键词/语义匹配 + 字段量纲/哨兵详情 + 覆盖率与非空样例值）。 |
| `src/srs_agent/knowledge/skills.py` | **NEW** | 新增渐进式 Skill 加载器，零重构将既有 9 份 `playbooks/*.yaml`、`features/spf.md`、`causal_graphs/ta_anomaly.yaml` 映射为按需读取的 SOP Skills。 |
| `src/srs_agent/llm/client.py` | **EXTEND** | 保留 `chat_json` 100% 不变；新增 `chat_messages`（支持原生 `tools` 与 `json_codeact` 自动降级、`deepseek-reasoner` 兼容、`prompt_cache_hit_tokens` 采集）。 |
| `src/srs_agent/agent/investigator.py` | **NEW** | 新增统一在线主脑（静态 System 前缀锁定 KV Cache、Step 1 同步输出前提声明与并行原语调用、结构化 `propose_conclusion`）。 |
| `src/srs_agent/agent/critic_gate.py` | **NEW** | 新增 `anti_bias_gate`（Layer A `<5ms` 0-LLM 科学不变量 `INV-1~INV-6` + Layer B 仅 `DEEP_DIVE` 触发的独立无锚定 `Skeptic Critic`）。 |
| `src/srs_agent/agent/harness_nodes.py` & `memory.py` | **EXTEND** | 在线模式 Node 1 改为 0-LLM `intake_guard`（保留确定性事实抽取与 `Tier-0` 复用）；加固 `SOL-01`（`has_ab_arms` 双臂上下文无条件常驻）；`is_live=False` 100% 走既有离线路径，确保 121 项离线测试零回归。 |
| `src/srs_agent/reporting/chart_spec.py` & `synthesizer.py` & `verifier.py` | **EXTEND** | `chart_spec.py` 增加 `build_custom_chart_spec` 支持 SQL/统计表直接转 ECharts 5；`verifier.py` 零裸数字规则 100% 保持，增加 `ClaimableMetric 2.0` SQL/算子溯源元数据透传。 |

---

## 第 2 章 0-LLM 入口护栏、双臂防丢锁（`SOL-01`）与统一单环主脑设计

### 2.1 新增 Pydantic v2 核心数据契约（合入 `src/srs_agent/schemas.py`，全带默认值向后兼容）

```python
class EffortTier(str, Enum):
    """v7.0-Lean 用户可选推理与审计档位。"""
    STANDARD = "STANDARD"    # 默认：最多 5 步 SQL/工具，0-LLM Layer A 门禁，目标 2~4 次 LLM (8~16s)
    DEEP_DIVE = "DEEP_DIVE"  # 深度审计：最多 7 步 SQL/工具，开启 1 次独立无锚定 Skeptic Critic (18~35s)

class ConclusionKind(str, Enum):
    """候选结论性质分类（用于 P1-1 区分纯描述查询与因果/优劣定性，避免 INV-2 误伤）。"""
    DESCRIPTIVE_OBSERVATION = "DESCRIPTIVE_OBSERVATION"  # 纯描述性统计/分布/排行查看
    CAUSAL_ATTRIBUTION = "CAUSAL_ATTRIBUTION"            # 异常根因或因果机制归因
    AB_EVALUATION = "AB_EVALUATION"                      # 跨版本/跨组 A/B 优劣或收益评判
    FEATURE_GAIN_VERDICT = "FEATURE_GAIN_VERDICT"        # 特性生效正负增益定性

class PremiseVerdict(BaseModel):
    """P1-2 结构化用户隐含前提核验回执（0-LLM 确定性符号比对，彻底取代中文正则猜方向）。"""
    premise_id: str
    premise_text: str                                    # 如 "用户预设 B 组吞吐较 A 组下降"
    expected_direction: Literal["UP", "DOWN", "HIGHER", "LOWER", "EXISTS", "ZERO"]
    verified_claim_id: str                               # 绑定引擎实测差值/数值的 claim_id / metric_path
    actual_numeric_value: float | None = None            # 由引擎从 ClaimableMetric 自动回填核对
    verdict: Literal["CONFIRMED", "REFUTED", "INCONCLUSIVE"] = "CONFIRMED"

class ConclusionProposal(BaseModel):
    """investigator_agent 收口时提交给 Node 4 anti_bias_gate 的结构化提案。"""
    conclusion_kind: ConclusionKind = ConclusionKind.DESCRIPTIVE_OBSERVATION
    summary_points: list[str] = Field(default_factory=list)
    premise_verdicts: list[PremiseVerdict] = Field(default_factory=list)
    memory_facts_to_upsert: list[DomainFact] = Field(default_factory=list)
    next_mining_leads: list[dict[str, str]] = Field(default_factory=list)

class ClaimableMetric(BaseModel):
    """Provenance 2.0 引擎级单向可引用指标契约（兼容 v6.2 全部既有字段）。"""
    metric_path: str
    value: float | int | str | None
    unit: str = ""
    label: str = ""
    is_exact_ratio: bool = False
    coverage_status: Literal["complete", "partial", "assumed_complete", "unknown"] = "complete"
    # v7.0-Lean 引擎自动注入溯源字段（严禁 LLM 手填）
    provenance_kind: Literal["deterministic_tool", "sandbox_sql", "stat_tool"] = "deterministic_tool"
    sql_or_op_digest: str | None = None
    sample_size: int | None = None
```

### 2.2 Node 1：`intake_guard`（100% 0-LLM 硬入口与 `SOL-01` 根治方案）

在线模式下（`llm_client.is_live == True` 且未配置 `playbook_only`），Node 1 **不发起任何 LLM 请求**，在 `< 5ms` 内完成以下 4 件事：

1. **仅放行 4 类 100% 确定性 0-LLM 极速直通**：
   - `RL-1`：前端图表框选（`scope_override.slot_range` / `rb_range` 非空）或显式指定 `record_id=\d+` 回查原始行（`< 200ms` 直达 `explain_result`）；
   - `RL-2` / `RL-3`：纯会话控制指令（剔除哨兵/指派 A-B 角色）或纯域外物理关键词（无任何 L1/L2 域内锚点）；
   - `Tier-0` 纯背景事实陈述复用：0-LLM `extract_deterministic_domain_facts` 识别出输入为纯陈述句（如 `MT01 T4` `"101是4.9G小区，302是2.6G小区"`，无疑问词且无新时间窗），且当前 `M2.active_plan` 存在同作用域已核验产物 → 锁定原焦点直接复用历史产物进入合成；
   - **显式快捷按钮触发**：前端点击「5 步跨层联合分析」快捷按钮时，通过 API 显式字段 `explicit_shortcut="joint_5step"` 触发，**彻底废除靠自然语言正则猜测劫持用户提问的旧白名单**。
2. **其余 100% 在线自然语言提问统一路由至 `Node 2: investigator_agent`**！
3. **四层记忆 0-LLM 无损衔接（保活 `MT01~MT07`）**：
   - 保留 `RL-4` 墙钟时间与历史 `SFN` 事件锚点的 0-LLM 预解析，作为**参考提示（`preparsed_hints`）**注入主脑上下文；
   - 保留显式“回到全时段/取消时间过滤”（`RESET_SCOPE`）与“回到刚才 SFN...”归档计划重激活检索，同时允许主脑在 `propose_conclusion` 中补充提交 `memory_facts_to_upsert`。
4. **根治 `SOL-01`（多轮 A/B 双臂挂载防丢硬约束）**：
   - 只要当前已启用挂载集中同时包含 `role_arm == "A"` 与 `role_arm == "B"`（或启用了 2 份待对比数据集），置位 `state["has_ab_arms"] = True`：
     - 默认目标数据集列表强制锁定为 `[arm_a_id, arm_b_id]`（除非用户在本轮问句中显式点名“只看 A 组 / 只看 B 组 / 只看某数据集别名”）；
     - 注入主脑的首轮工作区摘要中强制高亮 `【当前为 A/B 双臂挂载会话：查询 v_l1_srs_valid / v_l2_537_valid 时请务必包含 role_arm 分组以完整保留 A/B 双组对照，严禁单边丢弃 B 组】`，并附带上一轮双臂核心 `ArtifactRef` 摘要。

### 2.3 Node 2：`investigator_agent`（静态前缀锁 KV Cache + 双协议容错）

1. **DeepSeek KV Cache 静态前缀逐字节锁定**：
   - `messages[0]`（`role="system"`）在单轮所有迭代步中 **100% 字节级恒定**，包含：
     - 无线物理与统计防偏差核心铁律（含：**凡比较差值/变化率/占比必须在 SQL `SELECT` 中直接算出 `delta`/`ratio_pct` 列**；功率列必须用 `rf_dbm_mean`/`rf_p50`）；
     - 6 大正交原语紧凑参数契约；
     - 轻量 Skill 目录索引（`< 250 Tokens`）。
   - 动态上下文（已启用数据集、行数/流控丢失概览、活跃列族速览、`has_ab_arms` 提示、`M1` 背景事实、`M2` 活跃焦点与可复用产物摘要、用户本轮问题）统一放入 `messages[1]`（`role="user"`）。
   - 后续每步仅在消息列表尾部追加 `assistant(tool_calls)` 与 `tool(result)`，**绝不修改前序消息字节**，确保第 2~5 步及 Node 5 稳定命中 DeepSeek 自动前缀缓存！
2. **双协议自适应容错（`InternalLLMClient.chat_messages`）**：
   - 默认走 OpenAI 原生 `tools` / `tool_calls` 协议；
   - 若服务端返回 HTTP 400 不支持 `tools`（如部分内网网关或特定推理模型）或 `tool_calls` JSON 连续解析失败，自动无缝切换至 `json_codeact` 结构化 JSON 信封协议完成剩余步骤，并在会话期内记住可用协议避免重复试错；
   - 原生兼容 `deepseek-reasoner` 的 `reasoning_content`（仅记入 `agent_trace.jsonl` 供排障，严禁混入报告正文）。
3. **2~4 次 LLM 收敛节奏**：
   - **LLM Call #1**：阅读预注入工作区概览 → 识别用户隐含前提（如有）→ **并行派发**首批原语（例如同时调用 `load_skill` + `run_sql`，或对简单观测 1 条 `run_sql` + `emit_chart` 一步到位）；
   - **LLM Call #2**：检视真实返回的统计数字 → 如发现异常子群或需显著性/混杂检验则补调 1 次 `run_stat_tool` / `emit_chart`，否则直接调用 `propose_conclusion` 收口；
   - **Layer A Gate**：0-LLM（`< 5ms`）校验通过；
   - **LLM Call #3（Node 5）**：基于引擎生成的 `claim_table` 输出双层 `{{claim:cX}}` 报告并一次通过 `verifier.py`。

---

## 第 3 章 六大确定性安全原语与 SQL-First 核心技术详设（Layer 2）

### 3.1 `run_sql` 四大硬核升级（安全、零 OOM、物理护栏、防膨胀 Auto-Claim）

#### 3.1.1 AST 驱动的按需表与列裁剪物化（解决 4,000 列宽表 OOM）

在 `safe_sql.py` 与 `drilldown_and_sql.py` 中重构沙箱执行流水线：

```python
@dataclass(frozen=True)
class ValidatedSqlPlan:
    clean_sql: str
    referenced_views: frozenset[str]          # AST 中实际引用的业务视图，如 {"v_l1_srs_valid"}
    referenced_columns: frozenset[str]        # AST 所有 COLUMN_REF / USING 中出现的标识符
    has_star_projection: bool                 # 是否存在裸 SELECT *
    top_limit: int | None                     # 顶层 LIMIT 数值（若有）
```

**执行期三步极速隔离协议**：
1. **禁止全表物化长数组**：`ALLOWED_VIEWS` 保持 `{"v_l1_srs_valid", "v_l1_srs_raw", "v_audit_rows", "v_l2_537_valid", "v_segment_window"}`，**严禁将 `v_l1_srs_arrays` 纳入 SQL 物化视图**（长数组统一走 `run_stat_tool(op="array_channel_stats")` 流式聚合）。
2. **按单抓药极窄物化**：
   - 仅遍历 `plan.referenced_views`（未引用的视图直接 `DROP VIEW`，0 内存消耗）；
   - 若 `not plan.has_star_projection`：取 `needed_cols = plan.referenced_columns & actual_view_cols`（忽略大小写对齐真实列名）；若为空（如 `SELECT COUNT(*) FROM v_l1_srs_valid`），仅投影单列 `SELECT dataset_id FROM {vname}`；否则仅执行：
     ```sql
     CREATE TEMP TABLE __mat_v_l1_srs_valid AS SELECT "ambr", "srsUeNiDb", "cell_key" FROM v_l1_srs_valid;
     ```
   - 若 `plan.has_star_projection`：当视图列数 `> 64` 且未指定 `LIMIT <= 50` 时，直接拒绝并提示 `"宽表包含 ~4,000 列，禁止无小 LIMIT 的 SELECT *，请显式指定所需列名（可先用 discover_workspace 查列名）"`；若带 `LIMIT <= 50`（明细抽样），则按 `LIMIT 50` 极窄行数物化。
3. **物理断盘后执行**：物化完成后立即执行 `SET enable_external_access = false;`，再在 `15s` 超时守护线程下运行 `plan.clean_sql`。实测 5 万行 × 4,000 列数据查 3 列时，物化内存 `< 2MB`、准备耗时 `< 20ms`，且物理断盘安全性 100% 不打折。

#### 3.1.2 DuckDB 原生 5G 射频防偏差宏与 AST 裸 `AVG(dBm)` 拦截

1. **会话初始化自动注入 4 个防溢出射频 SQL 宏**（`src/srs_agent/data/duckdb_session.py`）：
   ```sql
   -- 带物理合法区间 [-200, 100] dBm 保护，严防未登记正大哨兵 (如 32767) 触发 10^3276.7 DOUBLE Inf 溢出
   CREATE OR REPLACE MACRO rf_dbm_mean(x) AS (
       10.0 * LOG10(NULLIF(AVG(
           CASE WHEN TRY_CAST(x AS DOUBLE) BETWEEN -200.0 AND 100.0
                THEN POWER(10.0, TRY_CAST(x AS DOUBLE) / 10.0)
                ELSE NULL END
       ), 0.0))
   );
   CREATE OR REPLACE MACRO rf_p50(x) AS (QUANTILE_CONT(TRY_CAST(x AS DOUBLE), 0.50));
   CREATE OR REPLACE MACRO rf_p95(x) AS (QUANTILE_CONT(TRY_CAST(x AS DOUBLE), 0.95));
   CREATE OR REPLACE MACRO rf_iqr(x) AS (
       QUANTILE_CONT(TRY_CAST(x AS DOUBLE), 0.75) - QUANTILE_CONT(TRY_CAST(x AS DOUBLE), 0.25)
   );
   ```
2. **AST 层绝对功率 `dBm` 裸 `AVG()` 硬拦截**（`src/srs_agent/safe_sql.py`）：
   - 在 `_check_function_node` 遍历到 `function_name.lower() in ("avg", "mean")` 时，向下穿透 `CAST` / `TRY_CAST` / `COALESCE` 检查其直接参数列；
   - 若该列在 `KnowledgeCatalog` 中满足 `unit == "dBm"` 或 `physical_role in ("SIGNAL_POWER", "INTERFERENCE_NOISE")`（如 `usrRsrp`、`srsUeNiDb`、`isRsrp[0]`、`portFreqRsrpUser[0]`；注意保留对相对差值 `dB` 列的合法统计，避免误伤），抛出可自修提示：
     `UnsafeSqlError("物理量纲护栏拦截：绝对功率字段 'srsUeNiDb' (dBm) 禁止直接调用算术 AVG()，请改用线性域功率均值宏 rf_dbm_mean(srsUeNiDb) 或分位数宏 rf_p50(srsUeNiDb)")`。

#### 3.1.3 缺列相似匹配纠错与 Top-12 防膨胀引擎级 Auto-Claim（P0-2 & P1-3）

- **1 步列名自修**：捕获 DuckDB `BinderException` 中缺失的标识符，基于大小写不敏感子串 + 编辑距离在当前活跃视图列与 `v1.yaml` 别名中检索 Top-5 候选列（附中文名与单位）装入工具错误回执，不中断轮次。
- **引擎单向 Auto-Claim 与行数防膨胀（P1-3）**：
  - 仅对结果集前 `min(len(rows), 12)` 行的数值型度量列（自动跳过 `record_id`/`file_row_id`/`crnti`/`tti` 等身份坐标列）由引擎生成 `ClaimableMetric`；
  - 若 `len(rows) > 15`，工具回执顶部显式附加提示：`"查询共返回 {len(rows)} 行明细，系统仅自动将前 12 行注册为可引用 Claim；如需引用全局汇总指标，请编写 GROUP BY 聚合 SQL 并直接在 SELECT 中计算差值(delta)或占比(pct)。"`
  - 自动查询当前连接 `SELECT COUNT(*) FROM v_audit_rows`：若 `> 0`，对所有名称含 `pct`/`ratio`/`rate` 的比率型衍生列由引擎强制打标 `is_exact_ratio=True, coverage_status="partial"`，彻底不依赖 LLM 自觉传参！

---

### 3.2 `run_stat_tool` 六大参数化确定性统计原语契约

在 `src/srs_agent/tools/stat_tools.py` 实现，直接复用主进程既有科学计算底座，**所有传入的 `where_sql` / `group_a_where` / `group_b_where` / `target_condition_sql` 必须先拼装为 `SELECT 1 FROM {view} WHERE ({cond})` 通过 `safe_sql.validate_readonly_sql()` 校验后方可执行**（严防绕过沙箱）：

| `op` 算子名 | 核心入参（LLM 按需组合） | 确定性计算输出（100% 引擎自动注册 `ClaimableMetric 2.0`） |
| :--- | :--- | :--- |
| **`compare_groups`** | `view`, `metric`, `group_a_where`, `group_b_where`, `group_a_label="A"`, `group_b_label="B"` | 双组样本量 `n_a/n_b`、P50/P95/IQR、线性功率均值（若为 `dBm`）及双组差值 `p50_delta`/`mean_delta`、Mann-Whitney U 检验（含同秩 ties 修正 P 值）与 Cliff's delta 效应量、KS 双样本统计量、Bootstrap 中位数差 95% 置信区间（固定 `seed=42`）。 |
| **`audit_confounders`** | `view`, `group_col`（或 `group_a_where` + `group_b_where`）, `check_cols=default6` | 核查 `freqUserRbNum`、`bwpId`、`compFlag`、`rxAntNum`、`ueLayerNum`、`usrRsrp` 分桶在对比组间的分布偏移（标准化均值差 SMD / TVD 总变差距离），标记失衡混杂因子并自动记入 `state["audit_events"]` 供 Layer A `INV-2` 核验。 |
| **`decision_stump_scan`** | `view`, `target_condition_sql`（任意布尔异常条件，如 `"codeUsrSpfFlag=0 AND srsSpfSwitch=1"` 或 `"bler > 0.2"`）, `candidate_cols="auto"`, `top_k=5` | 泛化 `waveform.py` 信息增益与 Lift 树桩算法，对数值列与离散列自动扫描区分异常子集与正常子集的最强单维/双维阈值规则（输出最优切分点、异常组命中率、基线命中率、Lift 倍数与样本支持度），支持**任意指标异常深挖**。 |
| **`co_moving_causal_scan`** | `anchor_metric`, `wall_time_range=None`, `event_anchor=None`, `peer_cell_key=None` | 复用既有双小区 DiD 双重差分 + Lead-Lag 领先滞后交叉相关 + 离散开关翻转剥离 + 自动生成多面板同步因果联动图 `ChartSpec`。 |
| **`array_channel_stats`** | `array_col`（如 `"isRsrp"` / `"freqAntNi"`）, `where_sql="TRUE"`, `group_by=None` | 关联 `v_l1_srs_valid` 与 `v_l1_srs_arrays`，严格按每行 `rxAntNum` 有效长度截断并清洗 `-32768/65535` 哨兵，在 DuckDB 内流式聚合各天线通道/子带的中位数、极差、最弱离群通道索引与不平衡度（**零全表数组物化，可秒级抓出 64T64R 单通道掉电**）。 |
| **`domain_workflow`** | `workflow_id`: `"spf_audit"` \| `"joint_ambr_5step"` \| `"ta_causal_graph"` \| `"tdd_cli_scan"`, `where_sql="TRUE"` | 一键调用 v6.2 已千锤百炼的成熟领域复合分析（支持附加 `where_sql` 切片），完整保留 `sounding_round` 三层去重口径与 6 组 AMBR 联合对照能力。 |

### 3.3 其余四大配套原语契约

1. **`discover_workspace(query="", column_pattern="", source_types=["l1_srs","l2_537"], top_k=15)`**：
   - 在当前挂载数据集的**真实存在列**中联合检索列名正则、中文名、别名与物理角色，返回匹配的真实列名、DuckDB 类型、`unit`、`scale`、`sentinels`、`notes` 及 3 个非空实测样例值，同时返回数据集总有效行数、`v_audit_rows` 流控丢包行数、小区列表、`actual_time_range` 与 `AMBR`/`BWP` 离散取值，彻底消灭盲猜列名。
2. **`load_skill(skill_id)`**：
   - 按需读取 `knowledge_assets/` 下的无线诊断 SOP（`spf_audit`、`ab_comparison`、`tdd_cli_interference`、`ta_causal_graph`、`joint_l1_l2_ambr`、`changepoint_diagnose`），向主脑渐进披露必查防偏差项与推荐 SQL/`run_stat_tool` 组合范式。
3. **`emit_chart(chart_type, title, source_artifact_id | inline_sql, x_col, y_cols, facet_col=None, subtitle="")`**：
   - 升级 `chart_spec.py` 新增通用 `build_custom_chart_spec`，直接将前序 `run_sql` / `run_stat_tool` 产出的结果表（或内联受控聚合 SQL）渲染为标准 ECharts 5 `ChartSpec`（支持 `scatter`、`bar`、`cdf`、`heatmap`、`pie` 及分面 `facet_col`），每序列自动限流 ≤ 3,000 点并清洗 `NaN/Inf`，100% 兼容现有前端画布与离线 HTML 导出。
4. **`request_clarification(prompt, options)`**：
   - 仅当真实存在不可消解的用户意图歧义（如挂载 3 份数据集要求做 A/B 对比但未指定哪两份）时调用，触发 LangGraph 原生 `interrupt()` 冻结检查点并校验恢复时的 `mount_config_hash`。

---

## 第 4 章 反偏差门禁（`anti_bias_gate`）与零幻觉合成器（Node 4 & Node 5）

### 4.1 Layer A：0-LLM 确定性科学不变量门禁（`< 5ms`，每轮默认必跑）

完全由纯 Python 确定性代码在 `< 5ms` 内完成核验，零 Token 开销：

| 规则编号 | 检查对象 | 精确触发条件与纠偏规则（含 P1-1 / P1-2 修订） |
| :--- | :--- | :--- |
| **INV-1 流控覆盖率硬锁** | 全部 `ClaimableMetric` | 只要当前数据集 `v_audit_rows > 0`，引擎已自动将精确比率指标标为 `coverage_status="partial"`；Node 5 自动过滤其精确比率声明并在 `boundary_and_gaps` 强制披露流控丢包行数。 |
| **INV-2 区分性质的混杂门禁（P1-1）** | `ConclusionProposal.conclusion_kind` + `audit_events` | **仅当 `conclusion_kind in ("CAUSAL_ATTRIBUTION", "AB_EVALUATION", "FEATURE_GAIN_VERDICT")` 时**，强制检查本轮或同焦点复用记录中是否已执行 `audit_confounders` / `CONFOUNDER_CHECK` / `joint_ambr_5step`；纯描述性统计（`DESCRIPTIVE_OBSERVATION`，如“看看各小区 RSRP 中位数”）**直接放行不打回**！ |
| **INV-3 混合天线轮发去重门禁** | SPF / 特性生效占比查询 | 当数据集存在多种 `ueLayerNum`（如 1T4R 与 2T4R 混排）且汇报特性生效率时，必须包含 `sounding_round` 去重口径 Claim（可通过 `domain_workflow("spf_audit")` 或按 `(cell_key, crnti, radio_slot)` 去重 SQL 产出）。 |
| **INV-4 结构化前提极性核验（P1-2）** | `ConclusionProposal.premise_verdicts` | 0-LLM 纯数值符号校验：遍历 `premise_verdicts`，从引擎注册的 `ClaimableMetric` 读取 `verified_claim_id` 真实值——若 `expected_direction in ("DOWN", "LOWER")` 但实测 `delta > 0`（或反之），强制覆写 `verdict = "REFUTED"` 并在传入 Node 5 的合成载荷置顶注入 `【强制反迎合纠偏：实测数据与用户预设方向相反，首句必须明确纠偏！】`。 |
| **INV-5 小样本与双臂完整性核验** | `sample_size` & `has_ab_arms` | ① 任何被引用的核心分组 `sample_size < 10` 时自动追加小样本风险边界披露；② 当 `has_ab_arms == True` 且用户未显式限定单组，若本轮查询仅覆盖单一 `dataset_id` 且回环次数 `< 1`，触发 1 次 `LOOPBACK` 要求补齐 A/B 双臂联合查询（根治 `SOL-01`）。 |
| **INV-6 高残余未解释异常深挖引导** | `residual_off_ratio > 0.05` | 当特性审计检出满足全部已知条件仍未生效的残余样本 `> 5%` 且本轮尚未执行 `decision_stump_scan` 且剩余步数充裕时，触发 1 次 `LOOPBACK` 引导调用 `run_stat_tool(op="decision_stump_scan")` 自动挖掘隐藏门槛特征；若数据面仍无法闭环则自动封装 `CodeHandoffPayload`。 |

> **单次有界回环铁律**：Layer A 在单轮内最多触发 **1 次** `LOOPBACK_TO_INVESTIGATOR`；回环后若仍存在缺口，立即转为 `BUDGET_FREEZE` 将剩余缺口诚实写入 `boundary_and_gaps` 后进入 Node 5，**绝对杜绝死循环**。

### 4.2 Layer B：按需独立无锚定 `Skeptic Critic`（仅 `DEEP_DIVE` 档位启用）

- 日常默认 `STANDARD` 档位**完全关闭 Layer B**（0 额外 LLM 调用）；
- 仅当用户在前端/API 显式开启 `effort_tier="DEEP_DIVE"`（深度审计）且剩余时间 `> 25s` 时执行 1 次轻量调用（输出 `<= 250 Tokens`）：
  - **上下文无锚定隔离**：不传 `investigator_agent` 的推理过程，仅传「用户原问题 + 引擎 `claim_table` + `audit_events` + 候选结论摘要」，独立挑刺辛普森悖论、被动状态位因果倒置或遗漏子问；
  - 若检出重大漏洞且尚未回环过，触发唯一 1 次定点补证回环；否则将审慎提示并入报告边界与 `next_mining_leads`。

### 4.3 Node 5：零幻觉双层合成与可点击 SQL/算子溯源

- 100% 沿用 `verifier.py` 严格零裸数字 + `{{claim:cX}}` 占位符回填机制（`Verify-Repair <= 2` 轮差量精简修复）；
- 因所有差值、比率、分位数与统计检验值均已在 `run_sql` / `run_stat_tool` 中由引擎直接注册进 `claim_table`，预计首轮一次核验通过率 **> 85%**；
- 若极端情况下满 2 轮自修复仍未通过，触发**通用确定性表格保底模板**（直接按 `premise_verdicts` 纠偏头 + `claim_table` 核心核验指标表 + `boundary_and_gaps` 确定性拼装），确保 **100% 零裸数字幻觉、0 次 500 报错**；
- 前端工作台增强：SSE 新增 `sql_or_tool_step` 折叠卡片（可点开查看实际执行的只读 SQL 与耗时）；报告中每个已核验指标 Hover 气泡展示 `provenance_kind`、`sql_or_op_digest` 与有效样本量 `N=sample_size`；报告底部展示 2~3 个可一键点击续挖的 `next_mining_leads` 芯片。

---

## 第 5 章 测试先行研发路线图（Phase 0 ~ Phase 3）与性能/成本预算

### 5.1 四阶段渐进交付计划与 QA 强制签收门禁

| 阶段 | 预计周期 | 核心交付模块 | QA Sign-off 强制准出门禁（DoD） |
| :--- | :---: | :--- | :--- |
| **Phase 0：测试先行基准与 v6.2 收口** | **1~2 天**<br>*(写 v7.0 代码前必完)* | 1. 交付 30 题 Holdout 盲测集（`OM-01~20` 未见外场泛化集 + `BT-01~10` 偏差陷阱集）及独立 DuckDB Ground-Truth 自动校验器；<br>2. 修复 `SOL-01`（A/B 双臂上下文保持）并冻结 `v6.2-pilot` 基线分。 | 1. 离线 `validate` + 121+ pytest + 30 单轮 + 7 多轮 100% PASS；<br>2. 在 `97d9676` 上跑出 DeepSeek 实网初始基线分归档备查。 |
| **Phase 1：统一单环主脑 + 受控 `run_sql` 核心突破** | **1 周** | 1. `InternalLLMClient.chat_messages`（双协议降级 + KV Cache 静态前缀锁）；<br>2. 0-LLM `intake_guard` + 统一 `investigator_agent`；<br>3. `duckdb_session.py` 注册防溢出 `rf_*` 宏；<br>4. `safe_sql.py` & `drilldown_and_sql.py`：AST 按需列裁剪物化、禁 `dBm` 裸 `AVG()`、相似列纠错、Top-12 引擎单向 Auto-Claim；<br>5. `discover_workspace` + `load_skill`。 | 1. 存量全部离线门禁 + `STRICT_MSGPACK` 100% 绿；<br>2. **DeepSeek 实网盲测**：`OM-01~OM-20` 通过率跃升至 **≥ 85%**（`G2~G5` 4/4 全过）；<br>3. `STANDARD` 平均耗时 **≤ 15s**，Verify-Repair 触发率 **< 20%**；<br>4. 24+ 项 SQL 越权/大表 OOM/`dBm` 裸均值红队测试 100% 拦截。 |
| **Phase 2：`run_stat_tool` + 动态图表 + Layer A 门禁与工作台溯源** | **1 周** | 1. `tools/stat_tools.py`（6 大参数化确定性统计原语 + `where_sql` AST 校验）；<br>2. `chart_spec.py` 通用 `emit_chart` 动态分面/热力/多面板渲染；<br>3. `agent/critic_gate.py`（Layer A 0-LLM 科学不变量 `INV-1~INV-6`，含结构化 `premise_verdicts`）；<br>4. 前端 SPA SQL 折叠轨迹、Claim 溯源气泡与一键深挖芯片。 | 1. **DeepSeek 实网盲测**：`BT-01~BT-10` 偏差陷阱集通过率 **≥ 90%**，`OM-01~OM-20` 通过率 **≥ 90%**；<br>2. 浏览器 `1280×712` 实景验收动态图表、SQL 折叠步与 Hover 溯源；<br>3. 本地 Windows 连续 20 轮混合会话无 A/B 丢臂、零文件锁、内存平稳、Checkpoint `< 1 MB`。 |
| **Phase 3：可选深度增强（严格按净收益准入）** | **按需评估** | 1. `DEEP_DIVE` 档位独立无锚定 `Skeptic Critic` + KV Cache 深度调优；<br>2. *仅当 Phase 2 Holdout 盲测证明存在 SQL+`run_stat_tool` 无法表达的算法盲区时*：评估 OS/WASM 级强隔离 `run_python` 与带强制输入断言门禁的 `crystallizer 2.0`（P1-4）。 | 1. `DEEP_DIVE` P95 耗时 **≤ 40s**，零死循环；<br>2. 相比 Phase 2 盲测基线带来 **≥ +5pp** 可量化准确率净提升，否则不合入主干以保持架构极简。 |

### 5.2 DeepSeek 实网性能、成本与稳定性余量控制表

| 运行模式 | LLM 串行调用次数 | 本地 Windows 端到端时延目标 | KV Cache 前缀命中目标 | 单轮硬熔断护栏 | 异常/超时降级兜底 |
| :--- | :---: | :---: | :---: | :--- | :--- |
| **0-LLM 直通**（`RL-1~3` / `Tier-0` / 快捷按钮） | **0 ~ 1 次** | **0.2s ~ 3.0s** | N/A | 15s 超时 | 确定性模板零延迟交付 |
| **`STANDARD`（日常默认在线主轨）** | **2 ~ 4 次** | **P50 ≤ 12s / P95 ≤ 22s** | **≥ 65%** | `max_steps=5` / 单次 SQL `15s` / 同类错 `2` 次 | 已有 Claim 输出 `PARTIAL_BUDGET`；0 产物回退 v6.2 确定性引擎 |
| **`DEEP_DIVE`（手动开启深度审计）** | **4 ~ 7 次** | **P50 ≤ 22s / P95 ≤ 40s** | **≥ 70%** | `max_steps=7` / Critic 最多回环 `1` 次 / 总长 `90s` | 保留全部已核验 Claim + 诚实披露边界缺口 + `CodeHandoffPayload` |
