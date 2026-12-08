# SRS Agent 设计与示例成果包修订记录（v6.0 → v6.1 专家评审全面加固版）

## 一、无线维护与 5G NR L1 基带维测专项升级（5 项）

1. **修复 SPF A/B 对照切片零样本死锁与补齐 `3×3` 三值异常象限（`knowledge_assets/features/spf.md`）**
   - 新增豁免总开关 `c1 (srsSpfSwitch=1)` 及受总开关连带置 0 状态位的同质物理切片 `ab_eligible_cohort`（并支持关开关组 Arm A 门限列为 `0/NULL` 时借用同小区 Arm B 门限中位数），根治 Arm A 因 `srsSpfSwitch=0` 导致 `expected_enabled` 恒为 `FALSE`（0 样本）的口径 Bug；
   - `anomaly_quadrants` 严格分离显式 `FALSE` 与缺失 `UNKNOWN`（新增 `unfilled_context_on`），杜绝将未补齐小区参数的正常生效行误判为 `unexpected_on_anomaly`。
2. **校准 `ueLayerNum` 真实基带语义（`knowledge_assets/field_catalog/l1_srs/v1.yaml`）**
   - 明确 L1 SRS 跟踪中的 `ueLayerNum` 为**终端 SRS 能力流数/互易总端口数**（合法值 `{1, 2, 4, 8}`，如 1T4R/2T4R 终端均为 `4`），而非 L2 537 实际调度流数（Rank），更新 `zh_name / aliases / notes` 防止一线问询与跨层联查歧义。
3. **补齐变带宽混杂剥离、抗单脉冲聚合、`symIdx` 大气波导指纹与 `sounding_round` 轮发去重定义（`docs/02`、`playbooks/*.yaml`）**
   - `check_confounders` 与变点/散点参考线新增 `freqUserRbNum`（剥离窄带跳频功率谱密度阶跃 6～9 dB 假象）、`ktcIdx`、`srsPeriod`、`compFlag=0` 服务态占比；
   - 统计与热力图并列 `P50`（稳态底噪）与 `P95 - P50`（脉冲毛刺度），防止单点强脉冲干扰绑架窗口线性均值；
   - `DrillLevel` 正式纳入 `sounding_round`（消除 1T4R 4 行 vs 2T4R 2 行权重放大偏差）与 `sym_rb`（`symIdx × RB` 热力图秒抓 5G TDD 大气波导 / Remote CLI 符号级递减指纹，散点图细视口叠加 `symIdx/14` 亚时隙偏移消重叠）。
4. **分小区实例 `(logicCellId, l2PhyCellInst)` + 半周期迟滞 `radio_slot` 回卷状态机（`docs/01`、`prototypes/etl_benchmark.py`）**
   - 按 `cell_key` 独立维护 SFN `1023 ↔ 0` 回卷并引入半周期迟滞与 `scs_khz` 参数化，彻底消除单文件多小区 TTI 块交错落盘引发的 `+20,480 slot (10.24s)` 误跳；秒级 `uwTime` 跨长静默缺口落入半周期歧义带时自动切分新 `domain_id`。
5. **新增 Code Agent 基带源码协同指南与实战案例 + 最大规格稀疏长数组规则（`docs/04_CODE_AGENT_COLLAB_AND_CASE.md`、`v1.yaml`）**
   - 新增独立 `04` 分册，沉淀 Code Agent 从基带 C/C++ 源码抽取定点 `Q` 格式 `scale / unit`（如 `taValue`、`srsMaxTmDelay`）、新增哨兵（严禁覆盖 `source=HUMAN`）及定位隐藏分支（如窄带最小 RB 门槛）的完整 SOP、提示词模板与两个端到端案例；
   - 明确并落地“CSV 表头按最大规格展开（如 `isRsrp[0..255]` 256 列）、实际按天线配置仅前 `rxAntNum` 列填值（如 64T64R 前 64 列有值、后 192 列为空 `NULL`）”的裁剪与 `build_clean_array_sql_expr` 安全清洗规范。

## 二、Agent 工程架构、安全沙箱与代码契约专项修复（6 项）

1. **`prototypes/etl_benchmark.py` 四大工程修复与 8 大系统坐标全落地**：
   - `read_csv` 设 `quote=''` 并淘汰 `ignore_errors` 静默丢行，原位标记 `CORRUPTED_ROW` 并打断相邻流控块，实现 `file_row_id` 100% 1:1 零偏移；
   - `detect_encoding_and_header` 增加正文高字节（`>=0x80`）抽样，根治纯 ASCII 表头把含中文 GBK 文件误判为 UTF-8 的缺陷；
   - Pass 1 全列扫空与未映射列数值类型推断合并为单次扫盘；
   - 完整生成 8 大系统坐标列，并在 ETL 阶段带护栏（含 `compFlag=0`、≤60s、ABAB 动态翻转自动禁用）预计算 `BRACKET_EQUAL` 小区参数补齐列与 `*_is_filled` 标记。
2. **跨层契约 `schemas.py`、`validator.py` 与全套 8 个 Playbook YAML 100% 闭合**：
   - 修复 `validator.py` 中 `not v.startswith("c")` 误跳过所有 `c` 开头字段（`codeUsrSpfFlag / compFlag / crnti`）的漏检 Bug；
   - 新增 `EvidenceType.BAR_CHART`、`ChartType.BAR`、统一 `DrillLevel / DataLevel`、`ChartSpec`（显式拆分 `normal / extreme / sentinel_top` 适配 ECharts 5 `large:true`）与 `CodeHandoffPayload`；
   - 补齐 `l1_srs/v1.yaml` 全部 `array_families` 的显式 `dtype`，并补全 `intent_matrix.yaml` 引用的全部 8 份 `playbooks/*.yaml`。
3. **受控只读 SQL 纵深安全沙箱（新增 `src/srs_agent/safe_sql.py`）**：
   - 静态拦截多语句、非只读关键字及 `read_text / read_csv / parquet_scan / glob / getenv` 等外部表函数，强制 `FROM/JOIN` 命中业务视图白名单；建完临时视图后立即执行 `SET enable_external_access = false;` + 独立守护线程 `con.interrupt()` 超时硬中断。
4. **防幻觉核验零误杀升级（新增 `src/srs_agent/verifier.py`）**：
   - 引入 `ToolArtifact.claimable_metrics` 供冻结态点选真实 `metric_path`，支持 `{{claim:id}}` 模板确定性回填、无线实体编号/协议常量豁免与 `partial` 覆盖精确比率拦截。
5. **日志前置结构化脱敏与 HITL 挂载漂移检测（`src/srs_agent/logging_ctx.py`、`schemas.py`）**：
   - 改为在 `json.dumps` 之前递归脱敏字典键名与字符串值并加线程锁保护，彻底消除转义引号 `\"` 被正则破坏导致的非法 JSON 行；新增 `compute_mount_config_hash` 拦截 HITL 挂起期间的参算数据集漂移。
