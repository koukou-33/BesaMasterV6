# 01. 数据底座、极速 ETL 与存储管理详细设计

版本基线：v6.1（Layer 1 独立子域详设：`quote=''` 行号 1:1 严格对齐 + 非 ASCII 正文编码探测 + 单趟 Pass 1 + 分小区迟滞 `radio_slot` + ETL 预计算 `BRACKET_EQUAL` 补齐 + 最大规格稀疏长数组清洗）  
适用范围：`src/srs_agent/data/`、`knowledge_assets/field_catalog/`、`prototypes/etl_benchmark.py`  
核心交付界面：向上层工具链提供**携带完整 8 大系统坐标与预补齐列的不可变 `file_id` 前缀 Parquet（主表 + 稀疏长数组附表）+ 每次查询按需构建的 `:memory:` DuckDB 临时安全视图 + SQLite 三表元数据与 ETL 审计日志**

## 1. 模块边界与性能目标

### 1.1 实测基准与性能目标

基于真实生产压测基准（34 个文件、6.4 GB、143.7 万行、约 3,907～4,186 列）：

* **严禁纯 Python 逐行逐列单元格循环**；所有百万行数据扫描、全空列裁剪、未映射列类型推断与流控窗口全部下沉至 **C 级字节流预扫 + DuckDB C++ 向量化单趟融合扫描 + 文件级多进程并发**，单文件耗时 **~15～25 秒**，34 文件（6.4 GB）并发总耗时 **3～5 分钟内**。

### 1.2 下游交付契约

1. **SQLite 核心元数据表**：
   * **`datasets`**：`(dataset_id PK, display_name, description, tags_json, source_types_json, scs_khz, status, created_at, updated_at)` —— 显式持久化子载波间隔 `scs_khz`（默认 `30`，兼容 `15 / 60 / 120`），`display_name` 随时可改，底层永锚定 `dataset_id`；
   * **`source_files`**：记录 `file_id`、探测编码、`total_rows / valid_flow_rows / short_rows / rejected_rows`、`cell_count / domain_count / segment_count`、预补齐计数及主附表 Parquet 路径；
   * **`sessions` & `session_datasets`** + **`etl_audit_logs`**（与 `logs/etl.jsonl` 双写）。
2. **分源不可变 Parquet**：`{file_id}_{stem}_main.parquet`（完整包含 8 大系统坐标列与小区级预补齐列）、`{file_id}_{stem}_arrays.parquet`（稀疏长数组附表）、`coverage_windows.parquet`。
3. **进程内缓存加速的 `:memory:` DuckDB 临时安全视图（Windows 零锁 + 多 Session 零串扰）**：
   * 每次查询或 `/api/drilldown` 启动独立 `duckdb.connect(":memory:")`，**进程内缓存 `(dataset_id, parquet_files_hash) -> unified_schema`** 免除重复解析多文件 Footer，且**仅对已配置哨兵或命中本会话 `exclude_values` 的列生成 `CASE WHEN` 遮罩表达式**（其余数百列直接投影），将百文件级建视图开销稳定压在 `< 15 ms`；
   * 挂载 3 个临时视图：`v_l1_srs_valid`（业务安全视图）、`v_l1_srs_raw`（未遮罩原始值视图）、`v_audit_rows`（流控截断、短行补空与损坏行原位审计视图）；
   * **安全锁死**：若供 `run_safe_sql` 执行用户/模型生成 SQL，建完视图后**立即执行 `SET enable_external_access = false;`**（详见 `src/srs_agent/safe_sql.py`）。

## 2. 混合输入路径、非 ASCII 编码探测与动态表头

1. **本地与 UNC/SMB 混合支持 + `file_id` 防同名覆盖**：UNC 路径单次流式拉取至本地临时目录入库后自动清理；每个文件基于规范化路径生成 8 位短哈希 `file_id` 前缀，彻底杜绝多子目录同名 `NR_SRS.csv` 覆盖。
2. **非 ASCII 正文联合编码探测（修复纯英文表头 GBK 误判 Bug）**：
   * L1 SRS 首行表头（`pos,uwTag1,...`）为纯 ASCII 字符，仅解码首行会导致含中文路径/备注的 GBK 文件 100% 误判为 UTF-8；
   * `detect_encoding_and_header` 同步扫描文件前 4 MB 及尾部 256 KB 收集含高字节（`>= 0x80`）的完整数据行，与首行拼接后依次验证 `utf-8-sig / utf-8 / gbk / latin1`；非 UTF-8 文件流式转码为 UTF-8 暂存后再喂给 DuckDB。
3. **动态 TLV 分段与大小写不敏感判重**：遇到 `tag` 列递增 TLV 段号；按 `name.lower()` 判重，首次保留标准名，重复列加 `tlv{k}_dup{n}_` 前缀，`tlv_idx >= 2` 的裸 `slot` 重命名为 `tlv{k}_slot`。
4. **核心白名单保护（永不裁剪）**：`uwTtiCnt1, uwDate, uwTime, logicCellId, symIdx, frmNum, subFrmNum, slotId, crnti, l2PhyCellInst, bwpId, freqUserRbStart, freqUserRbNum, ueLayerNum, selLayerNum, compFlag, resourceId, rxAntNum`。

## 3. 四步极速无损 ETL 流水线（`prototypes/etl_benchmark.py`）

```mermaid
flowchart LR
    S1["Step 1: 表头 + 高字节正文联合编码探测\n动态 TLV + 小写判重"] --> S2["Step 2: C 级短行预扫\nbytes.count(b',') 空行对齐"]
    S2 --> S3["Step 3 (Pass 1 单趟融合)\n全列非空 COUNT + 未映射列 DOUBLE/BIGINT 推断\n(单次扫描一步完成)"]
    S3 --> S4A["Step 4A (Pass 2A 主表)\nquote='' 零偏移 + 原位损坏断块 + 保守流控\n分小区迟滞 radio_slot + ETL BRACKET_EQUAL 预补齐"]
    S3 --> S4B["Step 4B (Pass 2B 稀疏长数组附表)\n裁除全空尾列 + 保留有效前 rxAntNum 列 → arrays.parquet"]
```

### 3.1 关键工程与数据正确性纪律

1. **`quote=''` + 原位损坏审计断块（根治 `ignore_errors` 跳行引发的全局 `file_row_id` 错位）**：
   * L1 SRS 数值 CSV 字段不含带引号内部逗号，DuckDB `read_csv` 强制设 **`quote=''`**（防止损坏行中的未闭合双引号吞并后续数十行）并以全列 `'VARCHAR'` + `null_padding=true, strict_mode=false` 读入，**绝不静默丢行**，确保 DuckDB `ROW_NUMBER() OVER ()` 与 Step 2 预扫的 `logical_row_id` **100% 严格 1:1 对齐**；
   * 若任一核心整型坐标键（`uwTtiCnt1 / logicCellId / symIdx / frmNum / subFrmNum / slotId / crnti`）原始文本非空但 `TRY_CAST(... AS BIGINT)` 为 `NULL`，原位标记 `csv_structure_status = 'CORRUPTED_ROW'` 与 `flow_status = 'INVALID_BLOCK_KEY'`，**既保留在审计视图的准确物理行号上，又强制置 `__is_new_block = 1` 打断相邻流控块**。
2. **Pass 1 单趟融合扫描**：将全列 `COUNT(col)` 与未映射标量/短数组候选列的 `COUNT(TRY_CAST(col AS DOUBLE)), COUNT(TRY_CAST(col AS BIGINT))` 合并为**单条 SQL 一次扫盘完成**，节省一整趟 200 MB 磁盘 IO，杜绝活跃数值列落盘为 `VARCHAR` 或 `DECIMAL`。
3. **保守 L3 流控截断语义（`first_bad_idx - 1` 规则）**：按 `(uwTtiCnt1, logicCellId, symIdx)` 划块（损坏行或缺键行强制断块），当块内第 `k` 行出现 `crnti` 缺失或损坏时，自 `first_bad_idx - 1` 起连带截断标为 `INVALID_FLOW_CTRL` 移出 `v_l1_srs_valid`。
4. **最大规格表头与动态有效列稀疏长数组策略（如 `isRsrp[0..255]`）**：
   * **基带导出物理规律**：CSV 表头固定按芯片最大规格展开（如 `isRsrp[0..255]` 共 256 列），实际数据行按基站天线配置仅有效列填值（例如 **64T64R 小区仅前 64 列 `[0..63]` 有数据，后面 `[64..255]` 列为空字符串 `NULL`**）；
   * **存储与查询双优化**：单规格 64T64R 文件在 Pass 1 自动检出 `max_active_pos = 63`，直接裁掉尾部 192 个全空列；同文件混合规格（如 64T64R 小区 + 8T8R 小区共存）时，8T8R 行在 `[8..63]` 自然存为 `NULL`，查询层统一使用 `build_clean_array_sql_expr`（先按 `rxAntNum` `list_slice` 截断上限，再 `list_filter` 剔除尾部 `NULL` 与元素级哨兵值），保证通道均值与天线不平衡度 100% 精确。

## 4. 分小区迟滞 `radio_slot` 时间轴、ETL 预补齐与异常分层

### 4.1 按 `(logicCellId, l2PhyCellInst)` 分区的半周期迟滞 `radio_slot` 状态机

单份基带 CSV 常包含多个小区/物理实例（`cell_key = logicCellId || '_' || l2PhyCellInst`）微乱序交错落盘的 TTI 块。若按全局文件顺序展开 SFN 回卷，在 `SFN=1023 ↔ 0` 交界处极易因跨小区交错误跳 `+1` 周期（10.24 秒）。v6.1 强制**按 `cell_key` 独立维护回卷状态机**并参数化 `scs_khz`：

```text
slots_per_subframe = scs_khz // 15                           # 30 kHz -> 2; 15 kHz -> 1
slots_per_frame    = 10 * slots_per_subframe                 # 30 kHz -> 20
cycle_slots        = 1024 * slots_per_frame                  # 30 kHz -> 20480 (10.24 s)
slot_in_cycle      = frmNum * slots_per_frame + subFrmNum * slots_per_subframe + slotId
radio_slot         = cycle_id * cycle_slots + slot_in_cycle
delta_us           = (radio_slot_b - radio_slot_a) * (1000 / slots_per_subframe)
```

* **半周期迟滞防抖**：同小区相邻记录 `delta_raw = curr_slot_in_cycle - prev_slot_in_cycle`：
  * `delta_raw < -cycle_slots / 2`（如 `20479 → 0`）：判定正常正向回卷，`cycle_id += 1`；
  * `-500 <= delta_raw < 0`：判定同小区 TTI 落盘微乱序，**保持 `cycle_id` 不变**，杜绝误跳 10.24 秒；
  * `delta_raw < -500`：基站时钟重置，**递增该小区的 `domain_id` 并重置 `cycle_id = 0`**。
* **秒级 `uwTime` 长缺口歧义保护**：当静默间隔 `>= 5s` 时结合墙钟推算跳过周期数；若间隔 `> 60s` 或因 `uwTime` 1 秒粒度抖动落入半周期歧义带（`abs(est_cycles - round(est_cycles)) > 0.25`），**直接切分新 `domain_id`**，严禁跨歧义缺口强拼连续时序。

### 4.2 ETL 阶段带护栏 `BRACKET_EQUAL` 小区参数预补齐

为彻底消除 `compute_stats`、`render_chart`、`run_safe_sql` 与前端 `/api/drilldown` 四处对小区级参数（`srsSpfSwitch / spfPreSinrThd / spfPreSinr3D4DThd`）的分母不一致，同时避免每次查临时视图重跑全表排序窗口函数，**`BRACKET_EQUAL` 补齐统一前移至 ETL Pass 2A 落盘**：
* 严格限定在同 `(dataset_id, cell_key, domain_id)`、`VALID_FLOW` 且 `compFlag = 0`（服务小区测量）样本内；
* 若同一连续时钟域内检测到某参数发生 `A → B → A` 动态翻转（ABAB 测试），自动禁用该域该列补齐；
* 仅当前后最近有效锚点同值且跨度 `≤ 60s` 时补齐，并同步落盘 `{col}_is_filled` 布尔审计列供报告透明披露补齐比例。

### 4.3 `ueLayerNum` 真实语义与异常分层纪律

* **`ueLayerNum` 业务语义明确**：L1 SRS 跟踪中的 `ueLayerNum` 指**终端 SRS 能力流数/总互易端口数**（合法值固定为 `{1, 2, 4, 8}`，如 1T4R 与 2T4R 终端均为 `4`），**而非 L2 537 实际调度流数（Rank）**；因此 `v_l1_srs_valid` 维持仅接纳 `VALID_FLOW` 且 `ueLayerNum ∈ {1, 2, 4, 8}` 的完整记录（异常值留存 `v_audit_rows`），同时在字典中严禁将其简称为裸“调度流数”。
* **列级哨兵遮罩与 `partial` 覆盖语义**：保持列级 `NULL` 遮罩不删同行正常列；发生流控截断的窗口标 `partial`，精确比率强制返回 `NULL`。

## 5. Layer 1 独立验收门禁

| 验收项 | 强制断言 |
| --- | --- |
| **性能与单趟融合** | 200 MB / ~4,000 列单文件入库 ~15～25 s；34 文件（6.4 GB）并发 < 5 分钟；单 worker `4GB` 无 OOM |
| **编码、引号与行号 1:1 对齐** | 纯 ASCII 表头 + GBK 中文数据行 100% 识别为 `gbk`；夹杂空行、短行与含未闭合引号的损坏行时，后续行 `file_row_id` 零偏移，且损坏行准确打断流控块并结合 `first_bad_idx - 1` 去尾 |
| **分小区 `radio_slot` 与预补齐** | 同文件双小区在 `SFN 1023 ↔ 0` 交错落盘零误跳 `+20480`；超过 60s 或半周期歧义缺口准确切分 `domain_id`；`BRACKET_EQUAL` 在 ≤60s 同值段准确补齐，在 `compFlag!=0` 与 ABAB 翻转段 100% 禁用 |
| **稀疏长数组与零锁隔离** | 256 列表头下 64T64R 仅存前 64 列、同文件 64TR+8TR 混排经 `rxAntNum` 清洗无尾部 `NULL` 污染；双 Session 并发查 `:memory:` 视图零串扰、Windows 零文件锁 |
