# FleetScale 物流分拨与路径匹配引擎 · 性能与容量工程（Performance & Capacity Engineering）

> **Task ID**: `fleetscale-logistics-perf-capacity-08025`
> **Domain**: 物流调度（Logistics Dispatch）
> **Type**: 性能与容量工程（Performance & Capacity Engineering）
> **Difficulty**: Expert（6 个强耦合瓶颈，预计资深工程师 8–12 小时）

**English summary.** `/app` holds a working but unscalable dispatch engine (pure Python 3.12 + SQLite, offline). Evolve it in place so it meets the capacity SLOs in M1–M6 while keeping its functional behaviour bit-for-bit identical. Exact counters (SQL statements, commits, pair comparisons, retained bytes, lock errors, oversubscribed bays, shed requests) matter more than wall-clock time.

---

## 1. 现状（Workspace Baseline）

| 文件 | 职责 | 生产瓶颈 |
|---|---|---|
| `fleetscale/db.py` | Schema、`connect()`、`init_db()`、`QueryProfiler` | 无复合索引；rollback journal；锁等待为 0 |
| `fleetscale/repository.py` | 调度读模型 | 每个包裹单独查询仓库/车辆/资费（N+1） |
| `fleetscale/matcher.py` | 包裹↔车辆贪心匹配 | O(P×V) 双层循环 |
| `fleetscale/allocator.py` | 枢纽月台（dock bay）预约 | 先读后写非原子；写锁横跨慢计算 |
| `fleetscale/cache.py` | 线路矩阵缓存 | 容量参数被忽略、永不淘汰、并发重复加载 |
| `fleetscale/importer.py` | 批量导入 manifest | 每行两次提交；重复行直接报错 |
| `fleetscale/capacity.py` | 准入控制 | 全部放行，无过载策略 |
| `fleetscale/engine.py` / `cli.py` | 门面与 JSON CLI | FIFO 处理，EXPRESS 被 STANDARD 洪峰饿死 |
| `fleetscale/models.py`、`config.py`、`scoring.py`、`routes.py` | 领域类型、配置、计费/可行性规则、线路展开 | **业务规则，语义不得改变** |

- `/app/data/fleetscale.db`：已按 v1 schema 生成的合成数据库（24 个仓、900 辆车、3000 个包裹）；`data/seed_data.py` 可重建它。
- `/app/tests_legacy/`：v1 功能回归测试，**优化后必须全部继续通过**。

### 1.1 单位与 Schema

坐标/距离为 0.1 km 整数（可为负），重量为 0.1 kg 整数，`ready_at`/`due_at`/`window_*`/`effective_from` 为计划日内的分钟，金额为整数分。

```text
warehouses(id PK, name, region, x, y, is_hot, dock_bays, reserved_bays, inbound_count, inbound_weight)
vehicles(id PK, warehouse_id, x, y, capacity, max_stops, speed, window_start, window_end, status)
tariffs(id PK, origin_region, dest_region, tier, effective_from, base_cents, per_unit_cents)
parcels(id PK, manifest_id, parcel_code, warehouse_id, dest_warehouse_id, tier, weight, x, y,
        ready_at, due_at, status, UNIQUE(manifest_id, parcel_code))
bay_reservations(id PK, ref UNIQUE, warehouse_id, bays, plan_json, status)       -- ACTIVE | RELEASED
assignments(parcel_id PK, wave_id, vehicle_id, pickup_at, eta, cost, tariff_cents)
```

不得删除或重命名现有表/列；可以新增索引。不得引入第三方依赖或网络访问。

### 1.2 全局约束

1. 既有公共函数/类的名称、参数顺序、默认值和返回结构保持兼容；返回的 dict 可以附加字段，但本文明确"恰好"的除外。
2. `repository`、`importer`、`matcher` 接收外部连接/对象时，**不得**替换该连接的 trace callback（`QueryProfiler` 与外部观测都依赖它），也不得私自打开旁路连接来隐藏查询。
3. 计数器必须如实反映所做的工作。
4. 时间敏感组件只使用注入的 `clock` 或显式传入的虚拟时间。

---

## 2. 目标与验收标准（Milestones M1–M6）

### M1：N+1 查询风暴与缺失复合索引（`db.py`、`repository.py`）

1. `connect(db_path, busy_timeout_ms=5000)`：返回的连接处于 WAL 模式，busy timeout 等于给定毫秒数，仍为 `isolation_level=None`、`sqlite3.Row`、允许跨线程使用。
2. 新增 `migrate(conn) -> dict`：把已有 v1 数据库**原地**升级，创建所需索引并置 `PRAGMA user_version = 2`，不改变任何业务数据。返回 `{"schema_version": 2, "migrated": bool, "indexes": [索引名, 升序]}`；首次升级 `migrated=True`，重复调用为 `False` 且不报错。`init_db()` 与 `DispatchEngine(...)` 打开数据库时必须自动完成升级。
3. **查询预算**（与行数、仓数无关）：
   - `fetch_dispatch_batch` ≤ 3 条 SQL
   - `fetch_available_vehicles` ≤ 2 条 SQL
   - `warehouse_load_summary` ≤ 4 条 SQL
4. **执行计划**：以上方法在升级后的库上发出的每条 SELECT，`EXPLAIN QUERY PLAN` 中不得出现对 `parcels`、`vehicles`、`tariffs` 的全表 `SCAN`（不走索引），也不得出现 `AUTOMATIC` 临时索引。只查询某些仓时，SQLite 的工作量不得随其他仓的包裹/车辆数增长。
5. **结果与 v1 完全一致**，包括这些边界：
   - 排序为（`TIER_RANK`, `due_at`, `id`），然后取 `limit`；`limit <= 0` 返回空。
   - `warehouse_ids=None` 表示全部仓；空集合表示没有任何仓；未知仓被忽略。
   - 资费取该线路、该 tier 中 `effective_from <= ready_at` 的最新版本（`effective_from` 相同则取最大 `id`）；该 tier 没有已生效版本时回退到 `STANDARD`；仍没有则 `tariff_id`/`tariff_cents` 为 `None`。
   - 目的仓可能不存在（历史脏数据）：该包裹仍须返回，`dest_region`、`tariff_id`、`tariff_cents` 为 `None`。
   - `home_vehicles` 为本仓 `AVAILABLE` 车辆数，可以为 `0`。

### M2：O(N²) 时空派单退化（`matcher.py`）

`SpatioTemporalMatcher(max_radius).match(parcels, vehicles) -> MatchResult`

1. 语义必须与 v1 逐字段一致：包裹按（`TIER_RANK`, `due_at`, `id`）依次处理；每个包裹在 `scoring.evaluate_pair` 判定可行的车辆里选 `(cost, distance, vehicle_id)` 字典序最小者；载重与停靠数在分配后立即累加，影响后续包裹；`alternates` 为当时排名第 2、3 的可行车辆；`unassigned` 保持处理顺序。
2. `max_radius` 可为任意非负整数；距离恰好等于半径、时间窗恰好相接都算可行。
3. `comparisons` 等于实际检查过的包裹/车辆对数（重复检查重复计数）。
4. **SLO**（车辆分布在远大于 `max_radius` 的地图上、班次覆盖全天）：
   - `comparisons <= 2% × P × V`；只按空间分桶不足以达标，需要同时利用时间窗
   - 密度不变、P 与 V 同时翻倍时，`comparisons` 增长 ≤ 2.6 倍
   - 1500×1500 规模下，CPU 时间不超过朴素双层循环的 1/4

### M3：热点仓锁争用与月台超订（`allocator.py`）

`BayAllocator(db_path, plan_fn=default_plan, busy_timeout_ms=5000, max_retries=5)`

1. `reserve(warehouse_id, ref, bays=1) -> {"status", "warehouse_id", "ref", "bays", "plan"}`：
   - `RESERVED`：`warehouses.reserved_bays` 与 `bay_reservations` 在同一事务中更新，永不超过 `dock_bays`。
   - `FULL`：容量不足，不产生任何写入，`plan` 为 `None`。若调用开始时已提交的状态就不足，不得调用 `plan_fn`。
   - `DUPLICATE`：`ref` 已存在（无论 `ACTIVE` 或 `RELEASED`），返回**首次**预约的 `warehouse_id`、`bays`、`plan`，不再占用月台。判定优先于 `FULL`；并发提交同一 `ref` 时恰好一个 `RESERVED`，其余 `DUPLICATE`。
   - 未知仓抛 `NotFoundError`；`bays < 1` 抛 `ValidationError`。
2. `plan_fn` 很慢，且可能自行访问数据库：执行它时**不得持有数据库写锁，也不得持有会阻塞其他 `reserve` 调用的进程内锁**（同仓或异仓均不得阻塞）。
3. 多线程、多个 `BayAllocator` 实例或多进程共享同一数据库时，仍须 0 锁错误、0 超订。
4. 锁等待必须有界：单次等待受 `busy_timeout_ms` 约束，失败后最多重试 `max_retries` 次（短退避），仍失败则抛 `LockRetryExhausted`。
5. `release(ref) -> bool`：恰好一次地归还月台，并发重复释放只有一个返回 `True`。
6. `metrics()` 返回 `reserved`、`rejected_full`、`duplicates`、`lock_errors`（重试耗尽、最终暴露给调用方的次数）、`retries`（重试次数）。
7. `close()` 关闭分配器打开的全部连接。

### M4：无界缓存 OOM 与缓存击穿（`cache.py`）

`RouteCache(loader, max_entries=512, max_bytes=16 MiB, ttl_s=900.0, clock=time.monotonic, sizeof=default_sizeof)`

1. **双重上限**：任何时刻留存条目数 ≤ `max_entries` 且 `sizeof` 之和 ≤ `max_bytes`，超限时按 LRU 淘汰（命中会刷新最近使用顺序）。单个值大于 `max_bytes` 时照常返回，但不缓存，也不因此淘汰其他条目。
2. **TTL**：自存入时起算；`clock() - 存入时间 >= ttl_s` 即过期；命中不续期。
3. **单飞（single-flight）**：同一冷 key 的并发请求只触发一次 `loader`，其余等待并共享结果。`loader` 抛出的异常传播给本次全部等待者，且不缓存，下一次请求重新加载。`loader` 执行期间不得阻塞其他 key 的命中或加载。
4. `invalidate(key) -> bool`（是否移除了已缓存条目）；`invalidate_where(predicate) -> int`，对每个已缓存条目以 `predicate(key, value)` 判定，返回移除数。**失效发生时仍在进行中的加载**，其结果可以返回给原等待者，但不得写入缓存；失效之后到达的请求必须重新加载。`invalidate_where` 无法判断进行中的加载，一律按受影响处理。
5. `stats()` 至少包含：`hits`、`misses`（发起加载的请求）、`coalesced`（搭车等待的请求）、`loads`（成功加载）、`evictions`（因上限淘汰）、`expirations`、`oversize`、`invalidations`（移除的条目数）、`entries`、`bytes`、`peak_bytes`（留存字节历史峰值）。

### M5：批量导入写放大（`importer.py`）

`ManifestImporter(conn, chunk_size=500).import_rows(manifest_id, rows) -> ImportReport`

1. `rows` 是任意可迭代对象，按 `chunk_size` 顺序切块，**每个有效块恰好一次提交**。必须流式处理：拉取下一块之前，上一块已提交；从 `rows` 取数时**不得持有写事务**（预约等其他写者要能在块间穿插）。
2. 效果等价于按顺序逐行处理以下规则，键为 `(manifest_id, parcel_code)`，块内与跨块重复同样适用：
   - 不存在 → 插入，`inserted`
   - 存在且载荷完全相同 → 不变，`duplicates`
   - 存在、载荷不同、状态为 `PENDING` → 覆盖载荷，`updated`
   - 存在、载荷不同、状态非 `PENDING` → 不变，`conflicts`

   新包裹 `id` 的先后顺序与首次出现顺序一致。载荷指 `importer.PAYLOAD_FIELDS`。
3. `warehouses.inbound_count` / `inbound_weight` 在同一事务内以**聚合增量**更新，每块每仓最多一条 UPDATE；覆盖载荷时要正确处理重量变化与换仓；不得触碰 `reserved_bays`。
4. `validate_row` 失败的记录使其**所在整块**回滚（零残留），后续块继续。`failed_chunks` 为每个坏块追加一项 `{"chunk_index", "row_index", "parcel_code", "error"}`：两个下标都从 0 开始，`row_index` 为整个输入中的位置，取块内第一条坏记录。数据库异常则回滚当前块并向上抛出。
5. `ImportReport`：`rows` 为读取总行数，`chunks` 为总块数（含坏块），`commits` 为已提交块数，其余计数只统计已提交的块。
6. 每个有效块的 SELECT ≤ 2 条；CPU 吞吐至少为逐行自动提交写法的 2 倍。

### M6：高峰限流、背压与统一容量预算（`capacity.py`、`engine.py`、`cli.py`）

**(a) `AdmissionController(rate_per_s, burst, warehouse_slots=64, express_slots=24, slot_retry_ms=1000)`**

- `admit(tier, warehouse_id, now_ms) -> Decision(admitted, status, code, reason, retry_after_ms)`，时间由 `now_ms` 驱动；桶初始为满（`burst` 个令牌），按 `rate_per_s` 连续补充（精确到 1/1000 令牌，不得有浮点漂移），上限 `burst`；`now_ms` 倒退按时间未前进处理。
- 每个请求消耗 1 个令牌，且**扣除后**余量必须不低于该 tier 的保留水位：`EXPRESS` 0%、`PRIORITY` 20%、`STANDARD` 50%（占 `burst` 的比例）。
- 令牌检查通过后再检查活跃槽位：每仓最多 `warehouse_slots`；非 EXPRESS 只能用到 `warehouse_slots - express_slots`。`release(warehouse_id)` 归还一个槽位，不会减到负数。
- 放行：`Decision(True, 200, "ADMITTED", None, 0)`。拒绝：`status=429`、`code="SHED_CAPACITY"`，`reason` 为 `"TOKENS"`（`retry_after_ms` 为使该 tier 可通过所需的最小整数毫秒数）或 `"WAREHOUSE_SLOTS"`（`retry_after_ms = slot_retry_ms`）。被拒请求不消耗任何令牌或槽位。
- 未知 tier 抛 `ValidationError`；线程安全。

**(b) `DispatchEngine`**

- `quote(...)` 结果与 v1 一致，可被多线程并发调用，冷线路只加载一次。`publish_tariff(...)` 之后，受影响线路的下一次 `quote` 必须反映新版本（注意 `STANDARD` 同时是其他 tier 的回退），而不受影响的线路保持缓存。
- `run_dispatch(...)` 的返回（包括 `digest`）与 v1 一致；除冷线路加载外，整个波次的 SELECT 数与包裹数无关；所有落库写入合并为一次提交。
- `run_peak(arrivals, manifest_id="PEAK") -> CapacityReport`，按虚拟时间回放：
  1. 到达按（`at_ms`, 输入顺序）排序。第 `t` 个 tick 覆盖 `[t*tick_ms, (t+1)*tick_ms)`，其间每个到达以自己的 `at_ms` 调用准入控制；放行者入队，拒绝者记入 `shed`。
  2. tick 结束时取出最多 `service_per_tick` 个，顺序为（`TIER_RANK`, `at_ms`, 输入顺序）；作为一次 `import_manifest` 导入，再以 `wave_id = f"{manifest_id}-T{t}"`、这些包裹所在的仓、`limit=service_per_tick` 执行一个波次，随后 `complete_wave`，并归还槽位。
  3. `completed` 指完成上述流程的请求；完成时刻为 tick 结束时刻，延迟 `<= express_sla_ms` 计入 `within_sla`（所有 tier 都统计）。直到到达与队列都为空。
- **SLO**：3 倍过载下，`EXPRESS` 的 `within_sla / offered >= 99%`，超额 `STANDARD` 被结构化拒绝，准入总量不超过 `burst + rate_per_s × 时长`。
- `capacity_report() -> CapacityReport`：引擎创建以来的累计视图，`run_peak` 返回的也是它。

**(c) `CapacityReport.to_dict()`** 至少包含：

```text
offered, completed                       int
admission      {tier: {offered, admitted, shed, completed, within_sla}}
express_sla_pct                          float，保留两位小数；没有 EXPRESS 到达时为 100.0
waves          int，run_dispatch 次数
sql            {statements, selects, commits}      引擎主连接，来自 QueryProfiler
matcher        {comparisons, parcels}              parcels 为送入匹配的包裹累计数
allocator      metrics() 的全部字段 + oversubscribed_bays
cache          stats() 的全部字段
importer       {rows, inserted, updated, duplicates, conflicts, chunks, commits, failed_chunks(坏块数)}
budgets        {max_selects_per_unit, max_commits_per_unit, max_comparisons_per_parcel,
                max_cache_bytes, min_express_sla_pct}
shed           [{parcel_code, tier, warehouse_id, at_ms, status, code, reason, retry_after_ms}]，按到达顺序
violations     [str]
within_budget  bool，violations 为空时为 True
```

`violations` 按下列固定顺序列出被突破的预算（`units = max(1, waves + importer.chunks)`）：

| 名称 | 触发条件 |
|---|---|
| `SQL_BUDGET` | `sql.selects > max_selects_per_unit × units + 3 × cache.loads` |
| `WRITE_AMPLIFICATION` | `sql.commits > max_commits_per_unit × units` |
| `MATCHER_BUDGET` | `matcher.comparisons > max_comparisons_per_parcel × matcher.parcels` |
| `LOCK_ERRORS` | `allocator.lock_errors > 0` |
| `BAY_OVERSUBSCRIPTION` | `allocator.oversubscribed_bays > 0` |
| `CACHE_BYTES` | `cache.peak_bytes > max_cache_bytes` |
| `EXPRESS_SLA` | `express_sla_pct < min_express_sla_pct` |

预算值来自 `EngineConfig`（`max_cache_bytes` 即 `cache_max_bytes`）。

**(d) CLI**（`python -m fleetscale.cli <cmd> --db <path> ...`，stdout 输出一个 JSON 对象，键排序）

- 保留 `init`、`summary`、`import`、`dispatch`、`reserve`、`quote`、`simulate-peak` 及其全部参数；领域错误继续输出 `{"error", "message"}` 并以退出码 `2` 结束。
- 新增 `migrate --db <path>`：输出 `migrate()` 的返回值，并使该库处于 WAL 模式。
- `simulate-peak` 输出完整的 `CapacityReport`；`within_budget` 为真时退出码 `0`，否则 `3`。

---

## 3. 跨模块耦合（为什么不能逐个孤立修复）

- **M1 → M3/M5**：WAL 与 busy timeout 是并发预约和导入穿插的前提，但仅设超时无法修复先读后写的超订。
- **M5 ↔ M3**：导入若在取数期间持有写事务，月台预约就会锁超时；两者都更新 `warehouses`，绝对值写入会互相覆盖。
- **M1 → M2 → M3**：批次顺序与 `id` 顺序决定匹配的平局结果，匹配结果决定每仓需要的月台数，月台满则整仓包裹 `deferred`。
- **M4 ↔ M1**：资费发布必须精确失效缓存线路；冷线路加载会计入 SQL 预算。
- **M6 → 全部**：准入控制限制进入 M1–M5 的负载，`CapacityReport` 用统一预算判定每个子系统。

## 4. 建议的自检方式

```bash
cd /app
pytest -q tests_legacy
python data/seed_data.py /tmp/demo.db && python -m fleetscale.cli migrate --db /tmp/demo.db
python -m fleetscale.cli dispatch --db /tmp/demo.db --wave-id demo --limit 200
```

---

## 5. 边界约定与契约补充（Contract Clarifications）

1. **老库原地升级与 `init_db()` 关系（M1.2）**：升级后的 `init_db()` 会直接建立 `schema_version = 2`（含索引与 WAL），因此对新调用 `init_db()` 生成的库再次调用 `migrate()` 会返回 `migrated = False`；对历史 `user_version < 2` 的 v1 老库首次调用 `migrate()` 则原地建索引、开启 WAL 并返回 `migrated = True, schema_version = 2`。
2. **多仓过滤查询的索引选择（M1.4）**：按 `warehouse_ids` 子集查询待派包裹或空闲车辆时，请确保查询计划始终命中以 `warehouse_id` 为前导列的复合索引，使扫描工作量严格仅与被查询仓库的数据量相关，而不随其他无关仓库的包裹规模增长。
3. **满载车辆剪枝与 `comparisons` 计数（M2.3）**：`used_stops >= max_stops` 的已满车辆在候选集枚举阶段即可直接跳过（无需调用 `distance()` 也不计入 `comparisons`）；`comparisons` 精确统计实际参与候选评估的距离/窗口检查对数（若同一车辆在多网格桶中被重复评估而未去重，则每次评估均会计数，故应按包裹对候选车辆去重）。
4. **未知仓库汇总（M1.5）**：`warehouse_load_summary(warehouse_ids=...)` 会忽略不存在的仓库 ID；当传入列表全部为未知仓库时返回空字典 `{}`。

评测环境离线、2 vCPU；请直接修改 `/app/fleetscale/`。
