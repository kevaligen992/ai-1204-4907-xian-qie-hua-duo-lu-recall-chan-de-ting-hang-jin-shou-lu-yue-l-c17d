# 接口与算法契约规格 · flower_cold_recall

## 1. 模块边界与依赖图（DAG）

所有模块仅允许通过 `contracts.py`、`service.py` 或 `__init__.py` 跨模块交互：

```text
core.coldchain_db
 ├── vase_life_embargo (M4) ──[fingerprint]──> flight_route_gate (M3)
 ├── floral_query_matcher (M1) ─────────────> hybrid_flower_fusion (M2)
 ├── packing_quota_filter (M5) ─────────────────────────┐
 └── M2 + M3 + M4 + M5 ────> bouquet_recall_ranker (M6) ┼──> floral_drop_ledger (M7)
                                                          └──> order_reopen (M8)
       order_reopen (M8) 消费 M1/M2(via M6)/M3/M4/M5/M6/M7 与 core，仅通过
       contracts.py / service.py / __init__.py 暴露；上游模块不反向依赖 M8。
       别名包 post_hoc_embargo / sampling_embargo / confirmed_order_recall /
       order_reopen_disposition 仅 re-export M8 同一 facade。
```

## 2. 核心数学定义与容限

### 2.1 时点过滤与三路召回（M1）

- 严格时点过滤：仅保留 `parse_iso_utc_epoch(harvest_ts) < parse_iso_utc_epoch(query_ts)` 的批次与 `order_ts < query_ts` 的历史订单，确保历史查询的 IDF 词典与复购权重不受任何未来时刻写入影响。
- BM25 通道：对品种名、编号、颜色、等级及标签分词并构建中文双字 bigram，`IDF(t) = ln(1 + (N - df + 0.5) / (df + 0.5))`。
- 语义花期通道：归一化余弦相似度叠加受限花期裕度修正 `clip(0.12 * (base_vase_hours - min_vase_hours) / max(24, min_vase_hours), -0.25, 0.25)`。
- 复购协同通道：按半衰期 `half_life_days` 指数衰减 `exp(-ln(2) * age / half_life) * ln(1 + stems)`，区分本店直采与全局热度。

### 2.2 经验分位数校准、RRF 秩融合与稳定 LogSumExp（M2）

- 中位秩经验分位数：对同通道按 `(-raw_score, lot_id)` 排序，相同原始分共享平均零基秩 `r_avg`，`q = 1.0 - r_avg / (n - 1)`（单元素时 `q = 1.0`）。因仅依赖偏序秩，对任意常数 `c > 0` 缩放单路分数保持 `|delta| < 1e-12` 严格不变。
- 加权 RRF 与融合分：
  - `RRF(d) = sum_c w_c / (rrf_k + rank_c(d))`
  - `norm_rrf(d) = RRF(d) * (rrf_k + 1.0)`
  - `blended(d) = rrf_blend * norm_rrf(d) + quantile_blend * sum_c (w_c * q_c(d))`
- 极值平移 LogSumExp 与 Softmax：
  - `m = max_i(x_i / tau)`
  - `LSE(x; tau) = m + ln(sum_i exp(x_i / tau - m))`（差值 `<= -745` 时下溢安全截断为 `0.0`）
  - 相对 50 位 `Decimal` 参考实现绝对误差容限 `< 1e-9`。

### 2.3 半开时段归属与显式优先级裁决（M3 / M4）

- 所有时间戳统一归一化至 UTC 纪元秒（兼容 `Z` 与 `+08:00` 偏移）。
- 生效窗口均定义为半开区间 `[effective_from, effective_to)`，满足 `from_epoch <= ts_epoch < to_epoch`。
- M3 航线规则并发冲突按 `(priority DESC, severity DESC, rule_id ASC)` 仲裁，其中动作严重度 `SUSPEND=30 > DELAY_CAP=20 > ALLOW_CHARTER=10`。
- M4 禁售表在发布新版本前检查同 `lot_id` 活跃记录交集 `max(s1, s2) < min(e1, e2)`；若存在交集则拒绝激活并返回 `OVERLAP_CONFLICT` 及重叠起止时间，同时持久化至 `vase_embargo_conflicts`。

### 2.4 IPS 位置纠偏与指纹缓存失效（M6）

- 曝光倾向度：`propensity = max(propensity_floor, min(1.0, 1.0 / (exposure_rank ** ips_eta)))`
- 纠偏增益：`ips_boost = min(max_boost_ratio, 1.0 + debias_weight * (historical_ctr / propensity))`
- 最终可履约分：`final_score = blended_fusion_score * ips_boost * delay_factor`
- 缓存键：`SHA256(code_version, query_digest, policy_fingerprint, embargo_fingerprint, route_fingerprint, quota_fingerprint)[:24]`。任一上游版本表或超参变动即判定 `MISS_INVALIDATED` 并标明精确失效原因。

### 2.5 事后抽检禁售追溯边界、事实绑定与幂等补位（M8 `order_reopen`）

**业务对象**：`ConfirmedOrder`（已确认花单，含 `order_id / florist_id / dest_hub / query_text / preferred_colors / requested_stems / min_vase_hours / query_vec / confirmed_ts / stage ∈ {CONFIRMED, SCHEDULED, OUTBOUND, DELIVERED} / outbound_ts / lines[ConfirmedOrderLine]`）与 `SamplingEmbargoNotice`（事后抽检通知，含 `notice_id / embargo_version_id / lot_id / [effective_from, effective_to)` / `inspected_ts / issued_ts / decay_grade`）。通知在处置时同步发布为 M4 `EmbargoBatchVersion`（复用重叠拦截与指纹轮换；若 M4 返回 `OVERLAP_CONFLICT`，通知本身仍是追溯事实，边界计算不依赖 M4 发布成功）。

**覆盖取证（半开区间）**：对每条花单行 `(line, notice)`，仅当 `line.lot_id == notice.lot_id` 时计算花单履约暴露窗

```text
order_window = [confirmed_ts, outbound_ts | outbound_actual_ts)；
                未出库时右端取 max(as_of_ts, confirmed_ts + 1s)
```

与禁售窗 `notice_window = [effective_from, effective_to)` 的半开交集 `overlap = [max(s1,s2), min(e1,e2))`，`max < min` 才判定 `matched=true`，并把起止时间、重叠区间、双方窗口写入 `CoverageEvidence`。相邻窗口（端点相等）不产生覆盖，与 M3/M4 边界约定一致。

**可复核边界（两种口径 + 差异对照）**：

| scope_mode | 覆盖且未出库（stage ∈ CONFIRMED/SCHEDULED 且无实际出库时间 ≤ as_of） | 覆盖且已出库/交付 | 未覆盖 |
| --- | --- | --- | --- |
| `PRE_OUTBOUND_GATE`（`NARROW`，默认窄边界） | `REOPEN` / `PRE_OUTBOUND_NOT_SHIPPED_REOPEN` | `KEEP` / `ALREADY_OUTBOUND_RETAIN_TRACE`（保留交付+追溯证据） | `KEEP` / `NO_EMBARGO_COVERAGE` |
| `WIDE_BATCH_TRACE`（`WIDE`，宽口径） | `REOPEN` / `WIDE_SAME_BATCH_TRACE_REOPEN` | `REOPEN`（同批追溯追回重开） | `KEEP` / `NO_EMBARGO_COVERAGE` |

每个 `BoundaryDecision` 同时落库 `wide_action / narrow_action / scope_differs / already_outbound` 与全部证据；`ScopeComparison` 输出 `wide_reopen_order_ids / narrow_reopen_order_ids / requested_reopen_order_ids / requested_keep_order_ids / wide_only_reopen_order_ids`（宽严分歧集）与计数，供复核人签字。边界规则版本常量 `ORDER-BOUNDARY-RULE-v1` 进入事实摘要。

**事实绑定与旧判定失效**：

```text
fact_material = {boundary_rule_version, code_version, as_of_ts(UTC归一), scope_mode,
                 notices[].fact_dict(), orders[].to_dict(),
                 fingerprints: {embargo_fingerprint(M4), route_fingerprint(M3, 先同步M4指纹),
                                policy_fingerprint(M6), quota_fingerprint(M5),
                                notice_fingerprint(SHA256(通知集))}}
fact_digest = SHA256(canonical_json(fact_material))[:16]
run_id      = "ODR-" + fact_digest + "-" + SHA256(orders)[:10]
```

禁售或停航规则更新必然轮换对应指纹 → `fact_digest` 改变。处置前对每单把 `is_active=1` 且 `fact_digest != 当前` 的 `order_backfill_evaluations` 置 `STALE_INVALIDATED`（`invalidated_reason=fact_bundle_changed:<key>_changed,...`），并把同旧事实的 `order_backfill_confirmations` 置 `SUPERSEDED_STALE`；报告返回 `invalidated_evaluation_ids`。新旧事实的候选、判定、确认分属不同 `fact_digest` 批次，禁止混用。

**当前召回补位**：仅对 `REOPEN` 单执行 `CurrentBackfillRunner`：以 `query_id=BFQ-<order_id>-<fact_digest[:12]>`、`query_ts=as_of_ts`（当前事实时点，而非原确认时间）构造 `FloristSearchQuery`，实时调用 M1 `matcher.recall` 与 M6 `ranker.rank_deliverable_bouquets`（其指纹缓存键已保证规则变更即 `MISS_INVALIDATED` 重算）；从 `deliverable_offers` 中**强制剔除本单追溯受影响花批集合** `affected_lot_ids`（即使追溯窗在 as_of 前已结束、M4 时点放行，也不得把同一受污染批次当作补位）。选择排序后首个安全候选为补位；成功时把 M6 结果以确定性 `run_id=LR-BF-<order_id>-<fact_digest[:12]>` 写入 M7 守恒台账（同单同事实重跑走 upsert + 明细替换，不新增 run）。

**幂等身份键与失败保持待处理**：

| 记录 | 确定性主键 | 重跑行为 |
| --- | --- | --- |
| 边界决策 | `BD-<order_id>-<fact_digest[:12]>`（表唯一 `(order_id, fact_digest)`） | `ON CONFLICT DO UPDATE`，同批不新增 |
| 补位判定 | `BFE-<order_id>-<fact_digest[:12]>`（唯一 `(order_id, fact_digest)`） | upsert；同事实 `is_active=1` |
| 补位确认 | `CONF-<order_id>-<fact_digest[:12]>`（唯一 `(order_id, fact_digest)`） | 成功才写入 `CONFIRMED`；旧事实确认转 `SUPERSEDED_STALE` |
| 订单折损 | `OLR-<SHA256(order,line,notice,fact)[:16]>`（唯一 `(order,line,notice,fact)`） | upsert，不删除重建 |
| M7 台账 run | `LR-BF-<order_id>-<fact_digest[:12]>` | M7 既有 upsert/明细替换语义 |

补位结果三态：`BACKFILLED`（有安全候选 → 写确认，订单 `REOPENED_CONFIRMED`）；`PENDING` 且 `failure_reason_code ∈ {EMPTY_RECALL_POOL, ZERO_DELIVERABLE_AFTER_GATES, NO_REPLACEMENT_OUTSIDE_AFFECTED_BATCHES}`（不写确认，订单保持 `REOPENED_PENDING`，`current_confirmation_id=NULL`，任何读取视图的 `confirmed/is_confirmed` 均为 false）。`KEEP` 单状态为 `KEPT` 且不产生补位/订单折损记录；折损记录只对 `REOPEN` 单的每条命中 `(line, notice)` 落 `POST_HOC_SAMPLING_EMBARGO` 归因（含重叠区间与通知/版本引用）。

## 3. 退化状态码与守恒契约（M5 / M7）

| 状态码 | 触发条件 | 指标行为 |
|---|---|---|
| `OK` | 存在可履约候选且相关基准集非空 | 返回精确 `precision@k / recall@k / f1@k / ndcg@k` |
| `ZERO_DELIVERABLE` | 上游有召回但经门控后可履约数为 `0` | 指标安全返回 `0.0` 且 `empty_query_flag=true`，无除零异常 |
| `EMPTY_GROUND_TRUTH` | 基准相关集为空 | 指标置为 `null` 并标明未定义，避免虚假高分 |
| `EMPTY_RECALL_POOL` | 上游召回候选数为 `0` | 指标置为 `null` 并标明空召回池 |

M7 `floral_drop_ledger` 落盘与原子 JSON 导出前强制校验：

```text
recalled_count == deliverable_count
                + dropped_vase_embargo
                + dropped_flight_suspended
                + dropped_packing_quota
```

### 3.1 M8 处置状态码与订单状态机

| 码值 | 含义 | 持久化/展示约束 |
| --- | --- | --- |
| `REOPEN` / `KEEP` | 边界决策动作（重开 / 保留） | 每条决策同时给出宽、窄两口径动作与证据 |
| `PRE_OUTBOUND_NOT_SHIPPED_REOPEN` | 窄口径：未出库且窗口覆盖 → 重开 | 触发当前召回补位 |
| `WIDE_SAME_BATCH_TRACE_REOPEN` | 宽口径：同批覆盖一律重开（含已出库） | 触发补位 + 原批折损归因 |
| `ALREADY_OUTBOUND_RETAIN_TRACE` | 窄口径：已出库受影响单保留交付、挂追溯 | 不补位、不写订单折损 |
| `NO_EMBARGO_COVERAGE` | 无任何行/窗半开交集 → 原样保留 | 不触达补位 |
| `BACKFILLED` / `EVALUATED_OK` | 当前召回补位成功并写 `CONFIRMED` | 订单 `REOPENED_CONFIRMED` |
| `PENDING` / `EVALUATED_EMPTY` | 补位失败（空池/全门控/仅剩受污染批） | 订单 `REOPENED_PENDING`，不得显示已确认 |
| `STALE_INVALIDATED` / `SUPERSEDED_STALE` | 事实指纹变更后的旧补位判定 / 旧确认 | `is_active=0`，仅作审计，不参与新确认 |
| `REOPENED_PENDING` | 重开后补位待处理（唯一“待处理”态） | `current_confirmation_id IS NULL` |
| `REOPENED_CONFIRMED` | 重开后仅以当前召回补位确认 | 绑定当前 `fact_digest` 的 `CONF` 行 |
| `KEPT` | 边界保留原确认花单 | 无新确认、无 M8 折损 |

M8 批次计数守恒（报告层）：`total_orders == reopen_orders + keep_orders`，且 `reopen_orders == backfill_confirmed + backfill_pending`；每条 `REOPEN` 决策至少对应一条命中证据，每个成功补位恰有一条活动 `CONFIRMED` 与一个 M7 `LR-BF-*` run。
