> 本地环境准备见 [RUNNING.md](RUNNING.md)。当前执行环境不提供 Docker，不要先尝试 `docker compose`。

# flower_cold_recall · 鲜切花多路召回与产地停航禁售履约联动

面向鲜切花寻源场景的纯 Python 3.11 标准库后端服务，将花店多路召回（品种倒排 BM25、花期语义向量、历史复购协同）与产地冷链航空停航仲裁、采后瓶插期衰败禁售版本管理、冷链装箱运力配额校验以及折损归因台账联动运行；第 8 个子包 `order_reopen` 进一步让**出单与折损台账入口处置事后抽检禁售**：追溯窗口覆盖已确认花单花批后给出可复核的重开/保留边界，重开花单只从当前召回补位，禁售/停航规则更新即作废旧补位判定，同单同事实重跑保持同一确认与折损批次、不新增重复项，补位失败保持待处理。

## 核心能力与架构

系统按业务边界拆分为 7 个物理独立子包，模块依赖严格保持有向无环（DAG），仅通过各自 `contracts.py`、`service.py` 与 `__init__.py` 公开门面衔接：

1. `floral_query_matcher`：花材品种/颜色/等级多路召回，严格按 `harvest_ts < query_ts` 与 `order_ts < query_ts` 拟合历史统计量，杜绝未来批次与未来订单穿越。
2. `hybrid_flower_fusion`：多路异构分数经验分位数校准与 RRF 秩融合（单路原始分放大任意正倍数排序完全不变），结合极值平移 LogSumExp/Softmax 稳定计算后验概率。
3. `flight_route_gate`：产地冷链航空干线停航/延误限箱/包机规则 SQLite WAL 持久化存储，执行显式优先级裁决与严格半开时段 `[effective_from, effective_to)` 归属校验。
4. `vase_life_embargo`：采后瓶插期衰败禁售表 SQLite WAL 版本发布，拦截同一批次生效时间窗重叠草稿，并在活跃禁售集合变化时轮换上游指纹并通知下游。
5. `packing_quota_filter`：冷链装箱数量、冷藏货重与单批可售支数配额校验，以及空命中/零可履约候选下的安全退化评估指标计算。
6. `bouquet_recall_ranker`：按 `禁售 -> 停航 -> 配额` 依次门控可履约候选，执行 IPS 曝光位置纠偏重排，并基于上游禁售/航线/策略指纹自动失效陈旧缓存。
7. `floral_drop_ledger`：跨模块召回折损归因台账 SQLite WAL 持久化、精确守恒校验（`recalled == deliverable + dropped_vase_embargo + dropped_flight_suspended + dropped_packing_quota`）与原子 JSON 导出。
8. `order_reopen`（事后抽检禁售追溯处置）：录入已确认花单（含花批行与出库阶段）与事后抽检禁售通知（追溯半开窗口），按 `[confirmed_ts, outbound_ts|as_of)` 暴露窗与禁售窗的半开重叠逐行取证；提供 `WIDE_BATCH_TRACE`（宽口径同批全重开，含已出库追回）与 `PRE_OUTBOUND_GATE`（窄口径仅未出库重开、已出库保留并挂追溯）两种边界及宽/窄差异对照，输出可复核的 `REOPEN/KEEP` 决策与证据链；重开单经 M1→M6 以处置时点的**当前事实**重新召回补位并强制排除受影响花批；事实摘要绑定 M4 禁售/M3 航线/策略/配额指纹与通知集，规则更新后旧 `BFE` 判定置 `STALE_INVALIDATED`、旧确认置 `SUPERSEDED_STALE`；`CONF/OLR/BD/BFE/LR-BF` 全部为 `(order_id, fact_digest)` 确定性主键并 upsert，同单同事实重跑不新增重复；补位零可履约时订单保持 `REOPENED_PENDING`，绝不写确认。另提供 `post_hoc_embargo`、`sampling_embargo`、`confirmed_order_recall`、`order_reopen_disposition` 同名别名包与 `/api/order-reopen/*`、`/api/orders/reopen`、`/api/post-hoc-embargo/*`、`/api/sampling-embargo/*` 路由及 `cli reopen` 命令。

## 目录结构

- `configs/floral_recall_policy.json`：多路权重、RRF 参数、IPS 纠偏与履约配额默认策略
- `sample_data/`：花材批次元数据与历史复购、花店寻源查询、航线停航规则、瓶插衰败禁售批次、事后抽检禁售重开场景（`order_reopen_scenario.json`）、退化与对抗测试场景
- `src/flower_cold_recall/`：核心 SQLite WAL 基础层、7 个业务子包 + M8 `order_reopen` 事后抽检禁售追溯重开子包（及 4 个命名别名包）、`cli.py` 与 `api.py`
- `tests/`：7 个模块独立 `unittest` 套件 + M8 `test_order_reopen.py` 套件 + 1 个全链路端到端集成测试套件
- `docs/SPEC.md`：数据结构契约、数学公式、容限与状态码规格
- `docs/ARCHITECTURE.md`：子系统边界、关键工程约束与回归测试索引。

## 快速运行（零第三方依赖 · Python 3.11+）

### 1. 运行全量单元测试

```bash
PYTHONPATH=src python3 -m unittest discover -s tests -p "test_*.py" -v
```

### 2. 运行 CLI 演示与对抗验证

```bash
# 正常花店寻源全链路演示（输出结构化 JSON 并导出守恒台账）
PYTHONPATH=src python3 -m flower_cold_recall.cli demo

# 退化与边界场景演示（1000x 缩放不变、±400 Logits 稳定、防未来穿越、禁售重叠拦截、零可履约退化、指纹缓存失效）
PYTHONPATH=src python3 -m flower_cold_recall.cli degraded

# 单条寻源查询、禁售版本查询与台账核验
PYTHONPATH=src python3 -m flower_cold_recall.cli embargo
PYTHONPATH=src python3 -m flower_cold_recall.cli recall --dest-hub SHA --stems 400 --as-of 2026-12-04T08:30:00Z
PYTHONPATH=src python3 -m flower_cold_recall.cli ledger

# 事后抽检禁售追溯：默认跑 sample_data/order_reopen_scenario.json（窄边界），
# 输出可复核重开/保留边界、当前召回补位、幂等确认与折损批次，并导出 M8 台账
PYTHONPATH=src python3 -m flower_cold_recall.cli reopen --export /tmp/order_reopen_ledger.json
# 宽口径对照（已出库受影响花单也重开追回）；别名子命令 order-reopen / sampling-embargo / post-hoc-embargo
PYTHONPATH=src python3 -m flower_cold_recall.cli reopen --scope WIDE --db /tmp/fcr.sqlite3
```

### 3. 启动标准库 HTTP JSON 服务

```bash
PYTHONPATH=src FCR_PORT=8000 python3 -m flower_cold_recall.api
```

主要接口：

- `GET /healthz`：健康检查、SQLite WAL 模式与当前禁售/航线指纹
- `GET /routes`：接口路由清单
- `POST /api/recall/match`：多路历史时点召回
- `POST /api/fusion/calibrate`：多路分位数 + RRF 融合或 LogSumExp 稳定性校验
- `GET /api/routes/suspensions`、`POST /api/routes/evaluate`：航线规则查询与时点裁决
- `GET /api/embargo/versions`、`POST /api/embargo/publish`：瓶插期禁售版本查询与发布
- `POST /api/packing/filter`：冷链装箱配额校验与零安全指标计算
- `POST /api/bouquet/rank`：可履约鲜花重排并写入折损台账
- `GET /api/ledger/summary`、`POST /api/ledger/export`：守恒台账汇总与原子 JSON 导出
- `POST /api/order-reopen/dispose`（别名 `/api/orders/reopen`、`/api/post-hoc-embargo/dispose`、`/api/sampling-embargo/dispose`）：M8 事后抽检禁售追溯处置，请求体为 `{as_of_ts, scope_mode: NARROW|WIDE, orders:[...], notices:[...]}`，返回边界决策、宽/窄对照、当前召回补位、确认与折损记录
- `POST /api/order-reopen/preview`：只计算宽/窄边界不落库；`GET /api/order-reopen/runs|orders|decisions|backfills|confirmations|losses|ledger` 与 `POST /api/order-reopen/export`：M8 批次、决策证据、补位判定、确认/折损台账查询与原子导出

### 4. Docker Compose 部署

```bash
docker compose up -d --build
curl -s http://127.0.0.1:18207/healthz
docker compose down --remove-orphans
```
