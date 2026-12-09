> 本地环境准备见 [RUNNING.md](RUNNING.md)。当前执行环境不提供 Docker，不要先尝试 `docker compose`。

# curling_sheet_rank

室内冰壶馆冰道精排、赛道滑度打散与修冰打点保养窗重排引擎（Python 3.11 纯标准库后端）。

## 核心功能

- **队长上下文清洗与规格校验 (`skip_ctx_prep`)**：去除 UTF-8 BOM、零宽字符并转换全角数字，规范化队长级别（业余/俱乐部联赛/省队/锦标赛）、耐霜冻阈值、制冰点偏好、最小冰道长度与混合时区预约区间。
- **冰况遥测单趟 Welford 归一化 (`pebble_welford_norm`)**：对冰面温度、湿度、滑行秒数、弧度偏移、结霜指数与点冰时长执行单趟在线均值方差归约，稳定处理 `1e5` 量级传感器基线偏置与零方差常数列，支持掩码槽位隔离。
- **批不变精排与安全拒判 (`sheet_safety_ranker`)**：采用平移 `LogSumExp` / `Softmax`（耐受 `±500` 极端 logit）、温度缩放概率校准、Helmholtz 自由能与 Z-范数双门限 OOD 异常冰况拒判，以及严格隔离填充位的批不变推理。
- **滑度组别配额守恒与滑动打散 (`curl_div_mixer`)**：使用 `Decimal` Hamilton 最大余额法精确分配各滑度桶名额，再通过滑动窗口约束交错排布，避免同滑度冰道连屏。
- **修冰半开窗剔除与保鲜重排 (`scrape_maint_rerank`)**：将修冰/重新打点窗统一转换至 UTC 整数秒，严格按半开区间 `[start, end)` 拦截重叠预约，检测同冰道保养窗冲突重叠，并结合新点冰保鲜奖励与临近修冰缓冲惩罚重排。
- **乐观锁策略库与级联失效 (`rink_policy_vault`)**：基于 SQLite WAL `BEGIN IMMEDIATE` 校验单调版本号完成策略发布与回滚，同步更新 `config_hash` 并刷新下游评分、重排与台账缓存。
- **哈希链排单台账与原子导出 (`curling_rank_ledger`)**：生成 SHA-256 哈希链审计流水，校验链条完整性，并通过同目录临时文件 `fsync + os.replace` 原子导出 JSON。
- **安全离线排序评测 (`rink_eval_suite`)**：计算 `NDCG@k`、`MRR`、`Recall@k`、列表内多样性 `ILD` 与校准 `ECE`，显式隔离 `EMPTY_RELEVANT_SET`、`EMPTY_PREDICTIONS` 与 `ALL_NEGATIVE_BUCKET` 边界桶。

## 快速运行

### 运行单元测试

```bash
PYTHONPATH=src python3 -m unittest discover -s tests -p "test_*.py" -v
```

### CLI 子命令

```bash
# 标准种子冰道精排演示
PYTHONPATH=src python3 -m curling_sheet_rank.cli demo

# 脏数据、异常冰况 OOD 与修冰窗重叠退化演示
PYTHONPATH=src python3 -m curling_sheet_rank.cli degraded

# 自定义重排参数
PYTHONPATH=src python3 -m curling_sheet_rank.cli rerank --slots 4

# 查看当前生效策略版本
PYTHONPATH=src python3 -m curling_sheet_rank.cli policy get

# 乱序切批 + 夹空槽的千单回放（每单评分/排位与单跑严格一致，批量哈希链落账）
PYTHONPATH=src python3 -m curling_sheet_rank.cli run --input orders.json --chunk-size 4 \
  --shuffle --empty-slots 6 --output results.jsonl --check-equivalence

# 千单回放 vs 逐单跑：耗时（目标快 ≥10%）与峰值内存对比
PYTHONPATH=src python3 -m curling_sheet_rank.cli bench --orders 1000

# 随机乱序切批/空槽等价性对抗 fuzz
PYTHONPATH=src python3 -m curling_sheet_rank.cli fuzz --rounds 100

# 同单并发重试只生效一次 + 并发发版/回滚 + 未落账名单裁定 故障回放
PYTHONPATH=src python3 -m curling_sheet_rank.cli fault-replay --threads 16 --concurrent-orders 12

# 运行离线评测基准
PYTHONPATH=src python3 -m curling_sheet_rank.cli eval
```

### 批量排道一致性子系统 (`curling_sheet_rank.batch_dispatch`)

针对批量排道的拆批漂移、回滚对不上账、并发重试与误场风险，新增编排层（纯标准库）：

- **批不变按单重组 (`chunking.ChunkAssembler`)**：分块只是传输层——同一 `order_id` 的候选冰道无论如何切批、乱序到达、夹空槽（`order_id=None`），都先按单重组完整候选集（带原始序号标签时恢复原序），再走与 `rank_sheets` 完全相同的 `_execute_pipeline`。`ChunkReplayEngine` 的 `compare_order_results` 逐单比对 `(position, sheet_id, final_score)`，乱序切批场景与单跑差值严格为 `0.0`。
- **版本钉住的一致制品 (`coordinator.BatchDispatchCoordinator` + `contracts.PolicyPin`)**：每单在评分前解析一个不可变策略钉（`version/config_hash/payload`），使用隔离的 `RankingComponents`（独立 ranker/mixer/reranker/normalizer），评分结果、名单戳记与台账行共用同一钉；并发发版/回滚只影响下一单，在途单不会跨版本混算。
- **同单并发重试 exactly-once**：`dispatch(idempotency_key=...)` 默认以规范化 `request_id` 为键；进程内按 key 单飞锁 + SQLite `dispatch_idempotency` 主键与 `commit_idempotent_dispatch` 单事务（台账链追加与幂等收据原子提交）双重保证，同键 N 个并发重试只产生一条台账，其余返回同一收据。
- **未落账名单裁定 (`arbiter.RosterSafetyArbiter` + `pending_rosters` 表)**：`plan_roster` 先出名单暂存（不进台账）；策略回滚后 `adjudicate` 用当前有效策略重跑同一套硬门（prep 资格、Welford 锁定的 OOD 双门、半开修冰窗），逐张核查旧名单内冰道：全过 → `dispatchable` 可立即放行落账（附裁定审计）；任一冰道失效 → `withhold` 并给出原因码，绝不落账。`release_roster(mode="refresh_current")` 还可用当前策略快算后放行。
- **对账 (`reconcile`)**：交叉核验哈希链、`policy_revisions` 版本↔hash 索引、幂等收据指针与已提交 pending 名单指针，输出 `coherent` 与全部 mismatch。
- **千单回放性能/内存 (`replay.benchmark_throughput`)**：策略钉与组件束每轮回放只构建一次、评分缓存可关、台账按 `commit_batch_size` 单事务批量追加（哈希前像与单条追加完全一致）、结果流式写 JSONL、链校验走 `verify_chain_streaming` 有界批读。默认种子数据 1000 单实测：回放约 0.4s vs 逐单约 6s（约 14–16×，远超省一成目标），tracemalloc 峰值约 1.9MB vs 约 5.1MB（RSS 25.6MB vs 34.9MB）。

HTTP 侧新增 `POST /api/v1/dispatch`（幂等派单）、`POST /api/v1/replay`（分块/整单回放）、`POST /api/v1/dispatch/plan|adjudicate|release` 与 `GET /api/v1/dispatch/reconcile`。兼容导入路径：`curling_sheet_rank.batch_replay`（含 `service`/`contracts`）、`curling_sheet_rank.dispatch`、`curling_sheet_rank.replay`。

### 启动 HTTP 服务与容器

```bash
PYTHONPATH=src python3 -m curling_sheet_rank.server
# 或通过 Docker Compose（映射宿主机 20016 -> 容器 8000）
docker compose up --build -d
curl -s http://127.0.0.1:20016/healthz
curl -s http://127.0.0.1:20016/routes
```
