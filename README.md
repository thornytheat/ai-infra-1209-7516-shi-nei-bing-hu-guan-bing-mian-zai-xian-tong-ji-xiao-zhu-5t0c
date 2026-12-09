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

# 运行离线评测基准
PYTHONPATH=src python3 -m curling_sheet_rank.cli eval
```

### 启动 HTTP 服务与容器

```bash
PYTHONPATH=src python3 -m curling_sheet_rank.server
# 或通过 Docker Compose（映射宿主机 20016 -> 容器 8000）
docker compose up --build -d
curl -s http://127.0.0.1:20016/healthz
curl -s http://127.0.0.1:20016/routes
```
