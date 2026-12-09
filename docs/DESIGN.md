# 室内冰壶馆冰道精排与修冰重排引擎设计文档

## 1. 项目定位与核心目标
- 应用领域：AI/ML - 搜索与推荐
- 工程定位：面向室内冰壶馆调度与比赛编排的纯标准库精排与约束重排后台引擎，集成 SQLite WAL 版本化策略持久化与哈希链审计导出。
- 目标场景：冰壶队长提交队伍等级、冰况耐受偏好与预约时间窗后，系统综合冰面遥测打分、异常冰况安全拒判、修冰保养半开窗剔除与滑度组别打散，输出可执行的冰道终排单。

## 2. 系统模块划分与调用入口
| 子系统模块 | 核心职责 | 对外入口 | 核心实现 | 测试套件 |
|---|---|---|---|---|
| `skip_ctx_prep` | 清洗脏字符与全角数字，规范队长等级、偏好与 UTC 时窗 | `POST /api/v1/prep/normalize` | `src/curling_sheet_rank/skip_ctx_prep/service.py` | `tests/test_skip_ctx_prep.py` |
| `pebble_welford_norm` | 单趟 Welford 归约冰况特征并执行掩码隔离标准化 | `POST /api/v1/pebble/normalize` | `src/curling_sheet_rank/pebble_welford_norm/service.py` | `tests/test_pebble_welford_norm.py` |
| `sheet_safety_ranker` | 平移 Softmax 评分、温度校准、OOD 拒判与批不变推理 | `POST /api/v1/rank/score` | `src/curling_sheet_rank/sheet_safety_ranker/service.py` | `tests/test_sheet_safety_ranker.py` |
| `curl_div_mixer` | Hamilton 最大余额滑度配额与滑动窗口交错打散 | `POST /api/v1/mix/allocate` | `src/curling_sheet_rank/curl_div_mixer/service.py` | `tests/test_curl_div_mixer.py` |
| `scrape_maint_rerank` | UTC 半开修冰窗剔除、窗重叠检出与新点冰保鲜重排 | `POST /api/v1/rerank` / `CLI rerank` | `src/curling_sheet_rank/scrape_maint_rerank/service.py` | `tests/test_scrape_maint_rerank.py` |
| `rink_policy_vault` | WAL `BEGIN IMMEDIATE` 乐观锁发版/回滚与缓存失效广播 | `POST /api/v1/policy/publish` / `CLI policy` | `src/curling_sheet_rank/rink_policy_vault/service.py` | `tests/test_rink_policy_vault.py` |
| `curling_rank_ledger` | SHA-256 哈希链排单台账、完整性核验与原子导出 | `GET /api/v1/ledger/entries` / `POST /api/v1/ledger/export` | `src/curling_sheet_rank/curling_rank_ledger/service.py` | `tests/test_curling_rank_ledger.py` |
| `rink_eval_suite` | 离线 `NDCG@k`、`MRR`、`Recall@k`、`ILD` 与安全空集统计 | `POST /api/v1/eval/metrics` / `CLI eval` | `src/curling_sheet_rank/rink_eval_suite/service.py` | `tests/test_rink_eval_suite.py` |

## 3. 关键边界条件与防错设计
| 边界场景 | 潜在风险 | 本项目设计策略 | 代码实现 | 验证测试 |
|---|---|---|---|---|
| 混合时区与起止边界踩点 | `Z` 与 `+08:00` 偏差或闭区间误判相接时段为冲突 | 统一转为 UTC 秒并严格采用半开区间 `[start, end)`，另检同冰道窗口两两重叠 | `src/curling_sheet_rank/scrape_maint_rerank/contracts.py` | `tests/test_scrape_maint_rerank.py` |
| 非整除滑度组别配额舍入 | 各自取整导致总配额偏离 `target_slots` | 采用 `Decimal` 精确余数与 Hamilton 最大余额法补齐并校平供货上限 | `src/curling_sheet_rank/curl_div_mixer/service.py` | `tests/test_curl_div_mixer.py` |
| 并发发版陈旧覆盖与不可写路径 | 过期 `expected_version` 覆盖新策略或阻塞路径直接异常崩溃 | `BEGIN IMMEDIATE` 校验版本号拒绝陈旧提交；遇阻塞文件自动退化到可写兜底库 | `src/curling_sheet_rank/rink_wal_store.py` | `tests/test_rink_policy_vault.py` |
| 极端打分 logits 达到 `±500` | 指数运算上溢为 `inf` 或产生 `nan` | 减去局部最大值 `max(x)` 再做指数归约，并与高精度参考对账 | `src/curling_sheet_rank/sheet_safety_ranker/service.py` | `tests/test_sheet_safety_ranker.py` |
| `1e5` 基线偏置与零方差常数特征 | 二阶矩相消算成负方差或方差为零时除零出错 | 单趟 Welford 在线更新均值与 `M2`，并在 `sqrt(var + eps)` 内加稳定项 | `src/curling_sheet_rank/pebble_welford_norm/service.py` | `tests/test_pebble_welford_norm.py` |
| 传感器故障或结霜极值高分误放行 | 未校准分数对分布外冰道给出虚高概率 | 温度缩放校准结合 Helmholtz 自由能与 Z-范数双门限拦截 | `src/curling_sheet_rank/sheet_safety_ranker/service.py` | `tests/test_sheet_safety_ranker.py` |
| 补齐批推理与单条推理结果漂移 | `valid=False` 填充槽位噪声污染统计量或 Softmax 分母 | 推理锁定基线统计并在评分前剥离无效槽位，保证批不变性 | `src/curling_sheet_rank/sheet_safety_ranker/service.py` | `tests/test_sheet_safety_ranker.py` |
| 策略更新或回滚后旧缓存未清理 | 评分、修冰重排或台账摘要仍返回旧策略结果 | 发版/回滚刷新 `config_hash` 并同步清空三处下游模块缓存 | `src/curling_sheet_rank/rink_policy_vault/service.py` | `tests/test_rink_policy_vault.py` |

## 4. 核心一致性与工程不变式
- **模块无环与单向依赖**：8 个业务子包仅通过公开契约与 `service` 门面被编排层或策略库调用，子包之间不存在双向依赖或内部私有文件穿透。
- **配额守恒与哈希链连续**：任意合法输入下分配总名额严格等于 `min(target_slots, 可用候选数)`；审计台账每条记录满足 `prev_hash[n] == entry_hash[n-1]`。
- **原子落盘与确定性重放**：台账导出使用同目录临时文件 `os.fsync` 后 `os.replace` 替换目标路径；相同策略版本与输入产生完全一致的排序单。

## 5. 当前范围与运行边界
- 纯 Python 3.11 标准库后端实现，零第三方运行时依赖，不提供图形前端页面。
- 面向单机多进程/多线程并发调度场景，跨主机分布式共识锁超出本单机 SQLite WAL 范围。
