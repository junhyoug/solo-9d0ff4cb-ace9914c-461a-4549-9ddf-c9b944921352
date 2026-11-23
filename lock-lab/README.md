# lock-lab —— 库位调拨行锁互斥实验（Flask + PostgreSQL）

复盘两笔库位调拨互相卡住的场景。两笔样例调拨在各自独立的数据库连接/事务里
对**同两条库存记录**执行 `SELECT ... FOR UPDATE`，页面按调拨单展示 PostgreSQL
中**实际观测到**的等待关系；只有数据库自己报死锁（SQLSTATE `40P01`）才判定为死锁。

## 业务场景

| 调拨单 | 方向 | 数量 |
|---|---|---|
| TR-1001（T1） | A-01 → A-02 | 10 |
| TR-1002（T2） | A-02 → A-01 | 10 |

初始两库位各 100 件。每笔事务：`BEGIN` → 按顺序对两条记录 `FOR UPDATE` 加行锁
→ 扣减/增加库存 → `COMMIT`。

页面可切换两种加锁次序：

- **相反次序（opposite）**：T1 先 A-01 后 A-02，T2 先 A-02 后 A-01
  → 互相等待，PostgreSQL 达到 `deadlock_timeout` 后检测出等待环，回滚其中一笔，另一笔提交。
- **相同次序（same）**：两笔都按 A-01 → A-02 加锁
  → 只排队、不成环，不会死锁，两笔先后提交。

### 死锁补做（可选）

勾选“死锁补做”后：

1. **首次尝试的锁序与并发方式完全照旧**，两笔调拨仍按所选次序同时起跑。
2. 若数据库以 `40P01` 回滚了其中一笔，**等另一笔事务结束**后，**仅对这一笔**
   按原方向、原数量新开一个事务补做，**只试一次**，失败也不再重试。
3. 补做是单笔事务，不再与另一笔并发，因此正常路径下不会再撞上它自己造成的环。
4. **取消一经受理，或整轮硬性时限一到，就不再发起补做**；已经 `BEGIN` 但尚未
   发出 `COMMIT` 的补做事务一律回滚（取消会 `pg_cancel_backend`，硬性超时会
   `pg_terminate_backend`，两条路径都会在页面上标注为“已中止并回滚”）。
5. 详情里**保留首次等待环**，并分别展示每一次尝试（第 1 次 / 第 2 次补做）的
   加锁顺序、已获锁库位、SQLSTATE 与结局；补做期间的采样会单独标“补做”。
6. **所有尝试都结束后**才读取最终库存并放开下一轮（补做进行中访问
   `inventory_after` 为 `null`，新的试跑请求返回 409）。

## 快速启动（Docker Compose）

```bash
cd lock-lab
docker compose up --build
# 打开 http://localhost:8000
```

- `db`：`postgres:15-alpine`，首次启动自动执行 `db/init.sql` 建表建视图，
  带健康检查；`deadlock_timeout=500ms`、`log_lock_waits=on`。
- `web`：Python 3.12 + gunicorn（1 进程 8 线程，每笔调拨独占一条 psycopg2 连接）。
- 停止并清库：`docker compose down -v`。

页面上可调参数：`lock_timeout`、`deadlock_timeout`、首锁后停顿 `stagger`
（保证两笔先各持一把锁）、硬性超时秒数，以及“死锁补做”开关。

## 实现要点

### 1. 等待关系只认数据库地面真值

`db/init.sql` 中的 `v_lock_waits` 视图以 `pg_blocking_pids()` 为等待关系来源，
关联 `pg_stat_activity` 取双方应用名、语句与状态。

> 注意一个 PG15 的实际行为：行级锁等待者在 `pg_locks` 里只留下未授予的
> `transactionid / ShareLock`，**没有 tuple 条目**，因此经典的 pg_locks
> 自连接写法能看到等待边但反查不到具体库位。本项目用 `pg_blocking_pids()`
> 保证等待边不丢；库位信息优先取视图中的 tuple 反查，缺失时由应用侧
> 根据“该连接当前正在请求的库位”补注（边数据上带 `location_source` 字段区分来源）。

### 2. 并发编排与采样

- 每轮由 supervisor 线程启动 T1、T2 两个工作线程 + 一个监控线程，
  三者在首锁请求前通过 `threading.Barrier(3)` 同时起跑，保证从第一刻起就在采样。
  屏障带 20s 超时，某个工作线程在建连阶段失败时另外两个不会永久挂住。
- 首次尝试 join 完成后，supervisor 才判定是否补做；补做在独立线程里执行并
  被 join，之后才读取最终库存、置 `finished`。
- 监控线程每 **100ms** 查询一次 `v_lock_waits`，全部快照随轮次保留，
  每条快照带 `attempt` 字段（1=首次、2=补做），页面按尝试分段展示。
- 等待环只用于页面高亮：把所有采样到的边构图后 DFS 找环，且只用本轮
  `locklab-*` 连接之间的边，避免同时连库的外部会话造成伪环；
  **死锁判定唯一依据是数据库返回的 40P01**，应用不自行推断。

### 3. 补做的取消/超时闸门

补做的“发起”和“COMMIT”都必须穿过 `Run.accept_lock` 这道闸门：

- `POST /cancel` 与硬性超时都调用 `Run.request_cancel()`，在同一把锁内判定
  “本轮是否已取消”并置位 `cancel_event`；
- 补做在建连后、`BEGIN` 前复核一次，`COMMIT` 前再复核一次并持锁提交；
- 因此只有两种结果：**取消先被受理 → 补做不再提交并回滚**；
  或**补做已持锁发出 COMMIT → 取消在其后受理**，不会出现“取消已受理却仍提交”。
- 加锁循环每一步、每个库位前都会检查 `cancel_event` 与整轮时限
  `deadline_reached()`；硬性超时到达同样阻止补做发起或继续。

### 3. 结局与超时

- 工作线程捕获异常后按 SQLSTATE 分类：`40P01` 死锁回滚 / `55P03` lock_timeout 回滚 /
  `57014` 语句被取消 / 其他回滚，成功则提交；每笔调拨单下按尝试逐条展示实际结局与说明。
- **lock_timeout**：会话级 `SET lock_timeout`，超时该笔回滚（55P03），页面显示为“回滚但非死锁”。
- **硬性超时**：监控线程到点调用 `request_cancel()` 并 `pg_terminate_backend()` 本轮所有后端
  （含补做连接），同时阻止补做发起/提交；连接由各工作线程的 `finally` 统一 `close()`，
  不在监控线程里跨线程关闭别人正在用的连接对象。
- **手动取消**：`POST /api/runs/<id>/cancel`，受理后不再发起补做，
  并对当前所有后端（首次尝试与补做）调用 `pg_cancel_backend()`。
- 每轮开始前把库存重置为 100/100；轮次历史保留最近 50 轮，结束后仍可回看
  当轮等待环、每次尝试的结局和最终库存。

### HTTP 接口

| 方法 | 路径 | 说明 |
|---|---|---|
| GET | `/` | 实验页面 |
| POST | `/api/runs` | 发起一轮（body：`lock_order`、`retry_deadlock` 等参数） |
| GET | `/api/runs/<id>` | 轮次详情（快照、结局、库存、等待环） |
| POST | `/api/runs/<id>/cancel` | 手动取消并释放连接 |
| GET | `/api/runs` | 历史轮次列表 |
| GET | `/api/health` | 数据库连通性 |

## 实测记录（PostgreSQL 15.20）

以下为本地真实试跑结果（每 100ms 采样）：

### 相反次序 —— 数据库判定死锁

- `db_declared_deadlock=true`，其中一笔收到 `40P01` 被数据库回滚，另一笔正常提交。
  （当轮记录里牺牲品是 T1；具体回滚哪一笔由 PostgreSQL 死锁检测器选择，多轮试跑中也观察到过 T2 被回滚，页面按实际结果展示。）
- 采样到完整等待环（连续约 1s 的双向边，与 1s 的 `deadlock_timeout` 吻合）：
  - `locklab-T1 → locklab-T2`，等待库位 **A-02**（T1 已持 A-01）
  - `locklab-T2 → locklab-T1`，等待库位 **A-01**（T2 已持 A-02）
- 库存只体现 T2 的调拨：A-01=110、A-02=90（T1 回滚不留痕迹）。

### 相同次序 —— 普通等待，无死锁

- `db_declared_deadlock=false`，两笔均 `committed`，无等待环。
- 采样到单边排队：`locklab-T1 → locklab-T2 @ A-01`，持续约 1s 后 T2 提交放行，T1 继续。
- 两笔对冲后库存回到 100/100。

### 异常路径

- **lock_timeout 路径**：`lock_timeout=800ms` 且把 `deadlock_timeout` 调到 30s，
  两笔均收到 `55P03` 回滚，页面明确显示“回滚但数据库未判定为死锁”，库存不变。
- **硬性超时**：`hard_timeout_s=5` 到点后轮次置为 `cancelled`，
  `pg_terminate_backend` 生效，`pg_stat_activity` 中 `locklab-*` 连接数为 0，
  随后可立即发起新一轮并正常完成。
- **手动取消**：取消接口返回后两笔回滚、连接数归 0。

### 死锁补做（本轮新增，全部为本地实测）

用 Docker 宿主同版本的 PostgreSQL 15.20 + gunicorn（1 worker / 8 threads）实跑；
需要把补做卡住时，用一条 `application_name='test-blocker'` 的独立会话占住行锁。

| 场景 | 构造 | 实测结果 |
|---|---|---|
| 补做成功 | 相反次序，`retry_deadlock=true`，默认参数 | 首次：牺牲品 `40P01` 回滚、另一笔提交；补做（第 2 次，原方向 A-02→A-01、原数量 10）拿到 A-02→A-01 后提交。`retry.status=committed`，库存 **100/100**（两笔都生效），最终库存读取发生在补做提交之后 |
| 关闭补做（回归） | `retry_deadlock=false` | 与改造前一致：`retry.status=disabled`，库存 90/110（只体现一笔） |
| 相同次序（回归） | `lock_order=same`，`retry_deadlock=true` | 无 40P01，`retry.status=not_needed`，两笔均提交，库存 100/100 |
| 补做期间取消 | blocker 占住补做要等待的库位，页面进入 `phase=retry`、补做已持 A-02 后 `POST /cancel` | 补做收到 `57014` 回滚，`retry.status=cancelled`；`pg_stat_activity` 中 `locklab-*` 为 0；库存 90/110。取消受理后新一轮请求返回 **409**（当时仍未收尾） |
| 整轮时限到点 | `hard_timeout_s=5`，blocker 卡住补做 | 5s 到点：`request_cancel()` + `pg_terminate_backend()`，补做记为“已中止并回滚”，`status=cancelled`；连接清空 |
| 取消早于补做 | 首次尝试 stagger 阶段就取消 | `retry.status=skipped`，补做从未开始；两笔首次尝试均按取消回滚 |
| 补做再次失败 | blocker 制造补做期间的新等待，`lock_timeout=1s`；以及让外部会话与补做成环 | 两种情况都只做一次：`55P03` / `40P01` 回滚，`retry.status=rolled_back`，**不再发起第三次尝试** |
| 收尾后才放开下一轮 | 补做被 blocker 卡住时读详情 | `inventory_after` 为 `null`，说明最终库存只在所有尝试结束后写入；补做结束后连续发起两轮均可正常完成 |

## 目录结构

```
lock-lab/
├── docker-compose.yml        # db(healthcheck) + web
├── README.md
├── db/
│   └── init.sql              # inventory 表 + v_lock_waits 观测视图
└── app/
    ├── Dockerfile
    ├── requirements.txt
    ├── app.py                # 编排、首次尝试/死锁补做工作线程、监控、超时、HTTP API
    ├── wait_snapshot.py      # 视图只读查询
    └── templates/index.html  # 单页前端
```

## 余项 / 已知边界

1. 交付环境未安装 Docker，也起不了容器运行时；本次实测是在本地用 micromamba
   部署的 PostgreSQL 15.20（与 compose 镜像同版本）+ 原生 gunicorn 完成，
   `docker-compose.yml` 仅做 YAML 与结构校验，**未在本机实际 `docker compose up`**
   （逻辑与本地一致，镜像为官方 postgres/python）。交付方式仍是
   `cd lock-lab && docker compose up --build`，若目标机有 Docker 即为真实容器链路。
2. 等待关系采样为 100ms 周期快照，极短于 100ms 的等待窗口可能采不到；
   默认 `deadlock_timeout=1000ms` 正是为了让等待环稳定落入采样窗口。
   补做是单笔事务，正常路径下不会产生等待，只有外部会话抢锁时才会在
   “补做”分段里看到边（上面“补做再次失败”两项即如此构造）。
3. 为便于复盘，全局同一时间只允许一轮实验在跑（第二个请求返回 409）；
   补做未结束时该轮仍算在跑，必须等所有尝试结束（或取消收尾）才放开下一轮。
   历史轮次保存在进程内存（最近 50 轮），重启进程后清空，未做持久化。
4. 库存表仅两条样例记录、调拨数量写死，聚焦锁等待演示，未做通用库存建模。
5. 页面上的“补做”只认首次尝试收到的 `40P01`；若首次尝试是 `55P03`、
   手动取消或其他错误，不会补做（`retry.status=not_needed` 或 `skipped`）。
6. 补做只做一次，失败后可人工再发起新一轮，但不会自动多次重试。
