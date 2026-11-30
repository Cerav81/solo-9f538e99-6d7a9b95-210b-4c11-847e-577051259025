# 跨机房迁库流水号（GSNS）

两个**可独立重启**的 FastAPI 实例，各连一套独立 PostgreSQL：旧库（`old`，控制端）
与新库（`new`，接收端）。迁库期间两端都要登记发布、流水号只能发一次，本工程用
「总区间 + 旧库连续预留前段 + 封段后把未用尾号交给新库」的协议实现。

- 操作面板：`/docs`（纯本地 HTML/JS，无外网依赖）
- 原始 OpenAPI：`/openapi.json`；Swagger UI：`/swagger`
- 一键部署：`docker compose up -d --build`，旧库 <http://localhost:8001/docs>，
  新库 <http://localhost:8002/docs>

---

## 1. 号码空间与规则

在 `/docs` 两端分别设置（两端必须一致）：

| 参数 | 含义 | 示例 |
| --- | --- | --- |
| `lo`, `hi` | 编号总区间 | `1000 .. 1099` |
| `reserve` | 给旧库预留的**连续前段**长度 | `50` |

派生：

```
保留段（旧库独占）  [lo,            lo+reserve-1]   = 1000 .. 1049
段外（新库随时可发）[lo+reserve,    hi]             = 1050 .. 1099
尾号（封段后交给新库）[ceiling+1,  lo+reserve-1]
```

- **旧库**只从保留段发号，从低到高；断联时照常发。
- **新库**任何时刻都能发**段外**号（断联也可以）。
- **封段**时旧库按「封段那一刻已经入库」的最高流水号 `ceiling` 收口：
  已提交的号全部保留，`ceiling` 以上的未用尾号交给新库；封段后旧库**停发**。
- **交接**后新库先发尾号（从 `ceiling+1` 起），尾号用完后继续发段外号。
- 没有可用号时一律拒绝（`409 no_numbers_available`），绝不重号。

### 1.1 备份还原保护（旧站）

旧库的 PostgreSQL 备份可能被还原到**较早**时点。单纯还原数据库与“这些号从没发过”
无法区分；若就此继续发号，会把值班员已经确认、甚至已交给新站的号再发一次。
因此旧站把**已确认结果**另行持久化，独立于 PostgreSQL 备份：

| 凭据 | 何时写入 | 作用 |
| --- | --- | --- |
| 每个已确认流水号 | 发号事务提交后、HTTP 响应前 | 还原后逐个核对是否缺失 |
| 封段结果（`ceiling` + 尾号） | 封段事务提交后、任何响应/交接前 | 已告知值班员或交给新站的封段结果永不丢失 |
| 交接结果（尾号、对端） | 交付/回执后 | 供审计与判断 |

- 凭据日志是应用数据卷上的 append-only JSON Lines（`EVIDENCE_DIR`，
  compose 为 `evidence-old` 卷），**不随旧库备份一起还原**（除非选择还原匹配的
  全量备份，见 3.2）。
- 启动时比对凭据与数据库：若已确认流水号缺失，或封段结果（`sealed` / `ceiling` /
  `tail`）与凭据不符，判定为“旧库还原到较早备份”。此时：
  - `/api/status` 增加 `protection` 区块与顶层 `issuing_paused: true`，
    列出 `missing_confirmed`、`seal.missing` 与原因（`confirmed_serials_missing`
    / `seal_result_missing` / `evidence_corrupt` / `evidence_conflict`）；
  - 旧站**暂停发新号、封段、交接、改区间**，一律 `409 restore_pending`；
  - 查询某个已确认却缺失的流水号返回 `409 pending_restore`（不是 404）；
  - 新站完全不受影响，照常发已接收的尾号与段外号。
- 换回包含全部已确认结果的备份并重启旧站后，凭据核对通过，旧站按原规则继续
  （绝不重发已确认的号）。

## 2. 实现

```
app/
  db.py            SQLAlchemy Core、schema、事务/重试辅助、事件日志
  numbering.py     编号协议（配置 / 发号 / 封段 / 收尾号 / 幂等）
  evidence.py      旧站持久凭据日志（append-only、fsync、崩溃修复）
  protection.py    启动核对 / 还原检测 / 暂停判定 / 凭据写入
  instance_app.py  FastAPI 应用工厂 + HTTP 交接 + 中间件
  docs.html        /docs 操作面板（内联 CSS/JS）
  ui.py            /docs 渲染
drills/
  labctl.py        无 Docker 环境下的两套 PostgreSQL + 两个 uvicorn 实验台，
                   含 backup / backup-all / restore / restore-with-evidence
  run_drills.py    断联 / 封段 / 重启 / 旧库还原 / 进程中断 演练
tests/
  harness.py       进程内起两套真实 PG + 两个真实 uvicorn
  test_numbering.py 19 个端到端用例
  test_restore_protection.py 7 个还原保护用例
docker-compose.yml / Dockerfile / Makefile / requirements*.txt
```

### 2.1 关键设计

**每个站点一个数据库，站点间只走 HTTP。** 每个实例只连自己的 PostgreSQL，把
状态（区间、封段位、`ceiling`、尾号、事件）全部落库；进程无状态，杀掉重启不丢
任何东西。站点间唯一的同步是交接口的 `PUT /internal/tail`。

**发号与封段的串行化。** 所有变更事务第一步都取
`pg_advisory_xact_lock(<常量>)`（`numbering._lock`）。advisory lock 是
**数据库级**的，所以：

- 同一库内「发号」和「封段」严格串行——要么发号先提交、封段读到并计入
  `ceiling`；要么封段先提交、等待中的发号看到 `sealed=1` 被拒。这正是
  「以封段时已入库的流水号为准，封段后旧库停发」。
- 两个库各自加锁，互不阻塞；断联时两端都能独立工作。
- `releases.serial` 是主键，是最后一道防重号保险；即便锁被绕过也不会重复插入。
- 隔离级别用 READ COMMITTED（锁已足够），避免 SERIALIZABLE 的 SSI 快照冲突风暴。
  仍保留 `db.is_retryable()` 对 40001/40P01 的重试。

**封段取的是数据而非计数器。** `ceiling = max(serial)`（限定在保留段内），没有
发过号则为 `lo-1`。因此「已入库」是唯一口径：客户端拿走号但没入库的不会占号，
并发写入提交了的必然被算进去。

**尾号交接是幂等 PUT。** 新库校验：尾号必须紧接 `ceiling+1`、落在保留段内、
不与本库已发号重叠、区间配置与旧库一致（不一致直接 409 拒绝）；同一尾号重复
投递返回 `already:true`，不同尾号返回冲突而不是覆盖。旧库收到回执再记录
`tail_ack`。任一端在任何一步崩溃，重试都安全。

**发号的幂等键。** `POST /api/releases` 接受 `client_ref` 或 `Idempotency-Key`；
未提供时服务端按请求生成（`X-Request-Id` 派生），保证服务端内部重试
（序列化失败 / 瞬时断库）不会为同一请求发两个号。客户端自己的 HTTP 重试应带
自己的 key，重放会返回原号并标记 `idempotent_replay: true`。

**断联语义。** 交接时对端不可达 → 封段**已提交**，接口返回 `503
handover_pending` 并附带待交付尾号；旧库此时已停发，新库继续发段外号。重连后
从旧库 `POST /api/handover` 或从新库 `POST /api/handover/retry`（拉模式）都能
完成交接，重复调用是 no-op。

**「封段后、新库收录前」窗口。** 演练专门覆盖：旧库封段、尾号未到新库、链路
不通时，新库仍照常发段外号；恢复后补交接，发号顺序与唯一性都不受影响。

**凭据写入顺序（崩溃安全）。** 每次变更的顺序是：

```
DB 事务 COMMIT  →  凭据日志 append + fsync  →  返回 HTTP 响应
```

所以值班员看到过的结果一定已在凭据里。若进程在 COMMIT 与 append 之间退出，
响应尚未发出；下次启动的 `bootstrap` 会把数据库里已提交但凭据中没有的号
**补记为确认**（`startup-adopt`），因此“数据库未还原、只是中途退出”不会误报缺失，
重启后仍按原规则发号或重试交接。日志末尾的半行（torn append）在启动时被截断；
中间行损坏则无法担保凭据完整，旧站选择**暂停**而不是冒险重发。
凭据目录带跨进程文件锁，且读取会随文件增长自动重载（多副本/多进程安全）。

**暂停检查在事务内。** 旧站的发号、封段、交接、改区间都在同一把
`pg_advisory_xact_lock` 事务里先做凭据核对再执行，还原后的旧库无法在检查与
写入之间“挤进”一个新号。

### 2.2 HTTP 接口

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| GET | `/healthz` | 存活 + 数据库连通 |
| GET/POST | `/api/config` | 查看 / 设置总区间与预留前段（两端各设一次） |
| GET | `/api/status` | 计数、下一个可用号、封段/尾号/交接状态、`protection` 与 `issuing_paused` |
| POST | `/api/releases` | 新增样例发布记录并领取流水号（支持幂等键） |
| GET | `/api/releases`, `/api/releases/{serial}` | 查看已入库记录；已确认却缺失 → `409 pending_restore` |
| GET | `/api/events` | 事件日志（配置/发号/封段/交接） |
| GET | `/api/evidence` | [旧站] 持久凭据摘要与核对结果 |
| POST | `/api/seal` | 旧库封段（按已入库最高号） |
| POST | `/api/handover` | 旧库：封段 + 交付尾号 + 记录回执（可重试） |
| POST | `/api/handover/retry` | 新库：拉取式重试交接 |
| PUT | `/internal/tail` | 新库接收尾号（幂等） |
| PUT | `/internal/sealed` | 新库记录「旧库已封段但无尾号」 |
| POST | `/internal/ack` | 旧库记录回执 |

## 3. 运行

### 3.1 Docker Compose（主推）

```bash
docker compose up -d --build
# 旧库 http://localhost:8001/docs    新库 http://localhost:8002/docs
docker compose logs -f --tail=100
docker compose down          # 保留数据卷；docker compose down -v 清库
```

四个服务：`pg-old`、`pg-new`（各自独立数据卷）、`old`、`new`（各自只连自己的
库，`PEER_BASE_URL` 指向对方）。旧库另有 `evidence-old` 卷挂到
`EVIDENCE_DIR=/var/lib/gsns/evidence`，用于持久凭据。`restart: unless-stopped`
与 healthcheck 让单实例重启/单库重启都可独立进行。

**还原旧库（compose）**：保持 `evidence-old` 卷不动，只把数据库还原到较早备份，
再重启旧站。例如：

```bash
# 备份（只含数据库）
docker compose exec -T pg-old pg_dump -U postgres -d gsns_old -Fc > old.dump
# 需要时还原到较早备份（不碰 evidence-old 卷）
docker compose exec -T pg-old pg_restore -U postgres -d gsns_old --clean --if-exists < old.dump
docker compose restart old
curl -s localhost:8001/api/status | python3 -m json.tool   # 看 protection / issuing_paused
```

`docker compose down` 保留卷（含 `evidence-old`）；`down -v` 连凭据一起清空，
仅用于彻底重来。

### 3.2 无 Docker 实验台

评测沙箱无 Docker，因此提供 `drills/labctl.py`：用 `pgserver` wheel（用户态
PostgreSQL 16）为每个站点起独立集群，再以 uvicorn 起两个真实实例，端口与
compose 一一对应：

```bash
python3 drills/labctl.py up        # 等价于 docker compose up -d
python3 drills/labctl.py down
python3 drills/labctl.py kill  new # 等价于 docker compose kill new（硬断）
python3 drills/labctl.py start new
python3 drills/labctl.py kill-pg old && python3 drills/labctl.py start-pg old
python3 drills/labctl.py restart old

# 旧库备份 / 还原（凭据日志在 .lab/evidence/old，默认不随库还原）
python3 drills/labctl.py backup-all old before-work   # 同一时刻：库+凭据
python3 drills/labctl.py restore    old before-work   # 只还原库（保护触发）
python3 drills/labctl.py restore-with-evidence old before-work  # 还原含全部结果的全量备份
```

`backup` 只快照 PostgreSQL（模拟生产只备份数据库）；`restore` 只还原数据库、
保留较新的凭据；`restore-with-evidence` 还原同一时刻的全量备份。

依赖：`pip install -r requirements-dev.txt`（含 `pgserver`、`pytest`）。

### 3.3 测试与演练

```bash
python3 -m pytest                    # 26 个端到端用例，约 60s
python3 drills/run_drills.py --lab   # 断联/封段/重启/还原/中断演练，80 项检查
python3 drills/run_drills.py         # 对 docker compose 部署（默认端口 8001/8002；
                                     # 还原/中断两项需 --lab，compose 下跳过）
```

`run_drills.py` 每个演练都从空号段开始（`--keep` 可共用号段），最后在**有数据**
的号段上核对跨库唯一性。最近一次完整演练的记录见
[`drills/sample_run.txt`](drills/sample_run.txt)。

## 4. 实测结果

环境：Debian 12 / Python 3.11 / PostgreSQL 16.2（pgserver），两个 uvicorn 实例，
`lo=1000 hi=1099 reserve=50`。

### 4.1 测试套件

```
$ python3 -m pytest
26 passed in 62.01s
```

覆盖：双端发号、断联双端各自发号、封段口径、封段与并发写交错、
完整交接、封段后交付失败再重连、封段后未收录窗口、任一端重启后重试、
重启后尾号续发、号段耗尽拒绝、幂等键、reserve=0、reserve=全长、
两端区间不一致拒绝交接、无尾号封段通知、段外号与尾号交错不重号、
事件日志、`/docs` 与 OpenAPI 可访问；以及还原保护 7 项：
较早备份触发暂停并列出缺失号、缺失号查询返回 `pending_restore`、
新站不受影响、缺封段结果时暂停交接、已交接尾号凭据缺失时暂停、
全量备份还原后恢复原规则、未还原的中断发号启动补记后照常续发、
torn 尾行修复、日志中间损坏时 fail-closed。

### 4.2 演练脚本

```
$ python3 drills/run_drills.py --lab
...
80/80 checks passed
```

关键实测输出（来自演练）：

| 场景 | 实际结果 |
| --- | --- |
| 链路正常 | 旧库 1000,1001,1002；新库 1050,1051 |
| 断开新库，旧库发号 | 1003,1004,1005（从低到高用预留号） |
| 断开旧库，新库发号 | 1052,1053,1054（段外号） |
| 60 并发发号 + 同时封段 | 21 个 201 全部入库，`ceiling=1020` 恰为最高已入库号，尾号 1021..1049，其余 409，封段后再发 409 |
| 封段时新库断联 | `503 handover_pending`，`ceiling=999`，尾号 1000..1049 待交付；旧库此后 409 |
| 新库恢复但尾号未到 | 继续发段外号（按当时 `next_serial` 起连续两个） |
| 重连后重试交接 | 200 delivered，新库记录尾号 1000..1049 |
| 新库发尾号 | 1000,1001（尾号优先），之后继续段外 |
| 重复交接 | 两个方向均 `already:true`（no-op） |
| 旧库硬重启后 | 封段位/尾号/待办保留，重试交接成功 |
| 交接后重试（两个方向） | 均返回 `already:true` |
| 跨库核对（在已写入数据的号段上） | 旧库 3 行、新库 6 行，各自无重复，交集为空 |
| 新库重启后 | 从尾号 1000 继续发，不重号 |
| 跨库核对 | 两库各自无重复、交集为空、总数=去重数、旧库号 ≤ ceiling、全部在区间内 |
| **旧库还原到较早备份**（保留凭据卷） | `protection.reasons=[confirmed_serials_missing, seal_result_missing]`，`missing_confirmed=[1000,1001,1002]`，`issuing_paused=true`；发号/封段/交接均 `409 restore_pending` |
| 查询已确认却缺失的号 | `409 pending_restore`（普通未知号仍 404） |
| 新站行为 | 不受影响，继续发段外号 1050 |
| 换回含全部结果的全量备份并重启 | `protection.ok=true`，旧站从 1000 按原规则发号，交接恢复 |
| 发号/封段中途退出、数据库未还原 | 启动补记已提交结果，无假暂停；重启后继续发 1002，封段 `ceiling=1002` |

### 4.3 真实 pg_dump / pg_restore 还原实测

手工按生产路径（只对旧库做 `pg_dump`，用 `pg_restore --clean` 还原到较早备份，
保留凭据目录，`labctl.py restart old`）：

```
pre 1000, pre 1001 → pg_dump early
post 1002, post 1003 → handover 200
restore early; restart old
reasons ['confirmed_serials_missing', 'seal_result_missing']
missing [1002, 1003]   seal_missing True   paused True
publish -> 409 restore_pending
GET /api/releases/1002 -> 409 pending_restore
seal -> 409 ; new site -> 1005 (照常)
restore full backup; restart old
ok True  paused False  sealed True  ceiling 1003
publish -> 409 no_numbers_available（旧站已封段，符合原规则）
```

### 4.4 并发实测（手动）

40 并发对同一站点发号 80 次，同时封段：70 个 201、10 个 409，已发号连续
1..70 无洞、无重复，`ceiling=70`，封段后再发 409。

## 5. 余项 / 已知限制

- **区间一旦配置不可改**（除非清库）：中途改 `lo/hi/reserve` 会让已发号失效，
  因此只允许相同配置的幂等重放。生产上应把配置视为一次性迁移声明。
- **凭据卷必须与数据库分开备份/还原**：首次部署时若旧库已有数据且没有历史凭据，
  启动会把现有已确认行补记为凭据（否则无法担保历史）。此后请单独备份
  `evidence-old` 卷；只还原数据库时**不要**还原该卷（这正是触发保护的方式）。
  丢失凭据卷等于回到“无从核对”的状态，需要人工审计。
- **凭据只覆盖旧站**：新站按设计只增不改，不需要还原保护；若新库也做时点还原，
  已接收的尾号/段外号同样会丢失，需要另行设计（本工程不含）。
- **交接依赖旧库可访问**：拉模式重试要求旧库在线；若旧库永久损坏，需要人工
  从备份恢复其 `releases` 后再交接（协议本身不提供跨库共识）。
- **没有做站点间强一致复制**：这是有意的——两端各自独立发号是需求，跨库唯一
  性由「区间不相交」保证，而不是由数据库复制保证。
- **事件日志与状态表无清理策略**：长期运行需加归档；`releases` 需按业务归档。
- **鉴权**：`/internal/*` 交接接口未加认证，生产需放在内网或加 mTLS/token。
- **单库高可用**：compose 用单实例 PostgreSQL；生产应换托管/主备，协议不受影响。
- 沙箱内无法运行 Docker，因此 compose 只做了结构与配置校验；实际进程级演练
  用等价的 `labctl.py` 完成（同样是两个独立 PostgreSQL + 两个独立进程）。
