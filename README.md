# Redis 7 AOF 后台重写 · 恢复点备份台（Flask + Docker Compose）

值班场景：Redis 7 开启多部分 AOF（MP-AOF）并在后台 `BGREWRITEAOF` 时，
留一份**可独立恢复**的备份。页面可追加带序号的样例记录、触发后台重写、
封存恢复点；封存以**取样时刻最新已确认序号 N 为截点**，备份包含配套的
`appendonly.aof.manifest` 清单与全部数据文件（`*.base.rdb` / `*.incr.aof`）；
用备份启动**独立 Redis**，恰好读回 `1..N` 条记录并与 Flask 写入回执台账
**按取样时所属卷（volume_id）逐字节比对**通过后，才原子替换上一个可用恢复点。
重写切换撞上封存会自动重试；重试耗尽则本次封存失败，**原恢复点保持不变**。
封存期间写入照常受理，页面展示写入回执与等候时间。

**数据卷代次与空卷接管（v2）**：线上 Redis 丢盘换成空卷后，备份页顶部出现
“数据卷接管”卡片；**接管前追加与封存一律拒绝**。值班员一键接管空卷后开出
新账套，序号从 1 重新发号；普通重启（同一卷）继续原账。新旧卷即使发出相同
序号，回执也以 `(volume_id, seq)` 复合主键**各自保留**；每个恢复点记录取样时
所属卷，校验只用该卷回执——升级前没有卷标记的旧备份统一按 `legacy` 原始卷
校验。接管接口对并发提交、Web 中途重启后重试都幂等：同一空卷（卷目录指纹）
只开一套新账。详见下文“丢盘换空卷与接管（卷代次 / volume_id）”一节。

## 快速启动（Docker Compose）

```bash
cd /workspace
docker compose up -d --build
# 等待 web 健康检查通过（约 20~40s，首次需构建镜像/拉取 redis:7）
docker compose ps
```

- 备份台页面：<http://localhost:8000>
- 线上 Redis（Compose 服务，仅供巡检）：`localhost:6379`
- 用当前恢复点启动的**独立恢复 Redis**：`localhost:6390`（页面点“启动独立 Redis 恢复”后）
  - 宿主直连：`redis-cli -h 127.0.0.1 -p 6390`
  - 或在 Compose 网络内：`docker compose exec redis redis-cli -h rab-web -p 6390 ping`

停止：`docker compose down`（保留 `./backups`、`./data` 与命名卷 `rab-redis-data`）；
彻底重置：`docker compose down -v && rm -rf backups/20* backups/current data/ledger.sqlite3`。

> 镜像说明：`web/Dockerfile` 基于官方 `redis:7` 镜像安装 Python/Flask/redis-py/gunicorn
> （Debian bookworm 包：Flask 2.2、redis-py 4.3）。因此 Web 容器内用于启动
> 校验/恢复实例的 `redis-server` 与线上 `redis` 服务是同一版本，MP-AOF 清单与
> RDB 基础文件格式完全兼容。

## 页面操作流程

1. **① 追加样例记录**：输入内容（可留空）→“追加记录”。序号由 Redis 内 Lua 脚本
   原子完成 `INCR sample:seq` + `SET sample:rec:<n>`，回执显示序号、内容、时间与
   服务端等候毫秒；下方表格保留最近回执。
2. **② 触发后台重写**：“触发 BGREWRITEAOF”，状态卡实时显示重写进行中/耗时/上次结果。
   `redis/redis.conf` 已关闭自动重写（`auto-aof-rewrite-percentage 0`），重写只由人工/封存流程触发。
3. **③ 封存恢复点**：“封存并校验”（或“一键演练：重写期间封存”）。事件流实时展示：
   取样截点 → 复制 AOF 清单+数据文件（碰撞自动重试，黄色 warn）→ 独立 Redis 加载原始捕获 →
   截点对齐（剔除 N 之后的并发写入）→ 隔离实例 `BGREWRITEAOF` 固化 → 归档成品 →
   全新独立 Redis 校验恰好 `1..N` 且比对回执 → 原子切换 `current`。
4. **④ 独立恢复**：选择恢复点 →“启动独立 Redis 恢复”，表格直接展示恢复出的记录；
   也可在“恢复点清单”每行点“校验”（一次性独立实例完整校验）或“恢复”。
5. **故障注入演练**（页面底部卡片，`ENABLE_FAULT_INJECT=1` 时可用）：
   - “演练：碰撞后重试成功”：注入 2 次捕获失败（共 3 次尝试），封存最终成功并更新 current；
   - “演练：重试耗尽·保留旧点”：注入 10 次失败，3 次尝试全部失败，current 仍指向上一恢复点。

封存进行中右上角状态卡显示任务阶段，左侧写入表单始终可用；自测中并发写入的
服务端等候时间均在 2ms 以内（本机），未被封存阻塞。

## 丢盘换空卷与接管（卷代次 / volume_id）

备份台把线上 Redis 的数据卷建模为**账套代次**：每个物理卷有一个 `volume_id`，
回执台账以 `(volume_id, seq)` 复合主键分账，每个恢复点在 `backup.json` 记录
取样时所属卷。卷身份有两个锚点：

- **卷根标记文件** `<数据卷根>/backupconsole-volume.json`（Compose 内即
  `/live-data/backupconsole-volume.json`，与 `appendonlydir/` 同级），由备份台
  原子写入，随卷存活、随旧卷丢失；
- **Redis 键** `backupconsole:volume_id`（随 AOF 持久化的辅助锚点，标记文件
  意外丢失时可自动回写修复）。

状态机（`web/backupconsole/volumes.py`）：

| 巡检状态 | 含义 | 追加/封存 |
|---|---|---|
| `active` | 卷标记存在且与台账一致（含首次巡检自动登记的 `legacy` 原始卷） | 受理，回执/封存绑定该 `volume_id` |
| `awaiting_takeover` | 台账已有账套、当前物理卷无标记且确认为空（丢盘换空卷） | **拒绝** `409 VOLUME_NOT_TAKEN_OVER` |
| `unclaimed_nonempty` | 无标记但卷上有 AOF/数据 | 拒绝；接管需勾选“确认是替换卷”（`confirm_nonempty`） |
| `unknown` | Redis/卷目录暂不可读 | fail-closed 拒绝 |

关键语义：

1. **接管前拒绝追加和封存**：`POST /api/records`、`POST /api/seals`、
   `POST /api/drill/concurrent` 在非 `active` 状态一律 409；页面顶部横幅锁定
   写入/封存按钮并给出接管入口。
2. **普通重启继续原账**：同一数据卷重启 Redis/Web 后标记与 AOF 都在，
   `sample:seq` 继续递增，`volume_id` 不变。
3. **接管空卷从 1 重新发号**：`POST /api/volumes/takeover` 生成新
   `vol-<时间戳>-<随机>` 账套、写卷标记与 Redis 身份键；空卷上 Redis 计数器
   本就不存在，Lua `INCR` 自然从 1 开始。
4. **同号异值各自保留回执**：旧卷 `seq=1` 与新卷 `seq=1` 是两行不同
   `volume_id` 的回执；`GET /api/receipts` 每条带 `volume_id`，可用
   `?volume_id=` 过滤。
5. **恢复点按取样所属卷校验**：封存任务在受理时绑定 `volume_id`，执行期每次
   捕获前再核对线上卷身份；封存校验与页面“校验”按钮都只取该卷回执。
   `backup.json` 没有 `volume_id` 的升级前旧备份一律按 `legacy` 卷校验
   （旧 receipts 已在 SQLite 迁移中归入 `legacy`）。
6. **换卷前已受理的操作归原卷或明确失败**：追加在受理时刻绑定卷，Redis 失败
   则 502 且不写回执；封存受理后若发现线上卷已变，立即以 `VolumeSwitchError`
   失败、不捕获新卷、不替换 current。
7. **接管幂等**：进程内锁 + `DATA_DIR/takeover.lock` 的 `fcntl` 跨进程锁
   串行化；以卷目录指纹 `st_dev:st_ino` 为键的 `takeover_intents` 表持久化
   接管意向。并发 8 提交只有一个 `volume_id`（一个 201、其余 200 `already`）；
   接管在“意向落库后、标记写入前”中断（故障注入或 Web 崩溃），重试/重启后
   复用同一 `volume_id`（`resumed=true`），同一空卷始终只有一套新账。

### Compose 下演练“丢盘换空卷”

```bash
cd /workspace
docker compose up -d --build          # 首次：页面自动把初始卷登记为 legacy
# ...在页面追加若干记录并封存一个恢复点...
# 模拟线上丢盘、命名卷被空卷替换（./backups 与 ./data 是绑定挂载，不受 -v 影响）：
docker compose down -v
docker compose up -d --build
# 打开 http://localhost:8000：顶部红色横幅“空卷待接管”，追加/封存被拒；
# 点击“接管空卷 · 从 1 重新发号”（确认框说明旧账保留），随后追加可见新卷 seq=1。
```

> 说明：`docker compose down -v` 只删除命名卷 `redis-data`；`./data/ledger.sqlite3`
> （回执台账/卷注册表/接管意向）与 `./backups/`（恢复点）是绑定挂载，原样保留，
> 因此控制台仍记得旧账套与旧恢复点——这正是接管幂等与跨卷校验的前提。

无 Docker 时可用 `scripts/volume_e2e.py` 一键拉起真实 Redis 7 + 同一套 Web 代码，
自动完成“普通重启续账 → 换空卷门禁 → 8 并发接管 → 同号异值 → 无标记旧备份校验 →
故障注入中断重试 → 真实 Web 崩溃重启后续接”全部断言（本轮实测 60/60，见
[`docs/evidence/volume-e2e-final.log`](docs/evidence/volume-e2e-final.log) 与
[`REPORT.md`](REPORT.md)）。

## 备份目录结构

```
./backups/
├── current -> 20261206-125603-52a59b/      # 相对符号链接，os.replace 原子切换
├── current-pointer.json                     # current 的 JSON 兜底指针
├── <seal_id>/                              # 每次封存一个目录（时间戳+随机后缀）
│   ├── backup.json                          # 备份清单：截点、文件 sha256、校验报告、完整事件流
│   ├── aof/                                 # ★ 可独立恢复的 AOF 成品（隔离重写后）
│   │   ├── appendonly.aof.manifest         #   配套 AOF 清单
│   │   ├── appendonly.aof.<n>.base.rdb      #   基础数据文件（RDB 前导）
│   │   └── appendonly.aof.<n>.incr.aof      #   增量 AOF 数据文件
│   ├── capture/                             # 直接复制的线上 AOF 原始集（取证/碰撞分析）
│   │   ├── appendonly.aof.manifest ...
│   └── logs/                               # seal.log 事件、各独立实例 redis 日志
├── work/                                    # 一次性校验/暂存目录（结束自动清理）
└── runtime/recovery/                        # 受管恢复实例的工作目录与日志
./data/
└── ledger.sqlite3                           # Flask 写入回执台账（序号→最终载荷/等候时间）
```

为什么封存流程里有“隔离实例截点对齐 + 再重写”一步：封存期间线上仍在写入，
直接复制的 AOF 可能包含截点 N 之后的记录。封存先把原始捕获在**一次性独立 Redis**
中加载校验，再在该隔离实例内删除 `N` 之后的 `sample:rec:*`、把 `sample:seq` 回退到 N，
然后由该实例自己 `BGREWRITEAOF` 产出“恰好止于截点”的规范 MP-AOF 成品；
最后用成品再启动一个**全新**独立 Redis 做二次校验（序号集合严格等于 `1..N`、
每条载荷与 SQLite 回执逐字节一致、计数器=N）。只有全部通过才提升 current。
原始捕获同时保留在 `capture/` 供审计。

## HTTP API（页面使用的同一套接口）

| 方法 | 路径 | 说明 |
|---|---|---|
| GET | `/` | 备份台页面（含顶部“数据卷接管”卡片） |
| GET | `/api/health` | 后端健康 |
| GET | `/api/status` | 线上 Redis/AOF/重写状态、**当前卷状态 `volume`**、当前恢复点、活动封存、恢复实例、故障注入状态 |
| POST | `/api/records` | 追加样例记录 `{"message": "..."}` → 回执（seq/**volume_id**/wait_ms/payload_sha256）；待接管卷返回 409 `VOLUME_NOT_TAKEN_OVER` |
| GET | `/api/receipts?limit=50&volume_id=` | 写入回执台账（每条含 `volume_id`，可按卷过滤） |
| GET | `/api/records` | 线上 Redis 当前全部样例记录 |
| POST | `/api/rewrite` | 触发线上 `BGREWRITEAOF`（已在跑则返回 already_running） |
| POST | `/api/drill/concurrent` | 同时触发重写+封存（重写期间封存演练）；待接管卷 409 |
| GET | `/api/volumes` | 卷注册表 + 当前物理卷实时状态 + 接管意向表 |
| POST | `/api/volumes/takeover` | 接管当前空卷，幂等开新账（并发/中断重试复用同一 `volume_id`）；非空卷需 `{"confirm_nonempty": true}` |
| POST | `/api/seals` | 启动封存任务（已有任务运行返回 409；待接管卷返回 409 卷门禁）；任务绑定受理时 `volume_id` |
| GET | `/api/seals` / `/api/seals/<id>` | 任务列表 / 任务事件流（含 `volume_id` 与卷核对事件） |
| GET | `/api/backups` / `/api/backups/<id>` | 恢复点列表（含 `volume_id`，支持 `?volume_id=` 过滤）/ 详情（含 backup.json） |
| POST | `/api/backups/<id>/verify` | 用该点 `aof/` 启动一次性独立 Redis，**按该点 `volume_id`（缺省 legacy）回执**完整校验 |
| POST | `/api/recovery/start` | `{"backup_id": "..."}` 启动受管恢复实例（默认 current，端口 6390） |
| POST | `/api/recovery/stop` | 停止恢复实例 |
| GET | `/api/recovery/status` / `/api/recovery/records` | 恢复实例状态（含 `volume_id`）/ 读回记录 |
| GET/POST | `/api/admin/fault` | 故障注入控制（`{"capture_fail_times": n}` 碰撞重试 / `{"takeover_interrupt_times": n}` 接管中断 / `{"reset": true}`），`ENABLE_FAULT_INJECT=0` 关闭 |

## 端到端自测

`scripts/selftest.py` 只用 Python 标准库，驱动上述 API 完成 35 项断言：
追加序号/回执、重写+封存并发、封存期间写入、截点精确性、AOF 清单与数据文件构成、
独立校验、受管恢复读回、碰撞重试成功、重试耗尽保留旧点、旧点仍可恢复。

```bash
# 对已启动的 Compose 栈（或本地原生栈）运行：
BASE_URL=http://localhost:8000 python3 scripts/selftest.py
```

`scripts/volume_e2e.py` 是**卷接管专项**自测（同样只用标准库编排，会自行拉起
真实 Redis 7 与同一套 `web/` 代码，自动做 Redis/Web 进程级重启与换卷），
覆盖任务点名的三类场景，本轮实测 60/60：

```bash
# 本机有 redis-server 时（或用 --redis-bin 指向 Redis 7 二进制；
# 解压的 Debian redis 包依赖库可用 --redis-lib 指定）：
python3 scripts/volume_e2e.py \
  --redis-bin /tmp/redis7-x/usr/bin/redis-server \
  --redis-lib /tmp/redis7-x/usr/lib/x86_64-linux-gnu \
  --workdir /tmp/rab-volume-e2e
```

- 普通重启：同一卷重启 Redis 后 `sample:seq` 保持 3，续发 4..5；
- 换空卷同号异值：门禁 409 → 8 并发接管收敛为一个 `volume_id` → 新卷 seq=1/2
  与旧卷同号回执并存 → 新卷封存按新卷回执校验、无 `volume_id` 旧备份按 `legacy`
  校验、跨卷恢复互不污染；
- 接管中断重试：故障注入中断（意向落库/标记未写）后重试复用同一 ID；
  另用 `TAKEOVER_CRASH_AFTER_INTENT=1` 让 Web 真的 `os._exit(7)`，重启后重试
  仍复用崩溃前同一账套，同一空卷仅一条意向、一个账套。

`scripts/volume_switch_race.py` 是补充竞态专项：封存已受理、处于捕获等待窗口时
物理换卷，验证封存明确失败并归受理原卷、不切 current（本轮
`VOLUME_SWITCH_RACE_OK`）。

本仓库 `docs/evidence/` 保留了本轮真实自测日志（`volume-e2e-final.log`、
`volume-switch-race.log`、`selftest-volume-baseline.log`）与证据汇总
（`volume-takeover-evidence.md`）及历史证据（见 `REPORT.md`）。

## 本地原生 Redis 自测（无 Docker 时）

开发沙箱没有 Docker 守护进程，因此本轮实测使用解压运行的 Redis 7.0.15
（Debian 包二进制，MP-AOF 格式与 `redis:7` 一致）+ 本机虚拟env 中的 Flask 运行同一套代码：

```bash
# 1) 启动原生 Redis 7（示例端口 6380，数据目录 ./data/local-live）
redis-server --port 6380 --bind 127.0.0.1 --dir "$PWD/data/local-live" \
  --appendonly yes --appenddirname appendonlydir --save "" \
  --auto-aof-rewrite-percentage 0 --protected-mode no
# 2) 启动 Web（指向原生 Redis 与本地 redis-server 二进制）
REDIS_HOST=127.0.0.1 REDIS_PORT=6380 \
LIVE_AOF_DIR="$PWD/data/local-live/appendonlydir" \
BACKUP_DIR="$PWD/backups" DATA_DIR="$PWD/data" \
REDIS_SERVER_BIN=/path/to/redis-server \
REDIS_LD_LIBRARY_PATH=/path/to/lib  \
SEAL_CAPTURE_DELAY_MS=1500 \
gunicorn -w 1 -k gthread --threads 8 -b 127.0.0.1:8000 --chdir web server:app
# 3) 自测
BASE_URL=http://127.0.0.1:8000 python3 scripts/selftest.py
```

`SEAL_CAPTURE_DELAY_MS=1500` 是自测时序辅助开关：让捕获复制前等待 1.5s，
保证“取样后发起的并发写入”稳定进入被复制的 AOF，从而确定性覆盖截点对齐剔除分支；
生产/Compose 默认 `0`。

## 代码结构

```
web/
├── Dockerfile              # FROM redis:7 + Debian python3-flask/python3-redis/gunicorn
├── requirements.txt        # 本地 venv 开发依赖（Flask 3 / redis-py 5；代码兼容 2.2/4.3）
├── server.py               # gunicorn 入口 server:app
├── backupconsole/
│   ├── config.py           # 环境变量配置（含 LIVE_VOLUME_DIR、接管崩溃钩子）
│   ├── app.py              # Flask 工厂 + 卷门禁错误处理 + 兜底错误处理
│   ├── routes.py           # 全部 HTTP API（含 /api/volumes/takeover）
│   ├── services.py         # 进程级单例（台账/卷管理器/封存管理器）
│   ├── ledger.py           # SQLite 回执台账：(volume_id,seq) 复合主键 + 旧库迁移 + 卷/意向表
│   ├── volumes.py          # 卷代次巡检、接管状态机、幂等/并发/中断重试、写入门禁
│   ├── redis_ops.py        # 原子追加 Lua、状态/重写、记录读取
│   ├── aof.py              # MP-AOF 清单解析/复制/校验/sha256
│   ├── redis_instance.py   # 子进程方式启动独立 redis-server
│   ├── seal.py             # 封存编排、卷绑定/换卷核对、按卷校验、重试、原子提升、恢复点列举
│   ├── recovery.py         # 受管恢复实例
│   └── faults.py           # 故障注入控制器（捕获碰撞 + 接管中断）
├── templates/index.html    # 中文控制台单页（含卷接管横幅、所属卷列）
└── static/style.css, app.js
redis/redis.conf            # Redis 7 MP-AOF 配置（关自动重写/关 RDB）
docker-compose.yml          # redis + web 两服务、共享数据卷（web 读写卷根标记）
scripts/selftest.py         # 35 项原有端到端断言（回归）
scripts/volume_e2e.py       # 卷接管专项 60 项断言（自管 Redis/Web 进程与换卷/重启）
scripts/volume_switch_race.py  # 受理中换卷竞态专项（封存归原卷或明确失败）
docs/evidence/              # 本轮真实自测日志与产物证据
REPORT.md                   # 已实现功能 / 实测结果 / 待补项
```
