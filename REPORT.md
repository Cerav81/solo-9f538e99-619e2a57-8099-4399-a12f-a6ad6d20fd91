# 验收报告：Redis 7 AOF 备份台 · 数据卷接管与分账（v2）

日期：2026-12-07　项目目录：`/workspace`　交付入口：`docker compose up -d --build` → <http://localhost:8000>

本轮在 v1（MP-AOF 截点封存 + 独立 Redis 逐字节校验 + 碰撞重试 + 原子切换
current，35 项 API 自测）基础上，实现值班场景的**数据卷代次（volume epoch）
接管**：线上 Redis 丢盘换空卷后，值班员在备份页接管空卷、序号从 1 重新发号；
接管前拒绝追加与封存；普通重启继续原账；新旧卷同序号回执各自保留；恢复点
始终按取样时所属卷回执校验（含升级前无卷标记的旧备份）；换卷前已受理的
追加/封存只归原卷或明确失败；接管并发提交或 Web 中途重启后重试，同一空卷
只开一套新账。

## 一、需求与实现对照

| 需求（原题要点） | 实现 | 验证 |
|---|---|---|
| 丢盘换空卷后可在备份页接管空卷、从 1 重新发号 | 新增 `web/backupconsole/volumes.py` `VolumeManager`：`POST /api/volumes/takeover` 生成 `vol-<时间戳>-<hex6>` 账套，原子写卷根标记 `backupconsole-volume.json`、写 Redis 键 `backupconsole:volume_id`、SQLite 登记 `volumes`/`meta.active_volume_id`；空卷 Redis 无 `sample:seq`，原 Lua `INCR` 自然从 1 起 | E2E 阶段 3/4：接管后首条回执 `seq=1`；最终运行四个账套回执区间分别为 legacy 1..5、V1 1..2、C1 1、D1 1 |
| 接管前拒绝追加和封存 | 路由受理前统一 `volume_manager.guard_writable()`；非 `active` 抛 `VolumeGuardError`，`app.py` 全局处理器返回 409 + 稳定 `code` + 当前卷状态。`/api/records`、`/api/seals`、`/api/drill/concurrent` 三处门禁；前端顶部横幅在 `awaiting_takeover/unclaimed_nonempty/unknown` 时锁定三个按钮 | E2E：换空卷后三接口均 `409 VOLUME_NOT_TAKEN_OVER`；人工冒烟同样复现 |
| 普通重启继续原来的账 | 卷身份锚定在**数据卷根标记文件**（与 AOF 同卷，Redis/Web 进程重启不删）+ Redis 身份键（随 AOF）；`inspect()` 每次实时读标记，标记在即 `active` 且 `volume_id` 不变；序号由 Redis AOF 持久化 | E2E 阶段 1：同一 `--dir` 重启 Redis 后 `sample_seq=3`，续发序号 4、5，回执全归 `legacy` |
| 新旧卷同序号各自保留回执 | `ledger.py` 迁移为 `receipts` 复合主键 `PRIMARY KEY (volume_id, seq)`；旧表自动重建并把旧回执全部归入 `legacy`；`add_receipt(volume_id,...)`、`receipts(volume_id=...)`、`payloads_up_to(cutoff, volume_id)` 全部带卷维度；回执 API/页面表格新增“所属卷账套”列 | E2E 阶段 4：`(legacy,1)=E2E-A-1` 与 `(V1,1)=E2E-NEW-1` 并存；SQLite 直查 `seq=1` 两行、两个 volume |
| 恢复点始终用取样时所属卷回执校验，含升级前无卷标记旧备份 | 封存任务受理时绑定 `job.volume_id` 并写入 `backup.json.volume_id`；封存末段与页面“校验”都把该 ID 传给 `verify_backup_artifact(..., volume_id=)`，只取该卷回执比对；缺字段一律按 `LEGACY_VOLUME_ID="legacy"`；旧 SQLite 台账迁移同归 legacy | E2E：新卷 SB 用 V1 回执校验恰好 1..2 通过；手工复制 SA 并删除 `volume_id` 造的 `20260101-000000-legacyold` 校验 200 `ok record_count=5 volume_id=legacy`，恢复读回 A-1..5 |
| 换卷前已受理的追加和封存只能归原卷或明确失败 | 追加在门禁通过瞬间绑定 `volume_id`，Redis 失败返回 502 且不写台账；封存 `start_seal(volume_id=)` 固定账套，执行期在连接后与**每次捕获前** `assert_same_volume()` 核对标记/Redis 身份；中途换卷抛 `VolumeSwitchError`（捕获循环中不可重试、立即失败），失败 `backup.json` 带 volume_id、不调用 `promote_current` | 新增 `scripts/volume_switch_race.py` 真实竞态实测：封存捕获延迟窗口内换卷，任务 failed 且错误明确“卷身份已变化…归到原卷或明确失败”，meta 仍为 legacy、current 未动、门禁仍 409（`docs/evidence/volume-switch-race.log`）；v1“终败保留 current”35 项回归仍全过 |
| 接管被并发提交，同一空卷只开一套新账 | 进程内 `RLock` + `DATA_DIR/takeover.lock` 的 `fcntl.LOCK_EX` 串行；串行后重新巡检，已 active 直接收敛返回 `already=true` | E2E 8 线程并发：8 个 2xx、唯一 `volume_id`、恰好 1×201 + 7×200；SQLite 该指纹一条 intent、一个 volume 行 |
| 途中 Web 重启后再试，同一空卷只开一套新账 | 接管先以卷目录指纹 `st_dev:st_ino` 为键写 `takeover_intents(prepared, volume_id)` 与 `volumes(taking_over)` 并提交，**然后**才写卷标记；重试/重启后按指纹命中 intent 复用同一 ID（`resumed=true`），标记原子 rename 为物理认领；另有 `TAKEOVER_CRASH_AFTER_INTENT=1` 测试钩子在提交后 `os._exit(7)` | E2E 5a 故障注入中断（500 `TAKEOVER_INTERRUPTED`）→ 重试同 ID `resumed`；5b 真实 Web 崩溃 rc=7 → 重启 Web → 重试得到崩溃前 D1 `resumed=true`，该指纹仅 1 条意向/1 个账套/最终 claimed |
| 用 Docker Compose 启动备份页 | `docker-compose.yml`：web 增加 `LIVE_VOLUME_DIR=/live-data`，共享卷由 `:ro` 改为读写（卷根要写标记）；镜像无新增依赖（`fcntl/sqlite3` 均标准库）；Compose YAML 解析与结构断言通过 | 本沙箱无 Docker 守护进程（见第二节），未能实际 `compose up`；改用与 CMD 同构的 gunicorn + 真实 Redis 7 跑 35 项回归，并在 Flask 2.2/redis-py 4.3（镜像同代依赖）下跑通新功能冒烟 |
| 交付前核对改动、自测三类场景、说明实现/实测/待补 | 见第三~五节与 `docs/evidence/`；改动清单见第六节 | `volume_e2e.py` 60/60、`selftest.py` 35/35、兼容冒烟通过、静态检查通过 |

## 二、实现要点

### 1. 卷身份与状态机（新模块 `web/backupconsole/volumes.py`）

- **物理锚点**：`<LIVE_VOLUME_DIR>/backupconsole-volume.json`（默认取
  `LIVE_AOF_DIR` 父目录；Compose 显式设 `/live-data`，即 redis 服务 `/data`
  同一命名卷根）。标记经临时文件 + `os.replace` + 目录 fsync 原子落盘，内容含
  `volume_id/kind/fingerprint/marker_uuid/created_at/origin`。
- **辅助锚点**：Redis 键 `backupconsole:volume_id`（与业务键 `sample:seq`、
  `sample:rec:*` 分离，截点对齐只删 `sample:rec:*`、回写 `sample:seq`，不碰
  卷键）。标记文件丢失但 Redis 键在时自动回写修复。
- **巡检分类**（`inspect()`，每次 `/api/status`、写入门禁、封存核对都实时调用，
  不做长缓存）：标记存在→`active`（并把台账 active 指针 reconcile 到标记卷）；
  无标记有 Redis 卷键→修复为 active；全无身份时，若 `legacy_bootstrapped`
  未置位且活跃指针为空/`legacy`，执行**首次/升级引导**把当前卷登记为
  `legacy`（旧现场升级与全新部署都不断账）；否则按 Redis 业务键/文件大小判定
  空卷→`awaiting_takeover`，非空→`unclaimed_nonempty`（接管需显式
  `confirm_nonempty`，防把有数据的卷误当空卷重发号）。
- **空卷判定的坑**：Redis 7 在全新空目录开 MP-AOF 也会生成 manifest + 约 89B
  空 RDB 前导 + 0B incr，故不能以“manifest/文件存在”判非空；可达时以
  `sample:seq>0`、`sample:rec:*` 扫描、卷键为准，不可达才用数据文件总大小
  `<256B` 保守兜底（fail-closed）。
- **接管幂等**：进程内 RLock + `DATA_DIR/takeover.lock` 的 `fcntl` 排他锁；
  卷指纹 `st_dev:st_ino` 作为 `takeover_intents` 主键；意向先提交、标记后写，
  保证任意中断点重试都收敛到同一 `volume_id`。

### 2. 台账分账与旧库迁移（`ledger.py`）

- 新 schema：`receipts(volume_id TEXT DEFAULT 'legacy', seq INTEGER, ...,
  PRIMARY KEY(volume_id, seq))`；新增 `volumes`、`meta(key,value)`、
  `takeover_intents` 表；`seals` 增加 `volume_id` 列。
- 旧库检测到 receipts 仍是单列 `seq PRIMARY KEY` 时，在锁内建表→把全部旧
  回执以 `legacy` 复制→DROP/RENAME；并把 `meta.active_volume_id` 初始化为
  `legacy`（不置 `legacy_bootstrapped`，留给首次巡检补写卷标记）。
- 所有回执读取/比对方法增加 `volume_id` 参数；`payloads_up_to` 只取指定卷。

### 3. 封存链路（`seal.py` / `routes.py` / `recovery.py`）

- `SealJob` 增加 `volume_id/volume_label`；`SealManager.start_seal(volume_id=...)`
  由路由在门禁通过后传入；`execute_seal(job, ledger, volume_manager)` 开工先
  核对卷身份并发出 `volume` 事件，捕获重试循环每轮再核对；`VolumeSwitchError`
  走不可重试快速失败。
- 成功/失败 `backup.json` 都带 `volume_id`；成功 meta 的 `verification` 与
  `job.result` 也带卷 ID；校验报告含 `volume_id`。
- 路由新增 `GET /api/volumes`、`POST /api/volumes/takeover`；`/api/status`
  增加 `volume` 块，`/api/backups` 与回执列表带 `volume_id`/过滤；
  `/api/admin/fault` 增加 `takeover_interrupt_times`；`app.py` 注册
  `VolumeGuardError` 处理器（带 `code` 与 `state`）。
- 受管恢复状态返回 `volume_id`（取自 backup.json，缺省 legacy）。

### 4. 前端（`templates/index.html` + `static/app.js` + `style.css`）

- 顶部新增“数据卷接管”横幅：active 绿色（卷 ID/标记时间/序号/账套数/引导说明）、
  待接管红色（原账套、无标记、门禁说明 + “接管空卷·从 1 重新发号”按钮 +
  非空卷确认勾选）、未知灰色 fail-closed。
- 接管按钮带 `confirm` 说明（重发号、旧账保留、并发/重启幂等），调用后刷新
  状态/回执/清单；对 `TAKEOVER_INTERRUPTED` 给出“再次点击重试、复用同一账套”
  提示。
- 回执表与恢复点表各加“所属卷账套”列（`原卷`/`新卷 xxxxxx` 标签，title 为完整
  volume_id），空态 colspan 同步；最新回执卡、当前恢复点卡、恢复状态、校验报告
  均显示卷；门禁关闭时禁用追加/封存/演练按钮并改写作写入标签；故障状态标签
  同时显示捕获注入与接管中断余量。零外部依赖，`node --check` 通过，49 个 HTML
  id 与 44 个 JS 引用交叉核对无缺失。

### 5. Compose

- `docker-compose.yml`：web 环境加 `LIVE_VOLUME_DIR: /live-data`；共享卷挂载
  由 `redis-data:/live-data:ro` 改为 `redis-data:/live-data`（仅卷根多一个标记
  文件，封存仍只读 `appendonlydir`）。`./data`、`./backups` 绑定挂载不变，
  `docker compose down -v` 只删命名卷，台账与恢复点保留——这是换卷后控制台
  仍记得旧账并保证接管幂等的前提。

## 三、实测环境（如实说明）

- 本 Agent 沙箱**没有 Docker CLI、dockerd、`/var/run/docker.sock`，也没有 sudo**
  （`/usr/local/bin/docker-entrypoint.sh` 是 Node 基础镜像的同名脚本，与
  Docker 无关），因此本轮仍**无法实际执行 `docker compose up --build`**。
  Compose 交付物已通过 PyYAML 解析与结构断言；业务代码在沙箱内用**真实
  Redis 7.0.15**（Debian `redis-server/redis-tools 7.0.15-1~deb12u7` 解压，
  含 libjemalloc2/liblzf1）+ 同一套 `/workspace/web` 代码完成端到端验证。
- 主测依赖：Python 3.11 + Flask 3.0.3 + redis-py 5.0.8；回归用 gunicorn 22
  （`-w 1 -k gthread --threads 8`，与镜像 CMD 同构），并设
  `SEAL_CAPTURE_DELAY_MS=1500` 确定性覆盖截点对齐剔除分支。
- 兼容冒烟：另装 Flask 2.2.5 + Werkzeug 2.3.8 + redis-py 4.3.6（与
  `redis:7` 镜像内 bookworm apt 的 `python3-flask/python3-redis/gunicorn`
  同代）跑同一应用：原卷追加/封存/校验通过；换卷后门禁与接管流程通过。
- 静态：`node --check app.js`、全部 Python `py_compile`、Compose YAML 校验、
  DOM id 一致性核对均通过。

## 四、自测结果

### 1. 卷接管专项 `scripts/volume_e2e.py`：60/60 通过

命令：`PYTHONPATH=/workspace/.tools/pylibs python3 scripts/volume_e2e.py
--workdir /tmp/rab-volume-e2e-final`（日志
[`docs/evidence/volume-e2e-final.log`](docs/evidence/volume-e2e-final.log)，退出码 0，
无 Traceback；证据汇总见
[`docs/evidence/volume-takeover-evidence.md`](docs/evidence/volume-takeover-evidence.md)）。
脚本只用标准库编排，自行拉起/停止真实 Redis 与 Web，自动做 Redis 普通重启、
三次卷目录切换（`live` 改名保存 + 新建空目录同端口）、8 线程并发接管、
故障注入中断、以及带 `os._exit(7)` 钩子的真实 Web 重启。

三类点名场景的关键断言（全部 PASS）：

- **普通重启**：`同一卷普通重启后 Redis PONG` →
  `普通重启后 sample:seq 仍为 3（AOF 续账，不重新发号）` →
  `普通重启后续发序号 4..5（继续原来的账）` → 原卷封存
  `20261207-115326-9359f2`（legacy，cutoff=5）校验恰好 1..5。
- **换空卷后同号异值**：`接管前追加/封存/演练均 409 VOLUME_NOT_TAKEN_OVER`；
  `8 个并发接管全部 2xx`、`并发接管同一空卷只产生一个 volume_id`
  （`vol-20261207-115330-c2e3fc`，1×201 + 7×200）；
  `新卷序号从 1 重新发号（1,2）`；
  `新旧卷同序号 1/2 各自保留回执且值不同`（legacy `E2E-A-1/2` vs 新卷
  `E2E-NEW-1/2`，SQLite 复合主键直查两行）；新卷封存
  `20261207-115330-034b26`（V1，cutoff=2）按 V1 回执校验通过、受管恢复读回
  新值；无 `volume_id` 的旧备份 `20260101-000000-legacyold` 按 legacy 校验
  通过并恢复 A-1..5；新卷时代复验原卷 SA 仍通过。
- **接管中断重试**：5a 注入 1 次接管中断 → 首调 500 `TAKEOVER_INTERRUPTED`、
  标记未写、intent=`prepared`、volume=`taking_over`（C1
  `vol-20261207-115336-1dba0a`）→ reset 后重试 `201 resumed=true` 复用 C1、
  标记/意向 claimed，续接 seq=1 并封存 `20261207-115336-429cb0` 成功；
  5b 换 D 卷并以 `TAKEOVER_CRASH_AFTER_INTENT=1` 启动 Web → 接管使进程
  `returncode=7`（观测到真实退出）、意向 D1
  `vol-20261207-115338-8f0c1b` 已落库、标记未写 → 正常重启 Web → 重试
  `resumed=true` 得到同一 D1；`同一空卷 D 只有一条接管意向、一个账套且已
  claimed`；重启后续接追加 seq=1 成功。

### 2. 原有回归 `scripts/selftest.py`：35/35 通过（新代码 + gunicorn）

命令：`BASE_URL=http://127.0.0.1:8000 python3 scripts/selftest.py`
（日志 [`docs/evidence/selftest-volume-baseline.log`](docs/evidence/selftest-volume-baseline.log)，
退出码 0）。关键旧不变量全部保持：截点=取样前最新序号（N0=5）、对齐事件精确
剔除并发写入 `[6,7,8,9]`、备份含 manifest+base.rdb+incr.aof、独立校验恰好
1..N、受管恢复逐字一致、碰撞注入 2 次后第 3 次成功（#2 attempts=3）、
10 次注入使 #3 重试耗尽失败且 current 保持 #2、#2 仍可恢复读回 1..10。
本轮三个封存的 `backup.json` 均带 `volume_id=legacy`（#1 cutoff5、#2 cutoff10
attempts3、#3 failed cutoff11），说明 v1 流程在卷分账下行为不变。

### 3. 兼容冒烟（Flask 2.2.5 / redis-py 4.3.6，镜像同代）

8012 端口同一应用：健康 200；首次巡检登记 legacy 并写标记；追加 2 条
（seq 1/2，legacy）；封存 `20261207-114819-77f6b9` 成功、校验
`ok=true count=2 volume_id=legacy`；换空卷后状态 `awaiting_takeover`、
追加/封存 409 卷码；接管得到 `vol-20261207-114832-786d02`（201），接管后
追加 `201 seq=1` 归新卷。日志在 `/tmp/rab-compat/logs/web.log`。

### 4. 受理中换卷竞态专项 `scripts/volume_switch_race.py`：通过

命令：`python3 scripts/volume_switch_race.py`（日志
[`docs/evidence/volume-switch-race.log`](docs/evidence/volume-switch-race.log)，
退出码 0）。封存已受理（legacy，cutoff=1）并进入捕获等待窗口时物理换卷，
封存在第 2 轮捕获前的卷核对处快速失败，错误原文：

> `SealError: 封存受理后线上卷身份已变化（受理账套=legacy，当前状态=
> awaiting_takeover，当前卷=None）；本次封存只能归到原卷或明确失败，已终止且
> 不替换 current。`

失败 `backup.json` 仍记 `volume_id=legacy`，`backups/current` 未创建，
换卷后写入仍被 409 门禁拒绝。这直接验证了“换卷前已受理的封存只能归原卷或
明确失败”。

### 5. 交付前核对

- 改动/新增文件清单见第六节；所有 Python 模块编译通过、JS 语法与 DOM id 核对
  通过、Compose YAML 校验通过。
- 自测产生的常驻进程已全部停止，测试端口（8000/8010/8012/6380/6381/6382/6390-6392）
  已确认无监听；测试运行态都在 `/tmp/rab-*` 与 `/tmp/rab-volume-e2e*`，
  仓库内 `backups/`、`data/` 保持交付时的空占位（`.gitkeep`），未把自测台账/
  备份混入交付目录。

## 五、待补项 / 已知限制

1. **未在本沙箱实际构建/启动 Compose**（环境无 Docker 守护进程且无 root/sudo）。
   Compose 语法/挂载/环境已校验，业务代码经 gunicorn 同构运行与 Flask 2.2/redis
   4.3 兼容冒烟；首次在有 Docker 的环境执行 `docker compose up -d --build`
   时建议观察镜像构建（apt 装包）与 `docker compose ps`/健康检查，并按 README
   “Compose 下演练丢盘换空卷”用 `down -v && up` 做一次端到端演练
   （等价路径已由 `volume_e2e.py` 用原生进程+目录换卷覆盖）。
2. **未做真实浏览器自动化**（无 Chromium/Playwright）；前端经 `node --check`、
   DOM id 一致性核对、静态资源 200 与 API 级 60+35 项 E2E 覆盖（页面调用的就是
   同一套接口）。建议在有浏览器的环境人工点一遍接管横幅的确认/取消/重试文案。
3. 卷指纹使用挂载根目录 `st_dev:st_ino`：对“同一命名卷的 Web/Redis 重启”稳定；
   极端情况下宿主设备号复用或非 Docker 绑定挂载换卷可能改变指纹——此时会按新
   指纹再开账（语义上等同新物理卷，符合“换空卷开新账”），旧意向保留在表中可
   审计。若后续要更强的卷身份，可改为在卷上写 UUID 并以该 UUID 为去重键
   （标记文件已是该 UUID 的载体，当前用指纹做中断去重、标记做最终认领）。
4. 封存任务表仍在 gunicorn 单 worker 进程内存（每任务另有 `backup.json` 与
   `logs/seal.log` 落盘）；Web 进程重启后“进行中”的封存不自动续跑（已完成
   恢复点与卷台账不受影响，`GET /api/seals/<id>` 回退读 backup.json）。卷接管
   本身是同步幂等操作且状态全部落 SQLite/卷标记，不受此限制。多副本需外部
   任务队列与共享 SQLite/Postgres。
5. 接管/写入门禁依据“卷标记 + Redis 业务键”判定；若运维在 Redis 运行中直接
   替换底层卷但**没有重启 Redis 进程**（TCP 仍连旧进程），控制台看到的 Redis
   状态与共享挂载可能短暂不一致；真实“丢盘换卷”通常伴随 Redis 容器/进程重建，
   E2E 也是停进程→换目录→起新进程。封存执行期的逐轮卷核对能捕获封存途中换卷。
6. 恢复点仍存本地绑定卷 `./backups`，台账在 `./data/ledger.sqlite3`（SQLite
   单文件、单连接 + 进程锁；多 Web 副本需换数据库）；无异地/对象存储、加密与
   轮转。API 仍无认证鉴权，镜像默认开故障注入；对外部署应设
   `ENABLE_FAULT_INJECT=0` 并加反向代理鉴权/TLS。
7. `TAKEOVER_CRASH_AFTER_INTENT` 与 `takeover_interrupt_times` 是演练钩子
   （默认关闭/仅故障注入接口），生产 Compose 未设置崩溃钩子；故障注入接口在
   `ENABLE_FAULT_INJECT=0` 时返回 403。
8. 代码改动目前在工作区未提交 git（按约定仅在用户要求时提交）；本轮新增
   `web/backupconsole/volumes.py`、`scripts/volume_e2e.py` 与证据文件。

## 六、本轮改动文件核对（相对交付基线 HEAD）

| 文件 | 性质 | 内容 |
|---|---|---|
| `web/backupconsole/volumes.py` | 新增 | 卷状态机、标记/指纹/意向、幂等接管、门禁与换卷异常 |
| `web/backupconsole/ledger.py` | 修改 | `(volume_id,seq)` 复合主键迁移、`volumes/meta/takeover_intents` 表、卷维度查询 |
| `web/backupconsole/config.py` | 修改 | `LIVE_VOLUME_DIR`、`VOLUME_MARKER_NAME`、`TAKEOVER_CRASH_AFTER_INTENT` |
| `web/backupconsole/faults.py` | 修改 | 接管中断注入计数与 `maybe_takeover_interrupt` |
| `web/backupconsole/services.py` | 修改 | 构造 `VolumeManager(ledger)` 并注入 `SealManager` |
| `web/backupconsole/seal.py` | 修改 | 任务绑定卷、执行期/捕获前卷核对、按卷校验、meta 带 volume_id、换卷快速失败 |
| `web/backupconsole/routes.py` | 修改 | 三写入门禁、`/api/volumes` 与接管接口、状态/清单/回执卷字段、接管故障参数 |
| `web/backupconsole/app.py` | 修改 | `VolumeGuardError` → JSON+code+HTTP 状态处理器 |
| `web/backupconsole/recovery.py` | 修改 | 恢复状态带 `volume_id` |
| `web/templates/index.html` | 修改 | 卷接管横幅、回执/恢复点“所属卷”列与 colspan |
| `web/static/app.js` | 修改 | 横幅渲染/门禁锁按钮/接管交互/卷标签/中断提示 |
| `web/static/style.css` | 修改 | 横幅与卷标签样式 |
| `docker-compose.yml` | 修改 | `LIVE_VOLUME_DIR=/live-data`、共享卷改读写挂载 |
| `README.md` | 修改 | 卷接管语义、Compose 换卷演练、API 表、自测与结构更新 |
| `scripts/volume_e2e.py` | 新增 | 卷接管专项 60 项进程级 E2E 编排 |
| `scripts/volume_switch_race.py` | 新增 | 受理中换卷竞态专项（封存必须归原卷或明确失败） |
| `docs/evidence/volume-e2e-final.log`、`volume-e2e-run-1.log`、`selftest-volume-baseline.log`、`volume-switch-race.log`、`volume-takeover-evidence.md` | 新增 | 本轮实测日志与证据汇总 |

复现：

```bash
# 有 Docker 的交付环境
cd /workspace && docker compose up -d --build
BASE_URL=http://localhost:8000 python3 scripts/selftest.py          # 35 项回归
python3 scripts/volume_e2e.py --redis-bin <redis7-server> \
  --redis-lib <redis-lib-dir> --workdir /tmp/rab-volume-e2e       # 60 项卷专项
python3 scripts/volume_switch_race.py                              # 换卷竞态专项
```
