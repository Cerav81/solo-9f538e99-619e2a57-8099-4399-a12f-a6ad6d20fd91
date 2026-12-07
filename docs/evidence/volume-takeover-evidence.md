# 卷接管专项自测证据（2026-12-07）

本文件汇总本轮“丢盘换空卷 / 接管分账”改动的实测证据。完整逐断言日志：

- `volume-e2e-final.log` —— 最终版 `scripts/volume_e2e.py` 全量运行：**通过 60 / 60，失败 0，HARNESS_EXIT=0**，无 Traceback。
- `volume-e2e-run-1.log` —— 同脚本首次全绿运行（60/60）。
- `selftest-volume-baseline.log` —— 原 `scripts/selftest.py` 35 项回归，对新代码 + gunicorn(gthread) 运行：**通过 35 / 35**，含“对齐事件精确剔除并发写入 [6,7,8,9]”“碰撞重试 attempt=3”“重试耗尽保留旧点”。

## 实测环境（本沙箱无 Docker）

- 沙箱无 `docker`/`dockerd`/`/var/run/docker.sock`、无 sudo；无法实际执行
  `docker compose up`。`docker-compose.yml` 已用 PyYAML 解析并做结构断言
  （两服务、`LIVE_VOLUME_DIR=/live-data`、web 以读写挂载 `redis-data:/live-data`、
  端口 8000/6390）。
- Redis：Debian bookworm 官方包 `redis-server/redis-tools 7.0.15-1~deb12u7`
  （连同 `libjemalloc2 5.3.0`、`liblzf1 3.6-3`）解压到 `/tmp/redis7-x` 运行，
  MP-AOF 配置与 `redis/redis.conf` 同策略。
- 主测 Web：Python 3.11 + Flask 3.0.3 + redis-py 5.0.8（target 目录
  `/workspace/.tools/pylibs`）；回归用 gunicorn 22.0.0（`-w 1 -k gthread --threads 8`，
  与 Dockerfile CMD 同构）。
- 兼容冒烟：另装 **Flask 2.2.5 + Werkzeug 2.3.8 + redis-py 4.3.6**（与
  `redis:7` 镜像内 Debian bookworm apt 包同代）在 8012 端口跑同一应用：
  状态/引导/追加/封存/校验通过；换卷后门禁 409、接管 `vol-20261207-114832-786d02`、
  接管后新卷 seq=1 追加成功（`COMPAT_TAKEOVER_OK`）。

## 最终 E2E 运行的真实账套（workdir `/tmp/rab-volume-e2e-final`，SQLite 直查）

| volume_id | 来源场景 | 指纹 st_dev:st_ino | 回执 | 封存 |
|---|---|---|---|---|
| `legacy` | 首次巡检自动登记原始卷（升级兼容） | `52:30016123` | seq 1..5（`E2E-A-1..5`，含 Redis 普通重启后续发 4..5） | `20261207-115326-9359f2` cutoff=5 verified |
| `vol-20261207-115330-c2e3fc` | 换空卷 B + 8 并发接管收敛的唯一新账 | `52:30031422` | seq 1..2（`E2E-NEW-1/2`，与 legacy 同号异值） | `20261207-115330-034b26` cutoff=2 verified |
| `vol-20261207-115336-1dba0a` | 换空卷 C + 故障注入中断后重试复用（resumed） | `52:30031419` | seq 1（`E2E-C-1-resume`） | `20261207-115336-429cb0` cutoff=1 verified |
| `vol-20261207-115338-8f0c1b` | 换空卷 D + Web `os._exit(7)` 真实重启后重试复用 | `52:30030549` | seq 1（`E2E-D-1-after-web-restart`） | （追加验证，未再封存） |

- `takeover_intents` 每个卷指纹恰好一条，最终均 `claimed`；`volumes` 表每个
  接管账套一行——并发/中断/重启均未开出第二套账。
- 手工构造的“升级前无卷标记旧备份” `backups/20260101-000000-legacyold/`
  （复制 SA 成品并从 `backup.json` 删除 `volume_id`）：
  `POST /api/backups/<id>/verify` 返回 200 `ok=true record_count=5 volume_id=legacy`；
  其受管恢复实例读回消息严格等于 `E2E-A-1..5`。
- 换卷后、接管前：`POST /api/records`、`POST /api/seals`、
  `POST /api/drill/concurrent` 均为 `409 {"code":"VOLUME_NOT_TAKEN_OVER"}`；
  同窗口旧备份校验仍 200 通过。
- 进程级验证：同一卷 Redis 重启（同 `--dir`）后 `sample:seq=3` 保持；
  卷替换通过“停 Redis → 改名 `live` 为 `vol-a-saved/vol-b-saved/vol-c-saved`
  → 新建空 `live` → 同端口起新 Redis”模拟，旧卷目录全部保留供核对。
- 崩溃钩子证据：带 `TAKEOVER_CRASH_AFTER_INTENT=1` 的 Web 在接管意向提交后
  `os._exit(7)`，harness 观测到子进程 `returncode=7`、HTTP 连接失败；
  以正常环境重启 Web 后重试，返回同一 D1 且 `resumed=true`。

## 静态检查

- `node --check web/static/app.js` 通过；HTML 中 49 个 id 与 JS 的 44 个
  `$("#id")` 引用交叉核对无缺失（新增 `volumeBanner/volumeTitle/volumeDetail/
  volumeStateTag/takeoverBtn/takeoverConfirmLabel/takeoverConfirmNonempty/volumeBadge`）。
- `python3 -m py_compile web/backupconsole/*.py web/server.py scripts/volume_e2e.py` 通过。
- 运行中 gunicorn/Flask 对 `/`、`/static/app.js`、`/static/style.css` 均 200。

## 补充：受理中换卷竞态专项（`scripts/volume_switch_race.py`）

日志：`volume-switch-race.log`（退出码 0，`VOLUME_SWITCH_RACE_OK`）。
手法：legacy 卷追加 1 条 → 启动封存（`SEAL_CAPTURE_DELAY_MS=5000` 拉长首次
捕获前窗口）→ 轮询到 `phase=capture cutoff=1` 后立即“停 Redis → 旧 live 改名
`vol-a-saved` → 新建空 live → 同端口起新 Redis”。实测：

- 封存最终 `status=failed`、`volume_id=legacy`（归受理原卷）；
- 错误明确为：`SealError: 封存受理后线上卷身份已变化（受理账套=legacy，
  当前状态=awaiting_takeover，当前卷=None）；本次封存只能归到原卷或明确失败，
  已终止且不替换 current。`（由捕获重试第 2 轮的卷核对 `VolumeSwitchError`
  快速失败产生）；
- 失败 `backup.json` 为 `status=failed volume_id=legacy`；`backups/current`
  不存在（未提升）；
- 换卷后追加仍 `409 VOLUME_NOT_TAKEN_OVER`。

