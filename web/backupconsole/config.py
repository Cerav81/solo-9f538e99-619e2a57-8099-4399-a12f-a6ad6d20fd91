"""运行配置：全部通过环境变量覆盖，便于 Docker Compose 与本地原生 Redis 自测。"""
import os
from pathlib import Path


def _int(name: str, default: int) -> int:
    try:
        return int(os.environ.get(name, str(default)))
    except (TypeError, ValueError):
        return default


# web/ 目录（容器内为 /app），包目录是 web/backupconsole
WEB_ROOT = Path(__file__).resolve().parent.parent
REPO_ROOT = WEB_ROOT.parent

BACKUP_DIR = Path(os.environ.get("BACKUP_DIR", str(REPO_ROOT / "backups")))
DATA_DIR = Path(os.environ.get("DATA_DIR", str(REPO_ROOT / "data")))
LEDGER_PATH = DATA_DIR / "ledger.sqlite3"

# 线上 Redis（被备份的业务 Redis）
REDIS_HOST = os.environ.get("REDIS_HOST", "127.0.0.1")
REDIS_PORT = _int("REDIS_PORT", 6379)
REDIS_DB = _int("REDIS_DB", 0)
REDIS_PASSWORD = os.environ.get("REDIS_PASSWORD") or None
REDIS_SOCKET_TIMEOUT = _int("REDIS_SOCKET_TIMEOUT", 10)

# 线上 Redis 的多部分 AOF 目录（内含 appendonly.aof.manifest）。
# Compose 中把 redis 服务的数据卷只读/读写挂载到 /live-data。
LIVE_AOF_DIR = Path(os.environ.get("LIVE_AOF_DIR", "/data/appendonlydir"))

# 线上 Redis 的数据卷根目录（redis.conf 的 dir，即命名卷挂载点）。
# 卷接管标记文件 backupconsole-volume.json 就写在这里：它与 AOF 同处一个物理卷，
# 普通 Redis/Web 重启后仍在；丢盘换空卷后随旧卷一起消失，是“卷代次”的物理锚点。
# 默认取 AOF 目录的父目录（容器内即 /data）。
LIVE_VOLUME_DIR = Path(
    os.environ.get("LIVE_VOLUME_DIR", str(LIVE_AOF_DIR.parent))
)
VOLUME_MARKER_NAME = os.environ.get("VOLUME_MARKER_NAME", "backupconsole-volume.json")

# 自测/演练钩子：接管意向落库后、卷标记写入前让 Web 进程立即退出（模拟接管途中
# Web 重启）。仅专用端到端脚本启用；生产/Compose 默认 0。
TAKEOVER_CRASH_AFTER_INTENT = os.environ.get("TAKEOVER_CRASH_AFTER_INTENT", "0") in (
    "1",
    "true",
    "True",
)

# 用于启动“独立校验/恢复 Redis”的二进制（容器内与 redis 服务同为 redis:7 镜像）
REDIS_SERVER_BIN = os.environ.get("REDIS_SERVER_BIN", "redis-server")
# 本地用解压的 Debian redis 包时，需要附带的 liblzf/libjemalloc 库路径
REDIS_LD_LIBRARY_PATH = os.environ.get("REDIS_LD_LIBRARY_PATH", "")

# 受管恢复实例的固定端口（Compose 发布 6390）
RECOVERY_PORT = _int("RECOVERY_PORT", 6390)
# 一次性校验实例绑定回环地址即可（仅本容器内 Flask 访问）
INSTANCE_BIND = os.environ.get("INSTANCE_BIND", "127.0.0.1")

# 封存捕获阶段碰撞重试次数（含首次）
SEAL_MAX_ATTEMPTS = _int("SEAL_MAX_ATTEMPTS", 3)
REWRITE_WAIT_TIMEOUT = _int("REWRITE_WAIT_TIMEOUT", 180)
INSTANCE_START_TIMEOUT = _int("INSTANCE_START_TIMEOUT", 25)

# 自测时序辅助：每次捕获复制前额外等待毫秒数（默认 0，生产不受影响）。
# 本地/CI 端到端自测时设为 ~1500，可让“封存取样后发起的并发写入”稳定进入
# 被复制的 AOF，从而确定性覆盖“截点对齐剔除越界记录”分支。
CAPTURE_DELAY_MS = _int("SEAL_CAPTURE_DELAY_MS", 0)

ENABLE_FAULT_INJECT = os.environ.get("ENABLE_FAULT_INJECT", "1") not in (
    "0",
    "false",
    "False",
    "",
)

APP_VERSION = "1.0.0"


def ensure_dirs() -> None:
    BACKUP_DIR.mkdir(parents=True, exist_ok=True)
    DATA_DIR.mkdir(parents=True, exist_ok=True)
    (BACKUP_DIR / "work").mkdir(parents=True, exist_ok=True)
    (BACKUP_DIR / "runtime").mkdir(parents=True, exist_ok=True)
