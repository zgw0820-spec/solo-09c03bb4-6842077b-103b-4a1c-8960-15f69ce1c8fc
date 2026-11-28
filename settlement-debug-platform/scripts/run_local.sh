# 本地无 Docker 时的启动辅助（Linux/macOS）
# 用法：
#   ./scripts/run_local.sh settlement   # 只起结算服务 :8000
#   ./scripts/run_local.sh management   # 只起管理服务 :8080（需先起结算服务）
#   ./scripts/run_local.sh all          # 同时起两个服务（前台两个进程，Ctrl-C 一起退出）
#
# 依赖需先安装到本地前缀，例如：
#   python3 -m pip install --prefix=.pylibs -r requirements.txt
set -euo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
PYLIBS="${PYLIBS:-$ROOT/.pylibs}"
PY_SITE="$(find "$PYLIBS" -maxdepth 3 -type d -name site-packages | head -1)"
if [ -z "$PY_SITE" ]; then
  echo "未找到本地依赖目录 $PYLIBS，请先：python3 -m pip install --prefix=.pylibs -r requirements.txt" >&2
  exit 1
fi
export PYTHONPATH="$ROOT:$PY_SITE"
export LOG_DIR="${LOG_DIR:-$ROOT/data/logs}"
export SETTLEMENT_BASE="${SETTLEMENT_BASE:-http://127.0.0.1:8000}"
mkdir -p "$LOG_DIR"

start_settlement() {
  exec python3 -m uvicorn settlement.app.main:app --host 0.0.0.0 --port 8000
}
start_management() {
  exec python3 -m uvicorn management.app:app --host 0.0.0.0 --port 8080
}

case "${1:-}" in
  settlement) start_settlement ;;
  management) start_management ;;
  all)
    python3 -m uvicorn settlement.app.main:app --host 0.0.0.0 --port 8000 &
    pid_s=$!
    python3 -m uvicorn management.app:app --host 0.0.0.0 --port 8080 &
    pid_m=$!
    trap 'kill $pid_s $pid_m 2>/dev/null || true' INT TERM
    wait
    ;;
  *)
    echo "用法: $0 {settlement|management|all}" >&2
    exit 2
    ;;
esac
