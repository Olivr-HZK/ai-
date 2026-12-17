#!/bin/zsh
# 换人监听服务包装：只读监听 + 换人执行器，两个循环各自守护；由 launchd 保活。
set -u
cd "$(dirname "$0")/.." || exit 1

mkdir -p data/replica-pool-watch data/replica-pool-run
# Replica 默认换人音频被拒后自动切换 happywan，换人监听默认关闭本地去配乐。
export REPLICA_POOL_DISABLE_BGM="${REPLICA_POOL_DISABLE_BGM:-1}"
SELECTIVE_ARGS=()
if [[ "${REPLICA_POOL_SELECTIVE_SWAP:-0}" == 1 ]]; then
  SELECTIVE_ARGS=(--selective-swap)
fi

# 只清理本池旧串行进程，不匹配翻译池；并行工作进程由领取锁防重。
pkill -f "scripts/replica_pool_watch.py" 2>/dev/null
pkill -f "scripts/replica_pool_run.py --auth-mode device --run-dir data/replica-pool-run([[:space:]]|$)" 2>/dev/null
sleep 1

( while true; do
    .venv/bin/python scripts/replica_pool_watch.py --run-dir data/replica-pool-watch --interval 60 "${SELECTIVE_ARGS[@]}"
    sleep 10
  done ) &
WATCH=$!

( while true; do
    .venv/bin/python -u scripts/replica_pool_run.py --auth-mode device --run-dir data/replica-pool-run --watch --max-workers 3 --scan-interval 10 "${SELECTIVE_ARGS[@]}"
    sleep 120
  done ) &
RUN=$!

trap 'kill $WATCH $RUN 2>/dev/null' EXIT INT TERM
wait
