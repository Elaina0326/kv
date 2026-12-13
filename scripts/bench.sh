#!/usr/bin/env bash
[ -n "${BASH_VERSION:-}" ] || exec bash "$0" "$@"
set -uo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
BUILD="${BUILD_DIR:-$ROOT/build}"
BIN_CLI="$BUILD/raftkv-cli"
ADDRS="${ADDRS:-127.0.0.1:9201,127.0.0.1:9202,127.0.0.1:9203}"
OPS="${OPS:-20000}"
KEYS="${KEYS:-2000}"
CONC="${CONC:-8}"
VSIZE="${VSIZE:-64}"
REPORT_DIR="${REPORT_DIR:-$ROOT/reports}"
TS="$(date +%Y%m%d-%H%M%S)"
REPORT="$REPORT_DIR/bench-$TS.md"

[ -x "$BIN_CLI" ] || { echo "找不到 $BIN_CLI，先编译：cmake -S . -B build && cmake --build build -j"; exit 1; }

if ! "$BIN_CLI" --addrs "$ADDRS" status 2>/dev/null | awk 'NR>1 && $2=="leader"{found=1} END{exit !found}'; then
  echo "集群里没有 leader（$ADDRS）。先按 README「快速开始」起三个节点。"
  exit 1
fi

field_ops() { awk -F: '/ops\/s/{gsub(/[^0-9]/, "", $2); print $2}'; }
field_lat() { # 输出 4 个数：p50 p90 p99 max
  awk -F: '/p50/{print $2}' | sed 's/p[0-9][0-9]*//g; s/max//g' | grep -oE '[0-9]+(\.[0-9]+)?'
}

ROWS=()
FAILED=0

run_one() { # run_one <名字> <ops> <并发> <读比例>
  local name=$1 ops=$2 conc=$3 ratio=$4 out
  # 预热：把建连、页缓存、CPU 频率拉起来，避免首轮偏慢污染数据
  "$BIN_CLI" --addrs "$ADDRS" bench --ops 500 --concurrency "$conc" \
      --read-ratio "$ratio" --keys "$KEYS" --value-size "$VSIZE" > /dev/null 2>&1
  out=$("$BIN_CLI" --addrs "$ADDRS" bench --ops "$ops" --concurrency "$conc" \
        --read-ratio "$ratio" --keys "$KEYS" --value-size "$VSIZE" 2>&1)

  local tput fail
  tput=$(printf '%s\n' "$out" | field_ops)
  fail=$(printf '%s\n' "$out" | sed -n 's/.*失败 \([0-9]*\).*/\1/p')
  local lat=($(printf '%s\n' "$out" | field_lat))
  if [ "${#lat[@]}" -lt 4 ]; then lat=(0 0 0 0); fi

  local row
  row=$(printf '| %s | %s ops/s | %s ms | %s ms | %s ms | %s ms |' \
    "$name" "${tput:-0}" "${lat[0]}" "${lat[1]}" "${lat[2]}" "${lat[3]}")
  printf '%s\n' "$row"
  ROWS+=("$row")
  if [ "${fail:-0}" != "0" ]; then
    printf '    （失败 %s 次，数字仅供参考）\n' "$fail" >&2
    FAILED=$((FAILED + 1))
  fi
}

ENV_LINE="环境：$(uname -sr)，$(nproc) 核，$ADDRS，value ${VSIZE} B，${KEYS} 个 key，并发 ${CONC}，WAL 未开 fsync"
printf '%s\n\n' "$ENV_LINE"
printf '| 场景 | 吞吐 | p50 | p90 | p99 | max |\n|---|---|---|---|---|---|\n'

run_one "纯写（每次都是一轮 Raft 复制）" "$OPS" "$CONC" 0
run_one "纯读（ReadIndex + 本地读）"      "$OPS" "$CONC" 1
run_one "读写 50/50"                       "$OPS" "$CONC" 0.5
run_one "单客户端串行写（并发 1）"         "$((OPS / 5))" 1 0

mkdir -p "$REPORT_DIR"
{
  printf '# 性能报告 %s\n\n' "$TS"
  printf -- '- %s\n' "$ENV_LINE"
  printf -- '- ops=%s，每组先预热 500 次再取正式一轮\n\n' "$OPS"
  printf '| 场景 | 吞吐 | p50 | p90 | p99 | max |\n|---|---|---|---|---|---|\n'
  printf '%s\n' "${ROWS[@]-}"
  printf '\n> 由 `scripts/bench.sh` 自动生成，未人工修改。\n'
  printf '> 自查：并发 N 下 QPS 应约等于 N / p50（单位秒），对不上说明瓶颈在别处。\n'
} > "$REPORT"
cp -f "$REPORT" "$REPORT_DIR/bench-latest.md"
printf '\n报告已写入：%s\n（同时更新 %s/bench-latest.md）\n' "$REPORT" "$REPORT_DIR"

[ "$FAILED" -eq 0 ] || exit 1
