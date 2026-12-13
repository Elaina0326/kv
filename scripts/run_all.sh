#!/usr/bin/env bash
[ -n "${BASH_VERSION:-}" ] || exec bash "$0" "$@"
set -uo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT" || exit 1

BUILD="${BUILD_DIR:-$ROOT/build}"
export REPORT_DIR="${REPORT_DIR:-$ROOT/reports}"
TS="$(date +%Y%m%d-%H%M%S)"
LOG="$REPORT_DIR/run-all-$TS.log"
REPORT="$REPORT_DIR/run-all-$TS.md"

RUN_BENCH=1
RUN_FAULT=1
RUN_ASAN=0
RUN_TSAN=0

while [ $# -gt 0 ]; do
  case "$1" in
    --quick)    RUN_BENCH=0 ;;
    --no-bench) RUN_BENCH=0 ;;
    --no-fault) RUN_FAULT=0 ;;
    --without-fault) RUN_FAULT=0 ;;
    --asan)     RUN_ASAN=1 ;;
    --tsan)     RUN_TSAN=1 ;;
    --build-dir) shift; BUILD="${1:-$BUILD}" ;;
    -h|--help)
      sed -n '2,20p' "${BASH_SOURCE[0]}" | sed 's/^# \{0,1\}//'
      exit 0 ;;
    *) echo "未知参数：$1（-h 看用法）"; exit 2 ;;
  esac
  shift
done

mkdir -p "$REPORT_DIR"
: > "$LOG"

ROWS=()
FAILED=0
CLUSTER_PIDS=()
CLUSTER_DIR=""

cleanup() {
  for pid in "${CLUSTER_PIDS[@]:-}"; do
    [ -n "${pid:-}" ] && kill -9 "$pid" 2>/dev/null
  done
  [ -n "$CLUSTER_DIR" ] && rm -rf "$CLUSTER_DIR"
}
trap cleanup EXIT

# 跑一个阶段：日志同时进文件和终端，失败不会中断（要跑完看到全部结果）
run_stage() { # run_stage <名字> <命令...>
  local name="$1"; shift
  local t0=$SECONDS
  printf '\n\033[1;36m===== %s =====\033[0m\n' "$name" | tee -a "$LOG"
  if "$@" 2>&1 | tee -a "$LOG"; then
    ROWS+=("| $name | ✅ | $((SECONDS - t0))s |")
    return 0
  fi
  ROWS+=("| $name | ❌ | $((SECONDS - t0))s |")
  FAILED=$((FAILED + 1))
  return 1
}

# 压测需要集群：这里临时起一个，跑完就杀
start_cluster() { # start_cluster <port_base>
  local base="$1" id
  CLUSTER_DIR="$(mktemp -d /tmp/raftkv-bench.XXXXXX)"
  local peers="1@127.0.0.1:$base,2@127.0.0.1:$((base + 1)),3@127.0.0.1:$((base + 2))"
  for id in 1 2 3; do
    nohup "$BUILD/raftkv-server" --id "$id" --listen "127.0.0.1:$((base + id - 1))" \
      --peers "$peers" --data-dir "$CLUSTER_DIR/n$id" --log-level warn \
      >> "$CLUSTER_DIR/node$id.log" 2>&1 &
    CLUSTER_PIDS+=($!)
  done
  BENCH_ADDRS="127.0.0.1:$base,127.0.0.1:$((base + 1)),127.0.0.1:$((base + 2))"

  local deadline=$(( $(date +%s) + 15 ))
  while [ "$(date +%s)" -lt "$deadline" ]; do
    if "$BUILD/raftkv-cli" --addrs "$BENCH_ADDRS" status 2>/dev/null \
        | awk 'NR>1 && $2=="leader"{f=1} END{exit !f}'; then
      return 0
    fi
    sleep 0.2
  done
  return 1
}

pick_base() { # 找一个三个连续端口都空着的基址
  local base
  for base in 9801 9851 9901 9951; do
    if command -v ss > /dev/null 2>&1; then
      if ss -ltn 2>/dev/null | grep -Eq ":(${base}|$((base + 1))|$((base + 2))) "; then
        continue
      fi
    fi
    printf '%s' "$base"
    return 0
  done
  return 1
}

bench_stage() {
  local base
  base=$(pick_base) || { echo "找不到空闲端口，跳过压测"; return 1; }
  if ! start_cluster "$base"; then
    echo "15s 内没选出 leader，见 ${CLUSTER_DIR:-/tmp}/node*.log"
    for f in "${CLUSTER_DIR:-/tmp}"/node*.log; do [ -s "$f" ] && { echo "--- $f"; tail -5 "$f"; }; done
    return 1
  fi
  echo "临时集群就绪：$BENCH_ADDRS（数据目录 $CLUSTER_DIR）"
  local rc=0
  ADDRS="$BENCH_ADDRS" BUILD_DIR="$BUILD" REPORT_DIR="$REPORT_DIR" \
    bash "$ROOT/scripts/bench.sh" || rc=$?
  for pid in "${CLUSTER_PIDS[@]:-}"; do
    [ -n "${pid:-}" ] && kill -9 "$pid" 2>/dev/null
  done
  wait 2>/dev/null
  CLUSTER_PIDS=()
  return $rc
}

sanitize_stage() { # sanitize_stage <asan|tsan>
  local kind="$1" dir flag
  if [ "$kind" = asan ]; then dir="$ROOT/build-asan"; flag="-DRAFTKV_SANITIZE=ON"; else dir="$ROOT/build-tsan"; flag="-DRAFTKV_TSAN=ON"; fi
  cmake -S "$ROOT" -B "$dir" -DCMAKE_BUILD_TYPE=RelWithDebInfo "$flag" || return 1
  cmake --build "$dir" -j"$(nproc)" || return 1

  local cmd=("$dir/raftkv-tests")
  # WSL2 上 TSan 常因 ASLR 报 unexpected memory mapping，setarch -R 可以绕过
  if [ "$kind" = tsan ] && command -v setarch > /dev/null 2>&1; then
    cmd=(setarch "$(uname -m)" -R "$dir/raftkv-tests")
  fi
  "${cmd[@]}"
}

# ---------------- 0. 环境 ----------------

printf '\033[1;36m===== 环境 =====\033[0m\n' | tee -a "$LOG"
{
  echo "时间     : $(date '+%F %T')"
  echo "内核     : $(uname -sr) $(uname -m)"
  echo "核数     : $(nproc)"
  echo "编译器   : $(${CXX:-g++} --version 2>/dev/null | head -1)"
  echo "CMake    : $(cmake --version 2>/dev/null | head -1)"
  echo "构建目录 : $BUILD"
  echo "报告目录 : $REPORT_DIR"
} | tee -a "$LOG"

if [ "$(uname -s)" != "Linux" ]; then
  echo
  echo "这个项目依赖 epoll，只能在 Linux 上跑。Windows 请进 WSL：wsl -d Ubuntu"
  exit 2
fi

for tool in cmake g++ nproc; do
  command -v "$tool" > /dev/null 2>&1 || { echo "缺少 $tool"; exit 2; }
done

chmod +x "$ROOT/scripts/"*.sh 2>/dev/null

# ---------------- 1~N 阶段 ----------------

run_stage "构建（RelWithDebInfo）" \
  bash -c "cmake -S '$ROOT' -B '$BUILD' -DCMAKE_BUILD_TYPE=RelWithDebInfo && cmake --build '$BUILD' -j\$(nproc)"

if [ -x "$BUILD/raftkv-tests" ]; then
  # 用例数从源码里数（测试程序本身没有 --list，跑一次就是真跑）
  CASES=$(grep -h "^TEST_CASE(" "$ROOT"/tests/*.cc 2>/dev/null | wc -l)
  run_stage "单元 + 集成测试（${CASES} 个用例）" "$BUILD/raftkv-tests"
else
  ROWS+=("| 单元 + 集成测试 | ❌ | 0s |"); FAILED=$((FAILED + 1))
fi

[ "$RUN_FAULT" -eq 1 ] && run_stage "故障注入（F1~F8）" \
  env REPORT_DIR="$REPORT_DIR" bash "$ROOT/scripts/fault.sh"

[ "$RUN_BENCH" -eq 1 ] && run_stage "压测（4 组场景，临时集群）" bench_stage

[ "$RUN_ASAN" -eq 1 ] && run_stage "ASan + UBSan 构建并跑测试" sanitize_stage asan
[ "$RUN_TSAN" -eq 1 ] && run_stage "TSan 构建并跑测试" sanitize_stage tsan

# ---------------- 汇总 ----------------

TOTAL=${#ROWS[@]}
PASSED=$((TOTAL - FAILED))
printf '\n\033[1;36m===== 汇总：通过 %d / %d =====\033[0m\n\n' "$PASSED" "$TOTAL"
printf '| 阶段 | 结果 | 耗时 |\n|---|---|---|\n'
printf '%s\n' "${ROWS[@]-}"

{
  printf '# 一键测试报告 %s\n\n' "$TS"
  printf -- '- 环境：%s %s，%s 核\n' "$(uname -sr)" "$(uname -m)" "$(nproc)"
  printf -- '- 结果：**通过 %d / %d**\n\n' "$PASSED" "$TOTAL"
  printf '| 阶段 | 结果 | 耗时 |\n|---|---|---|\n'
  printf '%s\n' "${ROWS[@]-}"
  printf '\n## 明细\n\n'
  printf -- '- 故障注入：`reports/fault-latest.md`\n'
  [ "$RUN_BENCH" -eq 1 ] && printf -- '- 性能：`reports/bench-latest.md`\n'
  printf -- '- 完整日志：`%s`\n' "$(basename "$LOG")"
  printf '\n> 由 `scripts/run_all.sh` 自动生成，未人工修改。\n'
} > "$REPORT"

printf '\n报告：%s\n日志：%s\n' "$REPORT" "$LOG"

[ "$FAILED" -eq 0 ] || exit "$FAILED"
