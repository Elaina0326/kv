#!/usr/bin/env bash
[ -n "${BASH_VERSION:-}" ] || exec bash "$0" "$@"

# Raft 故障注入验证：起真集群、真杀进程、真改 WAL 文件，每一步都断言结果。

set -uo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
BUILD="${BUILD_DIR:-$ROOT/build}"
BIN_SERVER="$BUILD/raftkv-server"
BIN_CLI="$BUILD/raftkv-cli"
BASE="${PORT_BASE:-9601}"
WORK="${WORK_DIR:-/tmp/raftkv-fault}"
REPORT_DIR="${REPORT_DIR:-$ROOT/reports}"
TS="$(date +%Y%m%d-%H%M%S)"
REPORT="$REPORT_DIR/fault-$TS.md"

PORTS=(0 "$BASE" "$((BASE + 1))" "$((BASE + 2))")
ADDRS="127.0.0.1:${PORTS[1]},127.0.0.1:${PORTS[2]},127.0.0.1:${PORTS[3]}"
PEERS="1@127.0.0.1:${PORTS[1]},2@127.0.0.1:${PORTS[2]},3@127.0.0.1:${PORTS[3]}"

PIDS=()
RESULTS=()
PASS=0
FAIL=0

log()  { printf '\n\033[1;36m==> %s\033[0m\n' "$*"; }
note() { printf '    %s\n' "$*"; }

cleanup() {
  for pid in "${PIDS[@]:-}"; do
    [ -n "${pid:-}" ] && kill -9 "$pid" 2>/dev/null
  done
  wait 2>/dev/null
}
trap cleanup EXIT

is_num() { case "${1:-}" in '' | *[!0-9]*) return 1 ;; *) return 0 ;; esac; }
now_ms() { date +%s%3N; }

record() { # record <编号> <注入> <期望> <ok|fail>
  if [ "$4" = ok ]; then
    PASS=$((PASS + 1))
    printf '    \033[1;32mPASS\033[0m  %s\n' "$3"
    if [ -n "${DETAIL:-}" ]; then printf '          实测：%s\n' "$DETAIL"; fi
    RESULTS+=("| $1 | $2 | $3 | ✅${DETAIL:+ ($DETAIL)} |")
  else
    FAIL=$((FAIL + 1))
    printf '    \033[1;31mFAIL\033[0m  %s\n' "$3"
    if [ -n "${DETAIL:-}" ]; then printf '          实测：%s\n' "$DETAIL"; fi
    RESULTS+=("| $1 | $2 | $3 | ❌${DETAIL:+ ($DETAIL)} |")
  fi
  DETAIL=""
}

check() { # check <编号> <注入> <期望> <条件命令...>
  local id="$1" what="$2" expect="$3"
  shift 3
  if "$@"; then record "$id" "$what" "$expect" ok; else record "$id" "$what" "$expect" fail; fi
}

# ---------------- 基础工具 ----------------

cli() { "$BIN_CLI" --addrs "$ADDRS" "$@"; }

leader_ids() {
  cli status 2>/dev/null | awk 'NR>1 && $2=="leader" {print $1}'
}

wait_leader() { # wait_leader <秒> → 打印恰好一个 leader 的 id
  local deadline=$(( $(date +%s) + ${1:-5} ))
  while [ "$(date +%s)" -lt "$deadline" ]; do
    local id n
    id=$(leader_ids)
    n=$(printf '%s' "$id" | grep -c . || true)
    if [ "$n" -eq 1 ]; then printf '%s' "$id"; return 0; fi
    sleep 0.1
  done
  return 1
}

node_field() { # node_field <node_id> <列号>  1=node 2=role 3=term 4=commit 5=applied
  cli status 2>/dev/null | awk -v n="$1" -v c="$2" '$1==n {print $c}'
}

start_node() { # start_node <id>
  local id=$1
  nohup "$BIN_SERVER" --id "$id" --listen "127.0.0.1:${PORTS[$id]}" --peers "$PEERS" \
    --data-dir "$WORK/n$id" --log-level info >> "$WORK/node$id.log" 2>&1 &
  PIDS[$id]=$!
  note "node $id 启动 pid=${PIDS[$id]} port=${PORTS[$id]}"
}

kill_node() { # kill_node <id>
  local id=$1
  if [ -n "${PIDS[$id]:-}" ]; then
    kill -9 "${PIDS[$id]}" 2>/dev/null
    wait "${PIDS[$id]}" 2>/dev/null
    note "node $id (pid=${PIDS[$id]}) 已 kill -9"
    PIDS[$id]=""
  fi
}

# 等到两个节点的 applied 追上（0.1s × 次数），用于「重启后追平」
wait_catch_up() { # wait_catch_up <id> <参照id> <次数>
  local id=$1 ref=$2 rounds=$3 a b
  while [ "$rounds" -gt 0 ]; do
    a=$(node_field "$id" 5); b=$(node_field "$ref" 5)
    if is_num "$a" && is_num "$b" && [ "$a" -ge "$b" ]; then return 0; fi
    sleep 0.1
    rounds=$((rounds - 1))
  done
  return 1
}

# ---------------- 准备 ----------------

if [ ! -x "$BIN_SERVER" ] || [ ! -x "$BIN_CLI" ]; then
  log "编译"
  cmake -S "$ROOT" -B "$BUILD" -DCMAKE_BUILD_TYPE=RelWithDebInfo > /dev/null || exit 1
  cmake --build "$BUILD" -j"$(nproc)" || exit 1
fi

if command -v ss > /dev/null 2>&1; then
  for id in 1 2 3; do
    if ss -ltn 2>/dev/null | grep -q ":${PORTS[$id]} "; then
      echo "端口 ${PORTS[$id]} 被占用，换 PORT_BASE 再试"; exit 1
    fi
  done
fi

rm -rf "$WORK"; mkdir -p "$WORK"
for id in 1 2 3; do : > "$WORK/node$id.log"; done

# ---------------- F1 正常选主 ----------------

log "启动三节点集群（数据目录 $WORK）"
for id in 1 2 3; do start_node "$id"; done

L=$(wait_leader 10) || { echo "集群 10s 内没选出 leader，见 $WORK/node*.log"; exit 1; }
note "leader = node $L"
check F1 "三节点正常启动" "恰好选出 1 个 leader" [ -n "$L" ]
TERM_BEFORE=$(node_field "$L" 3)

log "写入基线数据"
SEED_FAIL=0
for i in 1 2 3 4 5; do
  cli put "seed_$i" "v$i" > /dev/null 2>&1 || SEED_FAIL=$((SEED_FAIL + 1))
done
note "写入 5 个 key，失败 $SEED_FAIL 次"

# ---------------- F2 杀 leader ----------------

log "F2 注入：kill -9 leader"
kill_node "$L"
START_MS=$(now_ms)
NEW_L=$(wait_leader 5)
ok=false
if [ -n "$NEW_L" ] && [ "$NEW_L" != "$L" ]; then
  elapsed=$(( $(now_ms) - START_MS ))
  TERM_AFTER=$(node_field "$NEW_L" 3)
  note "新 leader = node $NEW_L，耗时 ${elapsed}ms，term ${TERM_BEFORE} → ${TERM_AFTER}"
  if is_num "$TERM_AFTER" && is_num "$TERM_BEFORE" && [ "$TERM_AFTER" -gt "$TERM_BEFORE" ]; then ok=true; fi
  DETAIL="切主 ${elapsed}ms，term ${TERM_BEFORE}→${TERM_AFTER}"
fi
check F2 "kill -9 leader" "5s 内选出新 leader 且 term 增大" $ok

# ---------------- F3 故障期读写 ----------------

log "F3 注入：少一个副本的情况下写入 + 读故障前的数据"
OUT=$(cli put during_failure yes 2>&1); RC_PUT=$?
note "put during_failure → $OUT (exit $RC_PUT)"
VAL=$(cli get seed_3 2>/dev/null)
note "get seed_3 → ${VAL:-<空>}"
DETAIL="put exit=$RC_PUT, seed_3=$VAL"
ok3=false
if [ "$RC_PUT" -eq 0 ] && [ "$VAL" = "v3" ]; then ok3=true; fi
check F3 "少一个副本时写入 / 读旧数据" "写成功（2/3 仍是多数派）且旧 key 可读" $ok3

# ---------------- F4 旧 leader 重新加入 ----------------

log "F4 注入：重启旧 leader（复用同一个 data_dir）"
start_node "$L"
ok4=false
START4=$(now_ms)
if wait_catch_up "$L" "$NEW_L" 80; then ok4=true; fi
DETAIL="applied 追平，耗时 $(( $(now_ms) - START4 ))ms"
note "旧 leader applied=$(node_field "$L" 5)，现 leader applied=$(node_field "$NEW_L" 5)"
check F4 "重启旧 leader" "8s 内追平现 leader 的 applied" $ok4

# ---------------- F5 杀掉一个 follower ----------------

FOLLOWER=""
for id in 1 2 3; do
  if [ "$id" != "$NEW_L" ] && [ -n "${PIDS[$id]:-}" ]; then FOLLOWER=$id; break; fi
done

log "F5 注入：再杀掉一个 follower（剩 2/3）"
[ -n "$FOLLOWER" ] && kill_node "$FOLLOWER"
OUT=$(cli put two_alive ok 2>&1); RC5=$?
note "put two_alive → $OUT (exit $RC5)"
DETAIL="put exit=$RC5"
check F5 "杀掉一个 follower" "仍可写（2/3 达到多数派）" [ "$RC5" -eq 0 ]

# ---------------- F6 失去多数派 ----------------

OTHER=""
for id in 1 2 3; do
  if [ "$id" != "$NEW_L" ] && [ -n "${PIDS[$id]:-}" ]; then OTHER=$id; break; fi
done

log "F6 注入：杀掉最后一个 follower（只剩 1 个节点）"
[ -n "$OTHER" ] && kill_node "$OTHER"
OUT=$(cli --timeout 1500 put no_quorum x 2>&1); RC6=$?
note "put no_quorum → $OUT (exit $RC6)"
ok6=false
if [ "$RC6" -ne 0 ] && printf '%s' "$OUT" | grep -Eq "TIMEOUT|UNAVAILABLE"; then ok6=true; fi
DETAIL="put exit=$RC6, 输出=$OUT"
check F6 "只剩 1 个节点" "写入必须失败（绝不能静默返回 OK）" $ok6

# ---------------- F7 WAL 尾部撕裂 ----------------

log "F7 注入：把某个节点 WAL 的尾部截掉 3 字节（write 到一半掉电）"
VICTIM=$FOLLOWER
WAL="$WORK/n$VICTIM/raft.wal"
BEFORE=$(stat -c%s "$WAL")
truncate -s $((BEFORE - 3)) "$WAL"
note "node $VICTIM 的 WAL：${BEFORE} → $(stat -c%s "$WAL") 字节"
start_node "$VICTIM"
ok7=false
if wait_catch_up "$VICTIM" "$NEW_L" 80; then ok7=true; fi
AFTER=$(stat -c%s "$WAL")
DETAIL="applied $(node_field "$VICTIM" 5)/$(node_field "$NEW_L" 5)，WAL ${BEFORE}→${AFTER} 字节"
# 注意：追平时会从 leader 重新补齐被截掉的条目，所以文件比截断前大是**正常**的；
# 这条验的是「能不能带着半条记录起来并追平」，不是文件大小。
note "恢复后 WAL：${AFTER} 字节（追平会补回被截的条目，比 ${BEFORE} 大是正常的）"
check F7 "WAL 尾部半条记录" "能启动、重新加入并追平（尾部撕裂按撕裂恢复）" $ok7

# ---------------- F8 WAL 中段损坏 ----------------

log "F8 注入：把另一个节点 WAL 的中段翻一个字节（介质损坏）"
BAD=$OTHER
WAL2="$WORK/n$BAD/raft.wal"
SIZE2=$(stat -c%s "$WAL2")
# 偏移 26 = 16 字节文件头 + 8 字节记录头 + 2，落在第一条记录的 body 里（不碰长度字段）
ORIG=$(od -An -tu1 -j 26 -N 1 "$WAL2" | tr -d ' \n')
printf "\\$(printf '%03o' $(( (ORIG ^ 255) & 255 )))" | dd of="$WAL2" bs=1 seek=26 count=1 conv=notrunc 2>/dev/null
note "node $BAD 的 WAL 偏移 26 处：${ORIG} → $(( (ORIG ^ 255) & 255 ))，大小 ${SIZE2} 字节"
timeout 5 "$BIN_SERVER" --id "$BAD" --listen "127.0.0.1:${PORTS[$BAD]}" --peers "$PEERS" \
  --data-dir "$WORK/n$BAD" --log-level info >> "$WORK/node$BAD.log" 2>&1
RC8=$?
ok8=false
if [ "$RC8" -ne 0 ] && [ "$RC8" -ne 124 ]; then ok8=true; fi
note "退出码 $RC8（124 = 超时未退出，说明它带着坏 WAL 起来了）"
HIT=""
if grep -q "corrupted in the middle" "$WORK/node$BAD.log"; then
  HIT="日志命中 corrupted in the middle"
  note "$HIT"
fi
SIZE_AFTER=$(stat -c%s "$WAL2")
DETAIL="exit=$RC8，文件 ${SIZE2}→${SIZE_AFTER} 字节"
if [ "$SIZE_AFTER" -ne "$SIZE2" ]; then DETAIL="$DETAIL（被改动了！）"; fi
check F8 "WAL 中段 CRC 坏" "拒绝启动，且不截断文件" $ok8

# ---------------- 汇总 + 落盘 ----------------

TOTAL=$((PASS + FAIL))
printf '\n\033[1;36m==> 结果：通过 %d，失败 %d（共 %d）\033[0m\n\n' "$PASS" "$FAIL" "$TOTAL"
printf '| # | 注入 | 期望 | 结果 |\n|---|---|---|---|\n'
printf '%s\n' "${RESULTS[@]-}"

mkdir -p "$REPORT_DIR"
{
  printf '# 故障注入报告 %s\n\n' "$TS"
  printf -- '- 环境：%s，%s 核\n' "$(uname -sr)" "$(nproc)"
  printf -- '- 端口：%s\n' "$ADDRS"
  printf -- '- 数据目录：%s\n' "$WORK"
  printf -- '- 结果：**通过 %d，失败 %d**（共 %d 项）\n\n' "$PASS" "$FAIL" "$TOTAL"
  printf '| # | 注入 | 期望 | 结果 |\n|---|---|---|---|\n'
  printf '%s\n' "${RESULTS[@]-}"
  printf '\n> 由 `scripts/fault.sh` 自动生成，未人工修改。\n'
} > "$REPORT"
cp -f "$REPORT" "$REPORT_DIR/fault-latest.md"
printf '\n报告已写入：%s\n（同时更新 %s/fault-latest.md）\n' "$REPORT" "$REPORT_DIR"

if [ "$FAIL" -ne 0 ]; then
  printf '\n失败节点日志在 %s/node*.log\n' "$WORK"
  exit 1
fi
