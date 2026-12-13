# kv — 用 C++17 手写 Raft 的分布式 KV

三节点强一致的键值存储。TCP 字节流、自定义协议、WAL 崩溃恢复、Raft 选举 / 日志复制 /
ReadIndex 全部手写，**零第三方依赖**（只有 libstdc++ 和 pthread）。
`src/` 约 5600 行，`tests/` 约 950 行。

```text
$ ./build/raftkv-cli --addrs 127.0.0.1:9201,127.0.0.1:9202,127.0.0.1:9203 put name elaina
OK
$ ./build/raftkv-cli --addrs 127.0.0.1:9201,127.0.0.1:9202,127.0.0.1:9203 get name
elaina
$ kill -9 <leader pid>          # 干掉 leader
$ ./build/raftkv-cli ... get name     # 1s 内选出新 leader，数据还在
elaina
```

## 特性

| 能力 | 落点 |
| --- | --- |
| 线性一致读（ReadIndex，不写日志） | `raft.cc` `ReadIndex()` |
| 选举：随机化超时 + 日志新旧比较（§5.4.1） | `StartElectionLocked()` / `HandleRequestVote()` |
| 复制：一致性检查 + 冲突位置快速回退（§5.3） | `HandleAppendEntries()` / `HandleAppendEntriesReplyLocked()` |
| 提交：只提交本任期条目，旧条目随新任期条目一起提交（§5.4.2） | `AdvanceCommitLocked()` |
| follower 只提交「本轮核对过的前缀」 | `HandleAppendEntries()` 的 `matched_end` |
| WAL：追加写 + CRC32 + 尾部截断恢复 | `wal.cc` |
| 幂等写：`(client_id, seq)` 去重 | `kv_store.cc` `Apply()` |
| TTL：leader 换算成绝对时间戳进日志 | `kv_server.cc` `HandlePut()` |
| 大小上限自洽：value 1MB / 扫描 2MB / 输出高水位 4MB | `kv_server.h` 常量区 |
| fail-stop：磁盘或 apply 出错即降级停服 | `MarkFatalLocked()` |

## 快速开始

环境：Linux（epoll）+ CMake ≥ 3.16 + GCC ≥ 9。

```bash
./scripts/run_all.sh             
./scripts/run_all.sh --quick      # 跳过压测

```

起三个节点：

```bash
PEERS="1@127.0.0.1:9201,2@127.0.0.1:9202,3@127.0.0.1:9203"
./build/raftkv-server --id 1 --listen 127.0.0.1:9201 --peers "$PEERS" --data-dir /tmp/n1 &
./build/raftkv-server --id 2 --listen 127.0.0.1:9202 --peers "$PEERS" --data-dir /tmp/n2 &
./build/raftkv-server --id 3 --listen 127.0.0.1:9203 --peers "$PEERS" --data-dir /tmp/n3 &

A=127.0.0.1:9201,127.0.0.1:9202,127.0.0.1:9203
./build/raftkv-cli --addrs $A status
./build/raftkv-cli --addrs $A put user:1 elaina --ttl 60000
./build/raftkv-cli --addrs $A scan "user:" "user;"
```

## 架构

```text
                raftkv-cli（找 leader + 失败重定向 + 同 seq 重试）
                          │
                          │  | u32 len | u8 type | payload |   自定义二进制协议
                          ▼
┌──────────────────── 一个节点进程 ────────────────────────┐
│  epoll 线程 ×1                                           │
│    accept · 收包 · 解帧 · 发包（绝不做业务）              │
│                          │                               │
│           ┌──────────────┴──────────────┐                │
│           ▼                             ▼                │
│  客户端线程池 ×8                 Raft 线程池 ×2           │
│   Put/Get/Scan/Delete            RequestVote/AppendEntries│
│           │                             │                │
│           └──────────────┬──────────────┘                │
│                          ▼                               │
│  ┌──────────────────── Raft ──────────────────────────┐  │
│  │  ticker ×1：选举超时 / 心跳 / 读请求超时回收         │  │
│  │  apply  ×1：按 index 顺序把已提交日志喂给状态机       │  │
│  │  每 peer 一条复制线程：阻塞 socket + 超时            │  │
│  └──────────┬────────────────────────────┬─────────────┘  │
│             ▼                            ▼                │
│     KVStore（std::map）           WAL（追加 + CRC32）      │
└──────────────────────────────────────────────────────────┘
```

```mermaid
flowchart LR
  C["raftkv-cli<br/>重定向 + 同 seq 重试"] -->|"TCP 自定义协议"| E["epoll 线程 ×1<br/>收包 / 解帧 / 发包"]
  E --> P1["客户端线程池 ×8<br/>Put / Get / Scan"]
  E --> P2["Raft 线程池 ×2<br/>RequestVote / AppendEntries"]
  P1 --> R["Raft<br/>选举 · 复制 · ReadIndex"]
  P2 --> R
  R --> S["KVStore<br/>std::map"]
  R --> W["WAL<br/>追加 + CRC32"]
```

线程模型（一共 `1 + N + 2 + 8` 条）：

| 线程 | 数量 | 职责 |
| --- | --- | --- |
| epoll | 1 | accept / 读 / 写 / 关连接 |
| 复制 | peer 数 | 每个 peer 一条，阻塞发 Raft RPC |
| ticker | 1 | 10ms 一跳：心跳、选举超时、读超时回收 |
| apply | 1 | 按 index 顺序应用日志 |
| 客户端池 | 8 | 解包、调 Raft、回包 |
| raft 池 | 2 | 处理 RequestVote / AppendEntries（与客户端池隔离，避免写请求堵住心跳） |

一次写请求：

```text
client ──put──► epoll ──► 客户端池 ──► Raft::Propose
                                        │ 1. 追加到 WAL（可选 fdatasync）
                                        │ 2. 唤醒各 peer 复制线程
                                        ▼
                                  多数派 AppendEntries 成功
                                        │ 3. commit_index 前进（只认本任期）
                                        ▼
                                  apply 线程写入 KVStore
                                        │ 4. WaitApplied 返回 + 校验 term 没被覆盖
client ◄────────────────── OK ◄─────────┘
```

一次读请求：

```text
client ──get──► Raft::ReadIndex
                  │ 1. 等本任期 noop 已提交
                  │ 2. 记下 read_index = commit_index
                  │ 3. 发一轮心跳，拿到多数派「你还是 leader」的确认
                  ▼
               WaitApplied(read_index) ──► 读本地 map ──► 回包
```

## 目录结构

```text
kv/
├── CMakeLists.txt
├── src/
│   ├── common/     log / codec / crc32 / types / thread_pool / util
│   ├── net/        EventLoop(epoll) / TcpServer / Conn / Buffer
│   ├── rpc/        messages(协议) / RpcServer / RpcClient
│   ├── storage/    wal / kv_store(状态机)
│   ├── raft/       raft.h / raft.cc（选举、复制、ReadIndex、apply）
│   ├── server/     kv_server（拼三层） / main（参数解析）
│   └── client/     kv_client（重试+重定向） / main（CLI + bench）
├── tests/          test_framework.h / test_codec / test_wal / test_raft
└── scripts/
    ├── run_all.sh  一键：编译 + 测试 + 故障注入 + 压测
    ├── fault.sh    故障注入（kill -9 / WAL 损坏 / 重启）
    └── bench.sh    性能测试
```

## 参数与命令

服务端：

| 参数 | 默认 | 说明 |
| --- | --- | --- |
| `--id` | 必填 | 节点 id，从 1 开始，必须出现在 `--peers` 里 |
| `--peers` | 必填 | `1@ip:port,2@ip:port,...`，静态成员 |
| `--data-dir` | 必填 | WAL 目录，每个节点必须不同 |
| `--listen` | 由 peers 推导 | `ip:port` |
| `--threads` | 8 | 客户端请求线程数 |
| `--raft-threads` | 2 | 选举/复制 RPC 线程数 |
| `--request-timeout` | 1500 | 单请求等待复制+apply 的预算（ms） |
| `--election-timeout` | 300 | 选举超时基准（实际取 1~2 倍随机） |
| `--heartbeat` | 100 | 心跳间隔（ms） |
| `--sync-wal` | 关 | 日志逐条 `fdatasync`（`term`/`voted_for` 永远强同步） |
| `--log-level` | info | debug / info / warn / error |

客户端：

```text
raftkv-cli --addrs a,b,c [--timeout ms] <命令>
  put <key> <value> [--ttl ms]
  get <key>
  del <key>
  scan <start> <end> [limit]      # 左闭右开，limit 服务端封顶 1000
  status [node_index]
  bench --keys N --ops N --concurrency N --read-ratio 0~1 --value-size B
```

## 验证

### 故障注入

`./scripts/fault.sh` 起真三节点集群，按顺序注入故障并逐步断言：

| # | 注入 | 期望 | 结果 |
| --- | --- | --- | --- |
| F1 | 三节点正常启动 | 恰好 1 个 leader | ✅ |
| F2 | `kill -9` leader | 5s 内选出新 leader，term 增大 | ✅ 483 ms，term 1→2 |
| F3 | 少一个副本时写入 / 读旧数据 | 写成功（2/3），旧 key 可读 | ✅ |
| F4 | 重启旧 leader | 8s 内追平 applied | ✅ 128 ms |
| F5 | 再杀一个 follower | 仍可写（2/3） | ✅ |
| F6 | 只剩 1 个节点 | 写入必须失败 | ✅ `TIMEOUT` |
| F7 | WAL 尾部截掉 3 字节 | 能启动、重新加入、追平 | ✅ applied 25/25 |
| F8 | WAL 中段翻一个字节 | 拒绝启动，不截断文件 | ✅ exit 1，文件未变 |

### 性能

三节点全在 loopback，WSL2 / 32 核，value 64 B，2000 个 key，WAL 未开 fsync，每组预热 500 次：

| 场景 | 吞吐 | p50 | p90 | p99 | max |
| --- | --- | --- | --- | --- | --- |
| 纯写（每写一轮 Raft 复制） | 6897 ops/s | 1.10 ms | 1.58 ms | 2.11 ms | 22.38 ms |
| 纯读（ReadIndex + 本地读） | 9253 ops/s | 0.83 ms | 1.11 ms | 1.42 ms | 21.89 ms |
| 读写 50/50 | 8162 ops/s | 0.94 ms | 1.27 ms | 1.65 ms | 22.20 ms |
| 单客户端串行写（并发 1） | 1782 ops/s | 0.54 ms | 0.65 ms | 0.78 ms | 21.44 ms |

## 测试

```bash
./build/raftkv-tests          # 全部用例
ctest --test-dir build        # 同上，走 CTest
```

| 文件 | 覆盖点 |
| --- | --- |
| `test_codec.cc` | 大端编码、截断输入不越界、帧格式、CRC32 标准向量 |
| `test_wal.cc` | 尾部半条记录、尾部 CRC 坏、中段 CRC 坏、读取 EIO |
| `test_raft.cc` | 单节点读写+重启；三节点复制→杀 leader→切主→追日志；两节点多数派 |
| `test_framework.h` | 迷你测试框架（`TEST_CASE` / `EXPECT_EQ` / `ASSERT_TRUE`） |

14 个用例（7 codec + 4 wal + 3 raft），跑完约 5s。ASan+UBSan 与 TSan 下各跑通一遍，无报告。
消毒剂：

```bash
cmake -S . -B build-asan -DRAFTKV_SANITIZE=ON && cmake --build build-asan -j && ./build-asan/raftkv-tests
cmake -S . -B build-tsan   -DRAFTKV_TSAN=ON    && cmake --build build-tsan   -j && ./build-tsan/raftkv-tests
```

## 已知限制

| 限制 | 后果 | 要补的话 |
| --- | --- | --- |
| 没有快照 | 日志只增不减，重启要重放全部日志 | 快照 + `InstallSnapshot` RPC + 丢日志前缀 |
| 静态成员 | 改配置要停集群 | 单节点变更（一次只动一个）即可，不必上 Joint Consensus |
| 无 Pre-Vote | 分区恢复时被隔离的节点可能带大 term 回来踢掉健康 leader | Pre-Vote + CheckQuorum |
| 单 in-flight | 每个 peer 同时只有一个 AppendEntries，吞吐受 RTT 限制 | 滑动窗口（pipelining） |
| WAL 不重写 | 文件一直变大 | segment 滚动 + compaction |
| 读要一次多数派往返 | 读延迟 ≈ 一次心跳 RTT | leader lease（但要处理时钟漂移） |
| TTL 依赖各节点墙钟 | 时钟偏差影响过期精度，不影响一致性 | 明确时钟假设，或把过期做成日志事件 |
| 无认证 | 伪造的 AppendEntries 能让节点 abort（fail-stop 的前提是可信网络） | peer 白名单 + mTLS |

## 设计取舍

- 每 peer 一条阻塞线程，而非异步多路复用：集群只有 3~5 个 peer，没有回调状态机，调试成本低。
- 读走 ReadIndex，而非 lease read：lease 省一次 RTT，但依赖时钟，漂移超过租期会读到旧值。
- WAL 追加写 + 逻辑截断，不就地改文件：追加最坏只留尾部半条记录，截断即可。
- apply 失败即 fail-stop，不跳过：跳过会让 `WaitApplied` 把「没执行」当成「成功」。
