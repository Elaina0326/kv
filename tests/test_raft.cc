// Raft 集成测试

// 覆盖：
//   1. 单节点：读写 / TTL / 扫描 / 重启从 WAL 恢复
//   2. 三节点：选主 → 复制 → 杀 leader → 切主 → 故障期写入 → 旧 leader 追日志
//   3. 两节点：多数派是 2，单机绝不能当选
//
#include "test_framework.h"

#include <arpa/inet.h>
#include <netinet/in.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <unistd.h>

#include <atomic>
#include <chrono>
#include <functional>
#include <memory>
#include <string>
#include <thread>
#include <vector>

#include "client/kv_client.h"
#include "common/util.h"
#include "server/kv_server.h"
#include "storage/kv_store.h"

using namespace raftkv;

namespace
{

    std::atomic<int> g_dir_counter{0};

    // 每个用例一个独立目录，避免上一次残留的 WAL 影响「重启恢复」
    std::string TempDir(const char *tag)
    {
        const std::string path = std::string("/tmp/kvtest_") + tag + "_" +
                                 std::to_string(static_cast<long long>(::getpid())) + "_" +
                                 std::to_string(++g_dir_counter);
        ::mkdir(path.c_str(), 0755);
        return path;
    }

    int PickFreePort()
    {
        const int fd = ::socket(AF_INET, SOCK_STREAM, 0);
        if (fd < 0)
        {
            return 0;
        }
        sockaddr_in addr{};
        addr.sin_family = AF_INET;
        addr.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
        addr.sin_port = 0;
        if (::bind(fd, reinterpret_cast<sockaddr *>(&addr), sizeof(addr)) != 0)
        {
            ::close(fd);
            return 0;
        }
        socklen_t len = sizeof(addr);
        ::getsockname(fd, reinterpret_cast<sockaddr *>(&addr), &len);
        ::close(fd);
        return ntohs(addr.sin_port);
    }

    std::string AddrOf(int port) { return "127.0.0.1:" + std::to_string(port); }

    // 一个可以 Start/Stop/再 Start 的节点（重启时复用同一个 data_dir）
    struct TestNode
    {
        int id = 0;
        int port = 0;
        std::string data_dir;
        std::unique_ptr<KVServer> server;
        std::thread runner;

        bool Start(const std::vector<PeerInfo> &peers, std::string *err)
        {
            ServerOptions opts;
            opts.listen_ip = "127.0.0.1";
            opts.listen_port = port;
            opts.rpc_threads = 4;
            opts.raft_rpc_threads = 2;
            opts.request_timeout_ms = 3000;
            opts.sweep_interval_ms = 200;
            opts.raft.node_id = id;
            opts.raft.peers = peers;
            opts.raft.data_dir = data_dir;
            // 生产默认值：选举 300ms（实际取 1~2 倍随机），心跳 100ms
            opts.raft.election_timeout_ms = 300;
            opts.raft.heartbeat_interval_ms = 100;
            opts.raft.rpc_timeout_ms = 150;
            opts.raft.tick_interval_ms = 10;

            server = std::make_unique<KVServer>(opts);
            if (!server->Start(err))
            {
                return false;
            }
            runner = std::thread([this] { server->Run(); });
            return true;
        }

        void Stop()
        {
            if (server != nullptr)
            {
                server->Stop();
            }
            if (runner.joinable())
            {
                runner.join();
            }
            server.reset();
        }

        ~TestNode() { Stop(); }
    };

    bool WaitFor(std::function<bool()> predicate, int timeout_ms, int interval_ms = 20)
    {
        const int64_t deadline = NowMs() + timeout_ms;
        while (NowMs() < deadline)
        {
            if (predicate())
            {
                return true;
            }
            std::this_thread::sleep_for(std::chrono::milliseconds(interval_ms));
        }
        return predicate();
    }

    bool WaitForLeader(KVServer *node, int timeout_ms)
    {
        return WaitFor([node] { return node->raft()->CurrentRole() == Role::kLeader; }, timeout_ms);
    }

    // 集群里**恰好一个** leader，才认为稳定
    bool WaitForStableLeader(const std::vector<TestNode *> &nodes, int *leader_index, int timeout_ms)
    {
        return WaitFor(
            [&]
            {
                int leaders = 0;
                int leader_id = 0;
                for (size_t i = 0; i < nodes.size(); ++i)
                {
                    if (nodes[i]->server == nullptr)
                    {
                        continue;
                    }
                    const RaftStatus status = nodes[i]->server->raft()->GetStatus();
                    if (status.role == Role::kLeader)
                    {
                        ++leaders;
                        leader_id = status.node_id;
                    }
                }
                if (leaders != 1)
                {
                    return false;
                }
                for (size_t i = 0; i < nodes.size(); ++i)
                {
                    if (nodes[i]->server == nullptr)
                    {
                        continue;
                    }
                    if (nodes[i]->server->raft()->GetStatus().node_id == leader_id)
                    {
                        *leader_index = static_cast<int>(i);
                        return true;
                    }
                }
                return false;
            },
            timeout_ms);
    }

} // namespace

// ============================================================================
// 1. 单节点：基本功能 + 重启后从 WAL 恢复
// ============================================================================
TEST_CASE(RaftSingleNodeServesAndSurvivesRestart)
{
    const std::string dir = TempDir("single");
    TestNode node;
    node.id = 1;
    node.port = PickFreePort();
    ASSERT_TRUE(node.port > 0);
    node.data_dir = dir + "/n1";
    const std::vector<PeerInfo> peers{{1, AddrOf(node.port)}};

    std::string err;
    ASSERT_TRUE(node.Start(peers, &err));
    ASSERT_TRUE(WaitForLeader(node.server.get(), 5000));

    {
        KVClient client({AddrOf(node.port)}, 2000);
        EXPECT_EQ(ErrorCode::kOk, client.Put("name", "elaina"));
        EXPECT_EQ(ErrorCode::kOk, client.Put("team", "storage", 60000));

        std::string value;
        EXPECT_EQ(ErrorCode::kOk, client.Get("name", &value));
        EXPECT_EQ(std::string("elaina"), value);
        EXPECT_EQ(ErrorCode::kNotFound, client.Get("missing", &value));

        std::vector<std::pair<std::string, std::string>> kvs;
        EXPECT_EQ(ErrorCode::kOk, client.Scan("", "zzz", 10, &kvs));
        EXPECT_EQ(size_t{2}, kvs.size());

        EXPECT_EQ(ErrorCode::kOk, client.Delete("team"));
        EXPECT_EQ(ErrorCode::kNotFound, client.Get("team", &value));

        NodeStatus status;
        EXPECT_EQ(ErrorCode::kOk, client.Status(&status, 0));
        EXPECT_EQ(1, status.node_id);
        EXPECT_EQ(uint8_t{2}, status.role); // 2 = leader（Role::kLeader）
        EXPECT_TRUE(status.commit_index > 0);
        EXPECT_EQ(uint64_t{1}, status.key_count);
    }

    // 重启：日志从 WAL 恢复，已提交的写入必须还在
    node.Stop();
    ASSERT_TRUE(node.Start(peers, &err));
    ASSERT_TRUE(WaitForLeader(node.server.get(), 5000));
    {
        KVClient client({AddrOf(node.port)}, 3000);
        std::string value;
        EXPECT_EQ(ErrorCode::kOk, client.Get("name", &value));
        EXPECT_EQ(std::string("elaina"), value);
        EXPECT_EQ(ErrorCode::kNotFound, client.Get("team", &value));
    }
    node.Stop();
}

// ============================================================================
// 2. 三节点：复制 / 杀 leader / 切主 / 旧 leader 追日志
// ============================================================================
TEST_CASE(RaftThreeNodesFailoverAndCatchUp)
{
    const std::string dir = TempDir("cluster");
    const int port1 = PickFreePort();
    const int port2 = PickFreePort();
    const int port3 = PickFreePort();
    ASSERT_TRUE(port1 > 0 && port2 > 0 && port3 > 0);
    ASSERT_TRUE(port1 != port2 && port2 != port3 && port1 != port3);

    std::vector<PeerInfo> peers;
    peers.push_back(PeerInfo{1, AddrOf(port1)});
    peers.push_back(PeerInfo{2, AddrOf(port2)});
    peers.push_back(PeerInfo{3, AddrOf(port3)});
    const int ports[3] = {port1, port2, port3};

    std::vector<std::unique_ptr<TestNode>> nodes;
    for (int i = 0; i < 3; ++i)
    {
        auto node = std::make_unique<TestNode>();
        node->id = i + 1;
        node->port = ports[i];
        node->data_dir = dir + "/n" + std::to_string(i + 1);
        nodes.push_back(std::move(node));
    }

    std::string err;
    for (auto &node : nodes)
    {
        ASSERT_TRUE(node->Start(peers, &err));
    }

    std::vector<TestNode *> live{nodes[0].get(), nodes[1].get(), nodes[2].get()};
    int leader_index = -1;
    ASSERT_TRUE(WaitForStableLeader(live, &leader_index, 10000));
    const int leader_id = live[static_cast<size_t>(leader_index)]->id;

    const std::vector<std::string> addrs{AddrOf(port1), AddrOf(port2), AddrOf(port3)};
    KVClient client(addrs, 3000);

    for (int i = 0; i < 10; ++i)
    {
        EXPECT_EQ(ErrorCode::kOk, client.Put("key_" + std::to_string(i), "value_" + std::to_string(i)));
    }
    for (int i = 0; i < 10; ++i)
    {
        std::string value;
        EXPECT_EQ(ErrorCode::kOk, client.Get("key_" + std::to_string(i), &value));
        EXPECT_EQ("value_" + std::to_string(i), value);
    }

    // 故障注入：干掉 leader（进程内 Stop = 进程崩溃）
    live[static_cast<size_t>(leader_index)]->Stop();
    live.erase(live.begin() + leader_index);

    int new_leader_index = -1;
    ASSERT_TRUE(WaitForStableLeader(live, &new_leader_index, 10000));
    EXPECT_NE(leader_id, live[static_cast<size_t>(new_leader_index)]->id);

    // 故障期间仍然可写：新 leader 手里还有多数派
    EXPECT_EQ(ErrorCode::kOk, client.Put("after_failover", "yes"));
    std::string value;
    EXPECT_EQ(ErrorCode::kOk, client.Get("after_failover", &value));
    EXPECT_EQ(std::string("yes"), value);

    const uint64_t committed =
        live[static_cast<size_t>(new_leader_index)]->server->raft()->GetStatus().commit_index;

    // 重启旧 leader：作为 follower 追日志，追平后本地状态机也要有故障期间写入的数据
    ASSERT_TRUE(nodes[static_cast<size_t>(leader_index)]->Start(peers, &err));
    KVServer *restarted = nodes[static_cast<size_t>(leader_index)]->server.get();
    ASSERT_TRUE(restarted != nullptr);
    ASSERT_TRUE(WaitFor(
        [&]
        {
            const RaftStatus status = restarted->raft()->GetStatus();
            return status.role != Role::kLeader && status.commit_index >= committed;
        },
        10000));

    ASSERT_TRUE(WaitFor(
        [&]
        {
            std::string got;
            return restarted->store()->Get("after_failover", &got) == ErrorCode::kOk && got == "yes";
        },
        10000));

    for (auto *node : live)
    {
        node->Stop();
    }
    nodes[static_cast<size_t>(leader_index)]->Stop();
}

// ============================================================================
// 3. 两节点：多数派是 2，单机一票绝不能当选
// ============================================================================
TEST_CASE(RaftTwoNodeClusterNeedsBothVotes)
{
    const std::string dir = TempDir("two");
    const int port1 = PickFreePort();
    const int port2 = PickFreePort();
    ASSERT_TRUE(port1 > 0 && port2 > 0 && port1 != port2);

    std::vector<PeerInfo> peers;
    peers.push_back(PeerInfo{1, AddrOf(port1)});
    peers.push_back(PeerInfo{2, AddrOf(port2)});
    const std::vector<std::string> addrs{AddrOf(port1), AddrOf(port2)};

    std::vector<std::unique_ptr<TestNode>> nodes;
    for (int i = 0; i < 2; ++i)
    {
        auto node = std::make_unique<TestNode>();
        node->id = i + 1;
        node->port = (i == 0 ? port1 : port2);
        node->data_dir = dir + "/n" + std::to_string(i + 1);
        nodes.push_back(std::move(node));
    }

    std::string err;
    ASSERT_TRUE(nodes[0]->Start(peers, &err));

    // 单机（1/2）必须一直选不出 leader：等 1.5s ≈ 5 个选举超时，足够它试很多次
    std::this_thread::sleep_for(std::chrono::milliseconds(1500));
    const RaftStatus alone = nodes[0]->server->raft()->GetStatus();
    EXPECT_NE(Role::kLeader, alone.role);
    EXPECT_EQ(size_t{2}, alone.peer_count);

    // 两个都在才是多数派
    ASSERT_TRUE(nodes[1]->Start(peers, &err));
    std::vector<TestNode *> live{nodes[0].get(), nodes[1].get()};
    int leader_index = -1;
    ASSERT_TRUE(WaitForStableLeader(live, &leader_index, 10000));

    KVClient client(addrs, 3000);
    EXPECT_EQ(ErrorCode::kOk, client.Put("two", "nodes"));
    std::string value;
    EXPECT_EQ(ErrorCode::kOk, client.Get("two", &value));
    EXPECT_EQ(std::string("nodes"), value);

    // 杀掉 leader：幸存节点拿不到第 2 票，不能自己当选
    live[static_cast<size_t>(leader_index)]->Stop();
    live.erase(live.begin() + leader_index);
    KVServer *survivor = live[0]->server.get();
    std::this_thread::sleep_for(std::chrono::milliseconds(1500));
    EXPECT_NE(Role::kLeader, survivor->raft()->CurrentRole());

    // 没有多数派时写入必须失败（绝不能返回 kOk，那就是脑裂下的静默写成功）
    KVClient lonely({live[0]->port == port1 ? addrs[0] : addrs[1]}, 1000);
    EXPECT_EQ(ErrorCode::kUnavailable, lonely.Put("no", "quorum"));

    for (auto *node : live)
    {
        node->Stop();
    }
}
