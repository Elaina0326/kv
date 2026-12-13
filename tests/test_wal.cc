// WAL 崩溃恢复测试
//
//   1. 尾部半条记录
//   2. 尾部整条记录 
//   3. 文件中段 
//   4. 读取本身失败（EIO）     
#include "test_framework.h"

#include <sys/stat.h>
#include <unistd.h>

#include <cstdio>
#include <string>
#include <vector>

#include "common/log_entry.h"
#include "storage/wal.h"

using namespace raftkv;

namespace
{

    std::string TempDir(const char *tag)
    {
        const std::string path = std::string("/tmp/kvtest_wal_") + tag + "_" +
                                 std::to_string(static_cast<long long>(::getpid()));
        ::mkdir(path.c_str(), 0755);
        return path;
    }

    size_t FileSize(const std::string &path)
    {
        struct stat st{};
        if (::stat(path.c_str(), &st) != 0)
        {
            return 0;
        }
        return static_cast<size_t>(st.st_size);
    }

    // 把文件第 offset 个字节取反（模拟位翻转 / 介质损坏）
    bool FlipByte(const std::string &path, long offset)
    {
        std::FILE *fp = std::fopen(path.c_str(), "r+b");
        if (fp == nullptr)
        {
            return false;
        }
        if (std::fseek(fp, offset, SEEK_SET) != 0)
        {
            std::fclose(fp);
            return false;
        }
        const int c = std::fgetc(fp);
        if (c == EOF)
        {
            std::fclose(fp);
            return false;
        }
        std::fseek(fp, offset, SEEK_SET);
        std::fputc(c ^ 0xFF, fp);
        std::fclose(fp);
        return true;
    }

    LogEntry MakeEntry(uint64_t index, const std::string &data)
    {
        LogEntry entry;
        entry.index = index;
        entry.term = 1;
        entry.type = EntryType::kCommand;
        entry.data = data;
        return entry;
    }

    // 写两条日志，出参返回两条记录的字节数之和（16 字节文件头之后的部分）
    bool WriteTwoEntries(const std::string &path, size_t *record_bytes)
    {
        Wal wal;
        std::string err;
        if (!wal.Open(path, false, &err))
        {
            return false;
        }
        if (!wal.Load(&err))
        {
            return false;
        }
        if (!wal.AppendEntry(MakeEntry(1, "v1"), &err))
        {
            return false;
        }
        if (!wal.AppendEntry(MakeEntry(2, "v2"), &err))
        {
            return false;
        }
        *record_bytes = wal.file_size() - 16;
        wal.Close();
        return true;
    }

} // namespace

// 1. 尾部半条记录：write 到一半掉电
TEST_CASE(WalTornTailIsTruncated)
{
    const std::string dir = TempDir("torn");
    const std::string path = dir + "/raft.wal";
    size_t records = 0;
    ASSERT_TRUE(WriteTwoEntries(path, &records));

    const size_t full = FileSize(path);
    ASSERT_TRUE(records > 6);
    ASSERT_TRUE(::truncate(path.c_str(), static_cast<off_t>(full - 3)) == 0); // 删掉 3 字节

    Wal wal;
    std::string err;
    ASSERT_TRUE(wal.Open(path, false, &err));
    EXPECT_TRUE(wal.Load(&err));                // 尾部撕裂属于「可恢复」
    EXPECT_EQ(size_t{1}, wal.entries().size()); // 只剩第一条
    EXPECT_EQ(uint64_t{1}, wal.last_index());
    EXPECT_EQ(full - records / 2, FileSize(path)); // 截到最后一条完整记录
}

// 2. 尾部整条记录 CRC 坏：长度对、内容乱（掉电的另一种签名）
TEST_CASE(WalTailCrcErrorIsTruncated)
{
    const std::string dir = TempDir("tailcrc");
    const std::string path = dir + "/raft.wal";
    size_t records = 0;
    ASSERT_TRUE(WriteTwoEntries(path, &records));
    const size_t full = FileSize(path);

    // 第二条记录的 body 内翻一个字节：16 头 + 第一条记录 + 8 字节记录头 + 2
    ASSERT_TRUE(FlipByte(path, static_cast<long>(16 + records / 2 + 8 + 2)));

    Wal wal;
    std::string err;
    ASSERT_TRUE(wal.Open(path, false, &err));
    EXPECT_TRUE(wal.Load(&err)); // 坏记录在尾部 → 当作撕裂处理
    EXPECT_EQ(size_t{1}, wal.entries().size());
    EXPECT_TRUE(FileSize(path) < full);
}

// 3. 中段 CRC 坏：坏记录后面还有完整记录 → 必须拒绝启动，且不能动文件
TEST_CASE(WalMidFileCorruptionRefusesToStart)
{
    const std::string dir = TempDir("midcrc");
    const std::string path = dir + "/raft.wal";
    size_t records = 0;
    ASSERT_TRUE(WriteTwoEntries(path, &records));
    const size_t full = FileSize(path);

    // 第一条记录的 body 内翻一个字节 → CRC 坏，但它不在文件末尾
    ASSERT_TRUE(FlipByte(path, 16 + 8 + 2));

    Wal wal;
    std::string err;
    ASSERT_TRUE(wal.Open(path, false, &err));
    EXPECT_FALSE(wal.Load(&err));    // 中段损坏：拒绝
    EXPECT_EQ(full, FileSize(path)); // 且绝不截断
    EXPECT_TRUE(err.find("corrupted") != std::string::npos);
}

// 4. 读取本身失败（EIO）：不是撕裂，也不能截断
TEST_CASE(WalReadErrorDoesNotTruncate)
{
    const std::string dir = TempDir("eio");
    const std::string path = dir + "/raft.wal";
    size_t records = 0;
    ASSERT_TRUE(WriteTwoEntries(path, &records));
    const size_t full = FileSize(path);

    Wal wal;
    std::string err;
    ASSERT_TRUE(wal.Open(path, false, &err)); // 先正常打开（Open 会读 magic）
    SetReadFaultForTesting(1);                // 让 Load 的第一次底层读失败
    EXPECT_FALSE(wal.Load(&err));
    EXPECT_EQ(full, FileSize(path));
    EXPECT_TRUE(err.find("read failed") != std::string::npos);
}
