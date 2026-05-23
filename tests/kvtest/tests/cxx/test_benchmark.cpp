#include "test_harness.h"
#include "benchmark/benchmark_runner.h"
#include "common/config.h"
#include <thread>

// --- Key calculation tests ---

TEST(CalcKeysPerRound_Basic) {
    // 4096MB * 0.8 / 8MB = 409 keys
    int keys = CalcKeysPerRound(4096, 8 * 1024 * 1024);
    ASSERT_EQ(keys, 409);
}

TEST(CalcKeysPerRound_SmallMemory) {
    // 100MB * 0.8 / 8MB = 10 keys
    int keys = CalcKeysPerRound(100, 8 * 1024 * 1024);
    ASSERT_EQ(keys, 10);
}

TEST(CalcKeysPerRound_LargeData) {
    // 4096MB * 0.8 / 4GB = 0 keys -> clamp to 1
    int keys = CalcKeysPerRound(4096, 4ULL * 1024 * 1024 * 1024);
    ASSERT_EQ(keys, 1);
}

TEST(CalcKeysPerRound_ZeroMemory) {
    int keys = CalcKeysPerRound(0, 8 * 1024 * 1024);
    ASSERT_EQ(keys, 0);
}

// --- Key name generation tests ---

TEST(MakeBenchKey_Basic) {
    ASSERT_EQ(MakeBenchKey(0, 42), std::string("bench_0_42"));
    ASSERT_EQ(MakeBenchKey(3, 0), std::string("bench_3_0"));
    ASSERT_EQ(MakeBenchKey(10, 999), std::string("bench_10_999"));
}

// --- Thread key range tests ---

TEST(ThreadKeyRange_Basic) {
    // 512 keys, 8 threads
    auto r = ThreadKeyRange(512, 8, 0);
    ASSERT_EQ(r.first, 0);
    ASSERT_EQ(r.second, 64);
}

TEST(ThreadKeyRange_LastThread) {
    // 512 keys, 8 threads, thread 7
    auto r = ThreadKeyRange(512, 8, 7);
    ASSERT_EQ(r.first, 448);
    ASSERT_EQ(r.second, 64);
}

TEST(ThreadKeyRange_Uneven) {
    // 100 keys, 8 threads: first 4 threads get 13, rest get 12
    auto r0 = ThreadKeyRange(100, 8, 0);
    ASSERT_EQ(r0.first, 0);
    ASSERT_EQ(r0.second, 13);

    auto r7 = ThreadKeyRange(100, 8, 7);
    ASSERT_EQ(r7.first, 88);
    ASSERT_EQ(r7.second, 12);
}

TEST(ThreadKeyRange_SingleThread) {
    auto r = ThreadKeyRange(50, 1, 0);
    ASSERT_EQ(r.first, 0);
    ASSERT_EQ(r.second, 50);
}

TEST(ThreadKeyRange_MoreThreadsThanKeys) {
    // 3 keys, 8 threads: thread 0-2 get 1 each, thread 3-7 get 0
    auto r0 = ThreadKeyRange(3, 8, 0);
    ASSERT_EQ(r0.second, 1);
    auto r3 = ThreadKeyRange(3, 8, 3);
    ASSERT_EQ(r3.second, 0);
}

#include "stubs/kv_client_stub.h"

// --- BenchmarkWorker phase tests ---

TEST(BenchmarkWorker_SetPhase_StringView) {
    StubKVClient client;
    int count = RunSetPhase(&client, 0, 0, 4, "string_view", "data");
    ASSERT_EQ(count, 4);
    ASSERT_EQ(client.setCount.load(), 4);
}

TEST(BenchmarkWorker_GetPhase) {
    StubKVClient client;
    int count = RunGetPhase(&client, 0, 0, 4);
    ASSERT_EQ(count, 4);
    ASSERT_EQ(client.getCount.load(), 4);
}

TEST(BenchmarkWorker_DelPhase) {
    StubKVClient client;
    RunDelPhase(&client, 0, 0, 4);
    ASSERT_EQ(client.delCount.load(), 4);
}

TEST(BenchmarkWorker_SetPhase_Failure) {
    StubKVClient client;
    client.failSets = true;
    int count = RunSetPhase(&client, 0, 0, 4, "string_view", "data");
    ASSERT_EQ(count, 0);
    ASSERT_EQ(client.setCount.load(), 0);  // none succeeded
}

TEST(BenchmarkWorker_SetPhase_CreateBuffer) {
    StubKVClient client;
    int count = RunSetPhase(&client, 0, 0, 4, "create_buffer", "data");
    ASSERT_EQ(count, 4);
    ASSERT_EQ(client.createCount.load(), 4);
    ASSERT_EQ(client.setCount.load(), 4);
}

// --- Barrier tests ---

TEST(Barrier_Wait) {
    Barrier barrier(3);
    std::atomic<int> phase{0};
    auto fn = [&](int id) {
        barrier.Wait();
        if (id == 0) phase.store(1);
        barrier.Wait();
    };
    std::thread t0(fn, 0), t1(fn, 1), t2(fn, 2);
    t0.join(); t1.join(); t2.join();
    ASSERT_EQ(phase.load(), 1);
}

// --- Round loop test with stub ---

TEST(RunBenchmarkRounds_SingleRound) {
    StubKVClient client;
    BenchmarkStats stats;
    BenchmarkParams params;
    params.numThreads = 2;
    params.keysPerRound = 10;
    params.setApi = "string_view";
    params.isGetMode = true;
    params.cleanupMethod = "del";
    params.maxRounds = 1;
    params.maxDurationMs = 0;
    params.dataSize = 8;
    params.data = "testdata";
    RunBenchmarkRounds(&client, &stats, params);
    ASSERT_EQ(stats.roundsCompleted.load(), 1);
    ASSERT_EQ(stats.totalSet.load(), 10);
    ASSERT_EQ(stats.totalGet.load(), 10);
    ASSERT_EQ(stats.totalDel.load(), 10);
}

TEST(RunBenchmarkRounds_MultipleRounds) {
    StubKVClient client;
    BenchmarkStats stats;
    BenchmarkParams params;
    params.numThreads = 2;
    params.keysPerRound = 4;
    params.setApi = "string_view";
    params.isGetMode = false;  // set_local: Set only, no Get
    params.cleanupMethod = "del";
    params.maxRounds = 3;
    params.maxDurationMs = 0;
    params.dataSize = 8;
    params.data = "testdata";
    RunBenchmarkRounds(&client, &stats, params);
    ASSERT_EQ(stats.roundsCompleted.load(), 3);
    ASSERT_EQ(stats.totalSet.load(), 12);  // 3 rounds * 4 keys
    ASSERT_EQ(stats.totalGet.load(), 0);   // not get mode
    ASSERT_EQ(stats.totalDel.load(), 12);
}
