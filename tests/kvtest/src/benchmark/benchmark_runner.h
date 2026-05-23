#pragma once
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <mutex>
#include <string>
#include <thread>
#include <utility>
#include <vector>

// Key calculation utilities
int CalcKeysPerRound(int workerMemoryMb, uint64_t dataSize);
std::string MakeBenchKey(int round, int index);
std::pair<int, int> ThreadKeyRange(int totalKeys, int numThreads, int threadId);

// Phase execution functions (template on client type for testability)
template<typename Client>
int RunSetPhase(Client *client, int round, int startKey, int numKeys,
                const std::string &setApi, const std::string &data);

template<typename Client>
int RunGetPhase(Client *client, int round, int startKey, int numKeys);

template<typename Client>
void RunDelPhase(Client *client, int round, int startKey, int numKeys);

// Thread barrier for phase synchronization
class Barrier {
public:
    explicit Barrier(int count) : threshold_(count), count_(count) {}
    void Wait() {
        std::unique_lock<std::mutex> lock(mutex_);
        if (--count_ == 0) {
            count_ = threshold_;
            generation_++;
            cv_.notify_all();
        } else {
            auto gen = generation_;
            cv_.wait(lock, [&] { return gen != generation_; });
        }
    }
private:
    std::mutex mutex_;
    std::condition_variable cv_;
    int threshold_;
    int count_;
    int generation_ = 0;
};

struct BenchmarkStats {
    std::atomic<int> roundsCompleted{0};
    std::atomic<int> totalSet{0};
    std::atomic<int> totalGet{0};
    std::atomic<int> totalDel{0};
};

struct BenchmarkParams {
    int numThreads = 1;
    int keysPerRound = 0;
    std::string setApi = "string_view";
    bool isGetMode = false;
    std::string cleanupMethod = "del";
    int ttlSeconds = 0;
    int maxRounds = 0;      // 0 = infinite
    int64_t maxDurationMs = 0;  // 0 = infinite
    uint64_t dataSize = 0;
    std::string data;
};

template<typename Client>
void RunBenchmarkRounds(Client *client, BenchmarkStats *stats, const BenchmarkParams &params);

// --- Template implementations (header-only for template linkage) ---

template<typename Client>
int RunSetPhase(Client *client, int round, int startKey, int numKeys,
                const std::string &setApi, const std::string &data) {
    int ok = 0;
    for (int i = 0; i < numKeys; i++) {
        std::string key = MakeBenchKey(round, startKey + i);
        if (setApi == "string_view") {
            if (client->Set(key, data)) ok++;
        } else if (setApi == "create_buffer") {
            if (client->CreateAndSet(key, data.size(), data)) ok++;
        }
    }
    return ok;
}

template<typename Client>
int RunGetPhase(Client *client, int round, int startKey, int numKeys) {
    int ok = 0;
    for (int i = 0; i < numKeys; i++) {
        std::string key = MakeBenchKey(round, startKey + i);
        std::string out;
        if (client->Get(key, out)) ok++;
    }
    return ok;
}

template<typename Client>
void RunDelPhase(Client *client, int round, int startKey, int numKeys) {
    std::vector<std::string> keys;
    keys.reserve(numKeys);
    for (int i = 0; i < numKeys; i++) {
        keys.push_back(MakeBenchKey(round, startKey + i));
    }
    client->Del(keys);
}

template<typename Client>
void RunBenchmarkRounds(Client *client, BenchmarkStats *stats, const BenchmarkParams &params) {
    auto startTime = std::chrono::steady_clock::now();

    for (int round = 0; params.maxRounds == 0 || round < params.maxRounds; round++) {
        // Check duration
        if (params.maxDurationMs > 0) {
            auto elapsed = std::chrono::duration_cast<std::chrono::milliseconds>(
                std::chrono::steady_clock::now() - startTime).count();
            if (elapsed >= params.maxDurationMs) break;
        }

        Barrier barrier(params.numThreads);
        std::vector<std::thread> threads;

        for (int t = 0; t < params.numThreads; t++) {
            threads.emplace_back([&, t]() {
                auto range = ThreadKeyRange(params.keysPerRound, params.numThreads, t);
                int startKey = range.first;
                int numKeys = range.second;
                if (numKeys == 0) {
                    barrier.Wait();  // Set phase barrier
                    if (params.isGetMode) barrier.Wait();  // Get phase barrier
                    barrier.Wait();  // Cleanup phase barrier
                    return;
                }

                // Set phase
                int setOk = RunSetPhase(client, round, startKey, numKeys, params.setApi, params.data);
                stats->totalSet += setOk;

                barrier.Wait();  // Sync after Set

                // Get phase (only for get modes)
                if (params.isGetMode) {
                    int getOk = RunGetPhase(client, round, startKey, numKeys);
                    stats->totalGet += getOk;
                    barrier.Wait();  // Sync after Get
                }

                // Cleanup phase
                if (params.cleanupMethod == "del") {
                    RunDelPhase(client, round, startKey, numKeys);
                    stats->totalDel += numKeys;
                }

                barrier.Wait();  // Sync after Cleanup
            });
        }

        for (auto &t : threads) t.join();
        stats->roundsCompleted++;

        // TTL mode: sleep between rounds
        if (params.cleanupMethod == "ttl" && params.ttlSeconds > 0) {
            std::this_thread::sleep_for(std::chrono::seconds(params.ttlSeconds));
        }
    }
}
