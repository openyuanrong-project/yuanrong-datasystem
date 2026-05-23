# kvtest Benchmark Set/Get 模式指南

> **相关文档：** [编译部署与通用配置](user-guide.md) | [Pipeline 模式](pipeline-guide.md) | [Cache 模式](cache-guide.md)

Benchmark 模式用于精确测量 KVClient Set/Get 操作的吞吐和延迟。与 Pipeline 模式（持续运行、Writer/Reader 角色、通知机制）不同，Benchmark 模式采用轮次执行（round-based），每轮包含 Set → Get → Del 三个阶段，逐阶段计时并输出 CSV。

**适用场景：**
- Worker 端 Set/Get 吞吐基线测量
- 不同线程数下的延迟分布对比（P50/P90/P99/Max）
- 跨节点 Get 性能测试（SHM 本地读 vs UB 远端读）
- `string_view` vs `create_buffer` 两种 Set API 路径对比
- Worker 共享内存压力测试

---

## 1. 测试模式详解

配置 `test_mode` 字段选择测试模式。6 种模式对应不同的客户端-Worker 拓扑：

### set_local — 本地 Set 吞吐

```
┌──────────┐    Set     ┌───────────┐
│  Client  │ ────────── │ Worker A  │
│          │            │ (local)   │
└──────────┘            └───────────┘
```

Client 通过 ServiceDiscovery 连接本地 Worker，执行 Set 操作。测量本地 Set 吞吐。

### set_remote — 远端 Set 吞吐

```
┌──────────┐    Set     ┌───────────┐
│  Client  │ ────────── │ Worker B  │
│          │   (UB)     │ (remote)  │
└──────────┘            └───────────┘
```

Client 直连远端 Worker（`remote_worker.host:port`），执行 Set 操作。测量 UB 网络 Set 吞吐。

### get_local — 本地 Get 延迟

```
┌──────────┐   Set+Get  ┌───────────┐
│  Client  │ ────────── │ Worker A  │
│          │            │ (local)   │
└──────────┘            └───────────┘
```

Client 先 Set 数据到本地 Worker，再 Get 读回。测量本地 Set + Get 延迟。

### get_cross_node — 跨节点 Get（测 UB 网络）

```
┌──────────┐   Set     ┌───────────┐
│  Client  │ ────────  │ Worker B  │
│  (local  │           │ (remote)  │
│   SD)    │           └───────────┘
│          │
│          │   Get     ┌───────────┐
│          │ ────────  │ Worker A  │
│          │           │ (local)   │
└──────────┘           └───────────┘
```

Set 阶段使用远端 Client 写入 Worker B，Get 阶段使用本地 Client 从 Worker A 读取（触发跨节点数据拉取）。这是测试 **UB 网络 Get 延迟** 的关键模式。

### get_remote_direct — 直连远端 Get

```
┌──────────┐  Set+Get  ┌───────────┐
│  Client  │ ────────  │ Worker B  │
│          │   (UB)    │ (remote)  │
└──────────┘           └───────────┘
```

Client 直连远端 Worker，先 Set 再 Get。测量远端 Worker 本地的 Set + Get 延迟（不经跨节点传输）。

### get_remote_cross — 双客户端跨节点读写

```
┌──────────┐   Set     ┌───────────┐
│ Client A │ ────────  │ Worker A  │
│ (local)  │           │ (local)   │
└──────────┘           └───────────┘

┌──────────┐   Get     ┌───────────┐
│ Client B │ ────────  │ Worker B  │
│ (remote  │   (UB)    │ (remote)  │
│   SD)    │           └───────────┘
```

Set 阶段由本地 Client 写入 Worker A，Get 阶段由远端 Client 从 Worker B 读取（触发 Worker B → Worker A 的跨节点拉取）。测试 **完整的跨节点读路径**。

---

## 2. 配置参数

### Benchmark 专用参数

以下参数仅在 `test_mode` 非空时生效：

| 参数 | 类型 | 默认值 | 说明 |
|------|------|--------|------|
| `test_mode` | string | **必填** | 测试模式：`set_local` / `set_remote` / `get_local` / `get_cross_node` / `get_remote_direct` / `get_remote_cross` |
| `worker_memory_mb` | int | **必填** | Worker 共享内存上限（MB），用于计算每轮 key 数 |
| `num_threads` | int | 1 | 并发线程数 |
| `duration_seconds` | int | 0 | 总运行时长（秒），0 = 不限时 |
| `total_rounds` | int | 0 | 总轮数，0 = 不限轮 |
| `set_api` | string | "string_view" | Set API 路径：`"string_view"` 或 `"create_buffer"` |
| `cleanup_method` | string | "del" | 清理方式：`"del"`（每轮删除）或 `"ttl"`（TTL 过期） |
| `remote_worker.host` | string | "" | 远端 Worker IP，跨节点模式必填 |
| `remote_worker.port` | int | 31501 | 远端 Worker 端口 |

### TTL 清理参数（`cleanup_method = "ttl"` 时）

| 参数 | 类型 | 默认值 | 说明 |
|------|------|--------|------|
| `set_param.ttl_second` | int | **必填** | TTL 秒数，必须 > 0 |

### ConnectOptions 覆盖

通过 `connect_options` 字段可以覆盖 SDK 连接参数：

```json
{
  "connect_options": {
    "connect_timeout_ms": 5000,
    "request_timeout_ms": 50,
    "enable_cross_node_connection": false,
    "fast_transport_mem_size": "1GB"
  }
}
```

### Key 数量计算

每轮写入的 key 数量由 `worker_memory_mb` 和 `data_sizes[0]` 自动计算：

```
keys_per_round = floor(worker_memory_mb × 0.8 × 1024 × 1024 / data_size_bytes)
```

例如 `worker_memory_mb=4096`、`data_sizes=["8MB"]`，则每轮写入 `4096 × 0.8 × 1024 × 1024 / 8388608 = 409` 个 key。

### 执行流程

每轮（round）执行三个阶段：

```
Round N:
  ① Set phase:  N 个线程并发写入 keys_per_round 个 key（barrier 同步）
  ② Get phase:  N 个线程并发读取（仅 get_* 模式，barrier 同步）
  ③ Cleanup:    删除 key（cleanup_method=del）或等待 TTL 过期（cleanup_method=ttl）
```

线程间使用 Barrier 同步，确保所有线程完成当前阶段后统一进入下一阶段。

### 运行时长控制

Benchmark 模式**不使用 `target_qps` 限速**——每轮全速执行，测量的是最大吞吐和延迟。通过以下参数控制何时停止：

| 参数组合 | 行为 |
|---------|------|
| `total_rounds=5` | 运行 5 轮后停止 |
| `duration_seconds=60` | 运行 60 秒后停止（可能跑不满整轮） |
| `total_rounds=5, duration_seconds=120` | 任意条件先满足则停止 |
| `total_rounds=0, duration_seconds=0` | 无限运行，需 `Ctrl+C` 停止 |

---

## 3. 使用示例

### 场景 A：本地 Set 吞吐基线（8T）

**前置条件：** etcd + 1 个 Worker 运行中。

**配置 `config/bench_set_local.json`：**
```json
{
  "etcd_address": "127.0.0.1:2379",
  "listen_port": 9000,
  "test_mode": "set_local",
  "worker_memory_mb": 4096,
  "num_threads": 8,
  "total_rounds": 5,
  "data_sizes": ["8MB"],
  "set_api": "string_view",
  "cleanup_method": "del"
}
```

**运行：**
```bash
LD_LIBRARY_PATH=./lib:$LD_LIBRARY_PATH ./kvtest config/bench_set_local.json
```

**预期输出：**
```
Benchmark config: keys_per_round=409, threads=8, data_size=8388608, ...
Round 0 starting
Round 0 complete
...
Benchmark finished: rounds=5, set=2045, get=0, del=2045
```

### 场景 B：本地 Set + Get 延迟测量

**配置 `config/bench_get_local.json`：**
```json
{
  "etcd_address": "127.0.0.1:2379",
  "listen_port": 9000,
  "test_mode": "get_local",
  "worker_memory_mb": 4096,
  "num_threads": 8,
  "duration_seconds": 60,
  "data_sizes": ["8MB"],
  "set_api": "string_view",
  "cleanup_method": "del"
}
```

**运行：**
```bash
LD_LIBRARY_PATH=./lib:$LD_LIBRARY_PATH ./kvtest config/bench_get_local.json
```

Set 和 Get 操作均使用本地 Worker，测量本地路径的完整 Set + Get 延迟。

### 场景 C：跨节点 Get 性能（SHM vs UB 对比）

**前置条件：** etcd + 2 个 Worker 运行中（Worker A: 192.168.1.10:31501, Worker B: 192.168.1.11:31501）。

**配置 `config/bench_cross_node.json`：**
```json
{
  "etcd_address": "192.168.1.10:2379",
  "listen_port": 9000,
  "test_mode": "get_cross_node",
  "worker_memory_mb": 4096,
  "num_threads": 8,
  "total_rounds": 3,
  "data_sizes": ["8MB"],
  "set_api": "string_view",
  "cleanup_method": "del",
  "remote_worker": {
    "host": "192.168.1.11",
    "port": 31501
  }
}
```

**运行：**
```bash
LD_LIBRARY_PATH=./lib:$LD_LIBRARY_PATH ./kvtest config/bench_cross_node.json
```

Set 阶段写入远端 Worker B，Get 阶段从本地 Worker A 读取（触发 Worker A → Worker B 跨节点数据拉取）。适合对比本地 Get 延迟与跨节点 Get 延迟。

### 场景 D：远端 Set 吞吐（UB 写入）

**配置 `config/bench_set_remote.json`：**
```json
{
  "etcd_address": "127.0.0.1:2379",
  "listen_port": 9000,
  "test_mode": "set_remote",
  "worker_memory_mb": 4096,
  "num_threads": 4,
  "total_rounds": 5,
  "data_sizes": ["8MB"],
  "set_api": "string_view",
  "cleanup_method": "del",
  "remote_worker": {
    "host": "192.168.1.11",
    "port": 31501
  }
}
```

Client 直连远端 Worker 执行 Set，测量 UB 网络的 Set 吞吐。

### 场景 E：TTL 清理模式

**配置 `config/bench_ttl.json`：**
```json
{
  "etcd_address": "127.0.0.1:2379",
  "listen_port": 9000,
  "test_mode": "set_local",
  "worker_memory_mb": 4096,
  "num_threads": 1,
  "total_rounds": 3,
  "data_sizes": ["8MB"],
  "set_api": "string_view",
  "cleanup_method": "ttl",
  "set_param": {
    "ttl_second": 10
  }
}
```

每轮 Set 后等待 10 秒 TTL 过期，不执行 Del。适用于不可手动删除的场景。

### 场景 F：create_buffer API 路径

**配置 `config/bench_create_buffer.json`：**
```json
{
  "etcd_address": "127.0.0.1:2379",
  "listen_port": 9000,
  "test_mode": "set_local",
  "worker_memory_mb": 4096,
  "num_threads": 4,
  "total_rounds": 5,
  "data_sizes": ["8MB"],
  "set_api": "create_buffer",
  "cleanup_method": "del"
}
```

使用 `Create → WLatch → MemoryCopy → UnWLatch → Set(buffer)` 路径写入，与 `string_view` 路径对比延迟。

---

## 4. Set API 路径说明

| 路径 | SDK 调用序列 | 特点 |
|------|-------------|------|
| `string_view` | `Set(key, StringView(data), param)` | 直接写入，API 简洁，延迟较低 |
| `create_buffer` | `Create(key, size, param, buf)` → `buf.WLatch()` → `buf.MemoryCopy(data, size)` → `buf.UnWLatch()` → `Set(buf)` | 显式 SHM Buffer 路径，可测量 Create + MemoryCopy 开销 |

---

## 5. 清理方式说明

| 方式 | 行为 | 适用场景 |
|------|------|---------|
| `del` | 每轮 Set/Get 后调用 `Del(keys)` 立即释放 Worker 内存 | 通用场景，每轮内存占用归零 |
| `ttl` | Set 时设置 `ttl_second`，每轮结束后等待 TTL 过期 | 不可手动删除的场景，需要 Worker 自动过期 |

**注意：** `cleanup_method = "ttl"` 时必须同时配置 `set_param.ttl_second`，且值 > 0。

---

## 6. 指标输出

Benchmark 模式在输出目录下生成 `benchmark_phases.csv`：

```csv
round,phase,ops,avg_ms,p50_ms,p90_ms,p99_ms,max_ms,total_ms,qps
0,set,409,1.234,1.100,1.315,2.078,3.500,504.6,810.5
0,get,409,0.567,0.500,0.612,0.890,1.200,231.9,1763.7
0,del,409,0.123,0.100,0.145,0.200,0.350,50.3,8127.2
1,set,409,1.100,1.050,1.200,1.800,2.900,449.9,909.1
```

**字段说明：**

| 字段 | 说明 |
|------|------|
| `round` | 轮次编号（从 0 开始） |
| `phase` | 阶段：`set` / `get` / `del` |
| `ops` | 成功操作数 |
| `avg_ms` | 平均延迟（毫秒） |
| `total_ms` | 阶段总耗时（毫秒） |
| `qps` | 阶段 QPS（ops × 1000 / total_ms） |

Set-only 模式（`set_local` / `set_remote`）没有 `get` 行。`cleanup_method = "ttl"` 没有 `del` 行。

---

## 7. 故障排查

| 错误信息 | 原因 | 解决方案 |
|---------|------|---------|
| `worker_memory_mb required when test_mode is set` | 未配置 `worker_memory_mb` | 添加 `"worker_memory_mb": 4096` |
| `remote_worker required for test_mode` | 跨节点模式未配置远端 Worker | 添加 `"remote_worker": {"host": "...", "port": 31501}` |
| `set_param.ttl_second must be > 0 when cleanup_method=ttl` | TTL 模式未设置过期时间 | 添加 `"set_param": {"ttl_second": 10}` |
| `set_api must be 'string_view' or 'create_buffer'` | set_api 值非法 | 使用 `"string_view"` 或 `"create_buffer"` |
| Set 成功数 < keys_per_round | Worker 内存不足或请求超时 | 增大 `worker_memory_mb` 或检查 Worker 状态 |
| 跨节点 Get 全部失败 | Worker 间网络不通 | 检查 UB/网络连通性，确认 `enable_cross_node_connection` |
