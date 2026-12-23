# RaftKV

用 **Java 21 标准库从零实现**的固定成员 Raft 分布式键值存储：Leader 选举、日志复制、WAL、持久化、快照、InstallSnapshot、故障注入测试和 `kvctl` 客户端齐全。不依赖 Netty、Spring 或任何第三方库。

**GitHub 仓库：<https://github.com/yonghuming766/raftkv>**

> 这是课程/个人作品级别的完整协议实现，不是生产数据库。性能数字来自本机回环 5 个 JVM 的实测，详见下文。

## 为什么这个项目适合后端校招

- **不是 CRUD**：核心是共识协议、持久化顺序、日志冲突恢复、快照一致性和故障后安全。
- **能展示调试与验证能力**：测试不只覆盖正常路径，而是覆盖 Leader 宕机、网络分区、旧 Leader 未提交日志、WAL 断电残尾、节点重启和快照追赶。
- **证据可复现**：测试、故障切换和基准脚本都在仓库中，原始结果在 `evidence/`。
- **可以深挖**：每个设计点都能对应到 Raft 论文的安全性质与真实代码。

## 真实运行结果

环境：Windows 11，JDK 21.0.11，16 个逻辑处理器，所有节点和客户端在同一台机器上。

### 1. 集成测试：6/6 通过

运行 `scripts/test.cmd`，结果保存在 [`evidence/unit-tests.txt`](./evidence/unit-tests.txt)。

| 测试 | 覆盖内容 |
|---|---|
| `single_node_crud` | 单节点 PUT/GET/DELETE；非法命令拒绝 |
| `three_node_replication_and_leader_failover` | 3 节点复制；强制移除 Leader；新 Leader 继续提交且旧已提交值仍在 |
| `leader_partition_safety_and_heal` | 旧 Leader 被隔离后产生未提交日志；多数派选新 Leader 并提交新值；愈合后旧日志被截断，集群收敛 |
| `lagging_follower_catches_up_via_install_snapshot` | Follower 落后于 Leader 快照，通过 `InstallSnapshot` 恢复并追上 |
| `snapshot_crash_recovery` | 写入 23 个键并触发多次快照；关闭、重开节点后所有键可读 |
| `wal_partial_tail_repair` | 模拟 WAL 写入半条记录；重启加载时保留已校验前缀并截断损坏残尾 |

### 2. 真实 5 进程故障切换：3 轮，已提交写入丢失 0 条

运行 `scripts/chaos-test.cmd`，原始数据：[`evidence/chaos-real.json`](./evidence/chaos-real.json)。

- 启动 5 个独立 JVM，通过真实 TCP RPC 运行；
- 提交 25 条初始数据，之后每轮直接 `destroyForcibly()` 杀掉当前 Leader；
- 等待新 Leader，写入新数据，再校验所有曾确认成功的写入，并从磁盘重启被杀的节点等待追赶；
- 共 3 轮：Leader 进程被强制终止的节点为 `[0, 2, 3]`；
- 故障恢复到新 Leader 成功写入的耗时：`[530, 511, 522] ms`，平均 **521.0 ms**，最大 **530 ms**；
- 累计确认成功的写入 **28 条**，3 轮后丢失 **0 条**；
- 3 次杀死的节点均从自身磁盘重启并重新加入集群。

### 3. 真实 TCP 写负载：200/200 成功，200/200 GET 校验通过

运行 `scripts/benchmark.cmd`，原始数据：[`evidence/benchmark-real.json`](./evidence/benchmark-real.json)。

| 配置 | 数值 |
|---|---|
| 集群 | 5 个节点进程，本机回环 TCP |
| 节点 JVM | `-Xms32m -Xmx128m`，JDK 21.0.11 |
| 请求 | 200 次 PUT，4 并发，value 64 字节 |
| 成功 / 错误 | 200 / 0 |
| 随后 GET 校验 | 200 / 200 值一致 |
| 写入窗口耗时 | 2.9735 s |
| 吞吐 | **67.26 ops/s** |
| P50 / P95 / P99 / max | **56.271 / 93.926 / 117.014 / 121.368 ms** |
| 客户端视角 | 每个 RPC 新建一条 TCP 连接；统计包含客户端连接、序列化与等待多数派提交 |

测试配置关闭了自动快照（`--snapshot-threshold 5000`）以避免压缩停顿影响；快照、残尾和安装快照由上面的集成测试单独覆盖。3 秒的窗口明显小于选举超时，P95 只代表这一小段负载，不是长期稳定性结论。同一配置在不同批次运行中曾观察到约 67–105 ops/s、P95 约 56–94 ms 的波动，说明短时基准受机器调度和磁盘 fsync 抖动影响，不能只报最好一次。

## 快速开始

要求：JDK 21 和 PowerShell（Windows）。所有命令在 `projects/raftkv` 目录下执行。

```powershell
# 编译主程序与测试，打包 build/raftkv.jar
cmd /c scripts\build.cmd

# 6 个集成测试（进程内真实 RaftNode + 可故障注入网络）
cmd /c scripts\test.cmd

# 可复现实验：5 个 JVM 的 Leader 强杀 / 恢复 / 重启
cmd /c scripts\chaos-test.cmd

# 可复现实验：5 节点真实 TCP 写负载
cmd /c scripts\benchmark.cmd
```

直接启动节点和手工体验：

```powershell
$peers = "127.0.0.1:7201,127.0.0.1:7202,127.0.0.1:7203"
# 分别在三个终端启动（data-dir 互不相同）
java -cp build/classes raftkv.Main --id 0 --peers $peers --data-dir run/node0
java -cp build/classes raftkv.Main --id 1 --peers $peers --data-dir run/node1
java -cp build/classes raftkv.Main --id 2 --peers $peers --data-dir run/node2

java -cp build/classes raftkv.Cli --peers $peers status
java -cp build/classes raftkv.Cli --peers $peers put course raftkv
java -cp build/classes raftkv.Cli --peers $peers get course
java -cp build/classes raftkv.Cli --peers $peers del course
```

`RaftClient` 会向各节点查询角色、缓存 Leader、在 `NOT_LEADER` 或连接失败时重试；底层每个 RPC 新建 TCP 连接，优先保证代码清晰。

## 架构

```mermaid
flowchart LR
    C[kvctl / RaftClient] -->|CommandRequest| S[RpcServer :7201]
    S --> N[RaftNode]
    N -->|Raft RPC over TCP| P[Peer RpcServer]
    N --> L[In-memory Raft log]
    L -->|apply committed| KV[KVStateMachine]
    N --> D[DiskStorage]
    D --> M[meta.bin currentTerm + votedFor]
    D --> W[wal.bin checksummed records]
    D --> SN[snapshot.bin state machine image]
```

一个写请求：Leader 先把条目追加到 WAL 并强制落盘 → 并行发送 `AppendEntries` → 多数派 `matchIndex` 达到该索引且条目属于当前任期 → 推进 `commitIndex` → 应用状态机 → 返回客户端。读请求也进入日志，因此线性一致但比 ReadIndex 更重。

详细状态、持久化顺序和故障处理见 [`docs/design.md`](./docs/design.md)。

## 项目结构

```text
src/main/java/raftkv/
  RaftNode.java              Raft 核心状态机与定时器
  DiskStorage.java           WAL / 元数据 / 快照 / 残尾修复
  KVStateMachine.java        键值状态机
  Protocol.java              全部 RPC 与客户端消息
  RpcServer.java             TCP 服务端
  TcpTransport.java          客户端侧 RPC 传输
  RaftClient.java / Cli.java Leader 发现、重试与 kvctl
  InMemoryNetwork.java       可阻断链路的内存网络
  tools/LoadRunner.java      TCP 写负载 + GET 校验
  tools/ClusterChaosTest.java 5 JVM 杀 Leader / 验证 / 重启
src/test/java/raftkv/RaftKVTest.java  无第三方依赖的测试入口
scripts/                    构建、测试、混沌测试、基准脚本
docs/design.md              设计、安全性质、故障处理、限制
evidence/                   真实测试与基准原始输出
```

## 实现要点

- **选举**：随机化 election timeout（默认 350–650 ms），每个任期只投一票，日志新旧比较使用 `(lastLogTerm, lastLogIndex)`。
- **日志复制**：支持批量 `AppendEntries`、快速冲突回退、心跳、当前任期直接提交规则、新 Leader NOOP。
- **持久化**：`meta.bin` 保存 `currentTerm/votedFor`；`wal.bin` 为长度前缀 + CRC32 追加记录；`snapshot.bin` 使用长度 + CRC32。所有关键写在回复前 `force(true)`。
- **快照**：Leader/Follower 都能本地压缩；Leader 在 follower 的 `nextIndex <= snapshotIndex` 时发送 `InstallSnapshot`。
- **失效处理**：客户端超时/重试；旧 Leader 的 `pending` future 在失去领导权时以 `NOT_LEADER` 完成；读也走日志，避免脏读。
- **测试可观测**：每个节点有 `status`（term、role、leader、commitIndex、lastApplied、lastIndex、snapshotIndex、logSize），便于对状态断言。

## 已知限制（面试时也要如实说）

- 实现是**固定成员**，不支持动态配置变更；没有分片/多 Raft Group。
- 每请求新建 TCP 连接、Java 原生序列化；只适用于本机受信环境，没有 TLS、认证、压缩或连接池。
- 读路径写日志的代价较高，尚未实现 ReadIndex/Lease Read。
- 快照为全内存快照；大状态需要外部存储引擎与流式快照。
- 仅验证了单机多进程、短时运行和故障注入场景；没有跨机网络、长期稳定性、生产级监控和容量测试。
- 性能数字是本机环回环境的端到端观测，不代表生产或极限吞吐。

## 简历可写条目（均来自本仓库真实结果）

> - 使用 **Java 21 从零实现基于 Raft 的分布式键值存储**，支持 Leader 选举、日志复制、WAL 持久化、状态机快照、日志压缩与 `InstallSnapshot`，配套 `kvctl` 客户端。
> - 编写故障注入测试覆盖 Leader 强杀、网络分区、旧 Leader 未提交日志回滚、WAL 残尾、快照恢复等场景；**6 项集成测试全部通过**。在 5 节点真实 TCP 集群的 **3 轮 Leader 强杀**中，**28 条已确认写入丢失 0 条**，平均 **521 ms** 恢复新 Leader 写入，节点均可从磁盘重启并追赶。
> - 在 5 节点单机回环、JDK 21、每节点 128 MB 堆、64 B value、4 并发配置下完成 200 次 PUT：**200/200 成功、200/200 GET 校验通过，吞吐 67.26 ops/s，P95 93.926 ms**（每请求新建 TCP 连接，测试数据量小，非生产基准；多次运行有波动）。
