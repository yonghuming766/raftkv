# RaftKV 设计说明

## 1. 范围

RaftKV 是一个**固定成员**的单 Raft Group 键值存储，用 Java 21 标准库从零实现。它支持：

- 3/5 节点集群，FOLLOWER / CANDIDATE / LEADER 角色和随机化选举超时；
- `RequestVote`、`AppendEntries`、`InstallSnapshot` 三类 Raft RPC；
- `PUT / GET / DELETE`，读和写都通过 Raft 日志提交，因此读是线性一致的（实现简单，但比 ReadIndex 更贵）；
- `kvctl` 命令行客户端、节点状态查询、自动 Leader 重定向重试；
- WAL 追加写与 `force(true)`、带 CRC 的日志记录、断电残尾修复；
- 状态机快照、日志压缩、落后节点通过 `InstallSnapshot` 追赶；
- 内存网络上的故障注入测试，以及真实多 JVM、TCP 的故障切换测试。

非目标（第一版明确不做）：动态增删成员、多 Raft Group、分片、跨数据中心、TLS/鉴权、事务。

## 2. 模块

| 文件 | 作用 |
|---|---|
| `RaftNode.java` | 协议状态机、定时器、复制、提交、快照和恢复 |
| `DiskStorage.java` | `meta.bin`、追加式校验 WAL、原子快照文件 |
| `KVStateMachine.java` | 按提交顺序执行的键值状态机 |
| `RpcServer.java` / `TcpTransport.java` | 阻塞 Socket + Java 序列化的 RPC 通道 |
| `RaftClient.java` / `Cli.java` | 发现 Leader、命令重试、`kvctl` |
| `InMemoryNetwork.java` | 进程内指向真实 `RaftNode` 的可分区网络 |
| `tools/LoadRunner.java` | 端到端 TCP 写负载与 GET 校验 |
| `tools/ClusterChaosTest.java` | 启动 5 个 JVM、强杀 Leader、验证已提交数据、重启节点 |

没有引入任何第三方依赖（环境无外网，初版方案中的 Netty/Protobuf 由 JDK Socket + Java 序列化替代）。

## 3. 关键不变量与实现对应

1. **一个任期至多一个 Leader**：`RequestVote` 对 `currentTerm` 和 `votedFor` 做持久化；高任期 RPC 触发降级。
2. **Leader 不覆盖/删除自己的日志**：只有 Leader 的 `submit` 和上任时的 NOOP 会追加日志；Follower 冲突时从冲突点截断。
3. **日志匹配**：`AppendEntries` 校验 `prevLogIndex/prevLogTerm`，失败时返回冲突提示，Leader 回退 `nextIndex`。
4. **Leader 完整性**：`RequestVote` 只投给日志至少一样新的节点；新 Leader 上任追加当前任期 NOOP，只直接提交当前任期的日志（旧任期通过 NOOP 间接提交）。
5. **状态机安全**：`commitIndex` 只在多数派 `matchIndex` 达到该日志后推进，`lastApplied` 严格按序应用。
6. **持久化顺序**：答复投票/追加前先把 `currentTerm/votedFor` 或日志写入磁盘；元数据/快照用临时文件 + `force(true)` + 原子移动；WAL 每条记录有 CRC，启动时截去未写完整的尾记录。
7. **快照**：每累计 200 条（可配置）已应用日志生成一次；先落盘快照，再重写 WAL 尾部；如果 follower 的 `nextIndex` 已落后到快照之前，则发送 `InstallSnapshot`。

## 4. 一次写请求

```mermaid
sequenceDiagram
    participant C as kvctl
    participant L as Leader
    participant F as Follower(s)
    participant D as Disk
    C->>L: PUT k v
    L->>D: append WAL + fsync
    L->>F: AppendEntries(term, prev, entry)
    F->>D: persist term/vote/log
    F-->>L: success(matchIndex)
    Note over L: 多数派 matchIndex >= index<br/>且 entry.term == currentTerm
    L->>D: apply to KV state machine
    L-->>C: OK
```

读请求走同一条日志路径，因此不会从旧 Leader 或落后的 Follower 读到未提交值。

## 5. 故障处理

- **Follower 宕机**：Leader 的心跳/RPC 会超时，下一次心跳重试；恢复后从 `matchIndex+1` 继续，必要时安装快照。
- **Leader 宕机**：失去心跳的多数派选新 Leader；新 Leader 的 NOOP 提交旧日志；客户端 `RaftClient` 清理缓存的 Leader 并重新发现。
- **网络分区**：旧 Leader 在少数派一侧无法获得多数派 `matchIndex`，不能提交新日志；收到更高任期后降级。愈合后按日志匹配回退并截断未提交冲突日志。
- **节点重启**：从 `snapshot.bin + WAL` 恢复；`commitIndex` 是易失状态，因此重启后靠新 Leader 的 NOOP/心跳重新推进提交并重放日志。已提交日志由多数派和持久化保证不会丢失。
- **WAL 半条记录**：读取时只接受长度与 CRC 都完整的记录，并截断到最后一个有效字节；不会将残尾当成日志。

## 6. 测试映射

| 测试 | 验证点 |
|---|---|
| `single_node_crud` | 单节点提交、读、删、非法命令 |
| `three_node_replication_and_leader_failover` | 三副本应用、唯一 Leader、杀 Leader 后新 Leader 继续提交且旧数据仍在 |
| `leader_partition_safety_and_heal` | 旧 Leader 孤立时的未提交日志在愈合后被截断，多数派写入保留 |
| `lagging_follower_catches_up_via_install_snapshot` | 被隔离 follower 的日志落后于 Leader 快照，通过 `InstallSnapshot` 恢复 |
| `snapshot_crash_recovery` | 自动快照后关闭/重开节点，全量 23 个键可读 |
| `wal_partial_tail_repair` | WAL 损坏残尾被截断，之前校验通过的记录仍可恢复 |

真实 TCP 的 5 节点故障切换见 `tools/ClusterChaosTest.java` 与 `evidence/chaos-real.json`。

## 7. 已知限制与后续方向

- 每个 RPC 新建 TCP 连接，没有连接池/批处理，吞吐不是性能上限；适合正确性与协议展示。
- `GET` 也写 Raft 日志，简单且线性一致，但贵；ReadIndex 是下一步。
- 固定成员，不支持 Joint Consensus；心跳频率、选举超时是固定配置。
- Java 原生序列化仅适合本机受信网络，不应直接暴露公网；生产化需替换协议并加 mTLS/鉴权。
- 快照是全量内存状态序列化；大规模状态应使用 RocksDB 等存储引擎和流式快照。
