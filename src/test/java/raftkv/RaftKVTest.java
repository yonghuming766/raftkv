package raftkv;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;
import java.util.stream.Stream;

/**
 * Dependency-free integration test harness. Run with scripts/test.ps1.
 * Tests use real election timers and an in-memory Raft RPC network; the
 * separate ClusterChaosTest exercises real JVM processes over TCP.
 */
public final class RaftKVTest {
    private static int passed = 0;
    private static final List<String> failures = new ArrayList<>();
    private static final long ELECTION_MIN = 200;
    private static final long ELECTION_MAX = 360;
    private static final long HEARTBEAT = 40;
    private static final long TICK = 5;
    private static final long OP_TIMEOUT_MS = 4_000;

    public static void main(String[] args) throws Exception {
        run("single_node_crud", RaftKVTest::singleNodeCrud);
        run("three_node_replication_and_leader_failover", RaftKVTest::threeNodeReplicationAndFailover);
        run("leader_partition_safety_and_heal", RaftKVTest::leaderPartitionSafetyAndHeal);
        run("lagging_follower_catches_up_via_install_snapshot", RaftKVTest::laggingFollowerInstallsSnapshot);
        run("snapshot_crash_recovery", RaftKVTest::snapshotCrashRecovery);
        run("wal_partial_tail_repair", RaftKVTest::walPartialTailRepair);
        System.out.println("----------------------------------------");
        System.out.printf("Tests run: %d, Passed: %d, Failed: %d%n", passed + failures.size(), passed, failures.size());
        if (!failures.isEmpty()) {
            for (String failure : failures) {
                System.out.println("FAILED: " + failure);
            }
            System.exit(1);
        }
    }

    @FunctionalInterface
    interface TestBody {
        void run() throws Exception;
    }

    private static void run(String name, TestBody body) {
        long start = System.nanoTime();
        try {
            body.run();
            passed++;
            System.out.printf("[PASS] %s (%.1fs)%n", name, (System.nanoTime() - start) / 1e9);
        } catch (Throwable t) {
            failures.add(name + ": " + t);
            System.out.println("[FAIL] " + name + ": " + t);
            t.printStackTrace(System.out);
        }
    }

    private static final class Cluster implements AutoCloseable {
        final InMemoryNetwork network = new InMemoryNetwork();
        final List<RaftNode> nodes = new ArrayList<>();
        final Path dir;

        Cluster(Path dir) {
            this.dir = dir;
        }

        @Override
        public void close() throws IOException {
            for (RaftNode node : nodes) {
                node.close();
            }
            deleteTree(dir);
        }
    }

    private static Cluster startCluster(int n, int snapshotThreshold) throws Exception {
        Path dir = Files.createTempDirectory("raftkv-test-");
        Cluster cluster = new Cluster(dir);
        for (int id = 0; id < n; id++) {
            List<Integer> peers = new ArrayList<>();
            for (int other = 0; other < n; other++) {
                if (other != id) {
                    peers.add(other);
                }
            }
            RaftNode node = new RaftNode(id, peers, cluster.network.endpointFor(id), dir.resolve("node-" + id),
                    ELECTION_MIN, ELECTION_MAX, HEARTBEAT, TICK, snapshotThreshold, OP_TIMEOUT_MS);
            cluster.nodes.add(node);
        }
        for (RaftNode node : cluster.nodes) {
            cluster.network.register(node);
        }
        for (RaftNode node : cluster.nodes) {
            node.start();
        }
        return cluster;
    }

    private static RaftNode awaitLeader(Cluster cluster, int excludeId, long timeoutMs) throws Exception {
        long deadline = System.currentTimeMillis() + timeoutMs;
        while (System.currentTimeMillis() < deadline) {
            RaftNode best = null;
            long bestTerm = -1;
            for (RaftNode node : cluster.nodes) {
                Protocol.StatusReply s = node.status();
                if (s.isLeader() && node.id() != excludeId && s.term() > bestTerm) {
                    best = node;
                    bestTerm = s.term();
                }
            }
            if (best != null) {
                return best;
            }
            Thread.sleep(20);
        }
        throw new AssertionError("No leader elected within " + timeoutMs + "ms; statuses=" + statuses(cluster));
    }

    private static String statuses(Cluster cluster) {
        StringBuilder sb = new StringBuilder();
        for (RaftNode node : cluster.nodes) {
            sb.append(node.status()).append("; ");
        }
        return sb.toString();
    }

    private static Protocol.CommandReply putOnLeader(Cluster cluster, String key, String value, int excludeId)
            throws Exception {
        long deadline = System.currentTimeMillis() + 6_000;
        while (System.currentTimeMillis() < deadline) {
            RaftNode leader = awaitLeader(cluster, excludeId, 5_000);
            Protocol.CommandReply reply = leader.submit(
                    new Protocol.CommandRequest(CommandType.PUT, key, value))
                    .get(OP_TIMEOUT_MS, TimeUnit.MILLISECONDS);
            if (reply.ok()) {
                return reply;
            }
            if (!reply.notLeader()) {
                throw new AssertionError("PUT failed: " + reply);
            }
            Thread.sleep(25);
        }
        throw new AssertionError("PUT did not reach a leader: " + key);
    }

    private static Protocol.CommandReply command(Cluster cluster, Protocol.CommandRequest request, int excludeId)
            throws Exception {
        long deadline = System.currentTimeMillis() + 6000;
        while (System.currentTimeMillis() < deadline) {
            RaftNode leader = awaitLeader(cluster, excludeId, 5000);
            Protocol.CommandReply reply = leader.submit(request).get(OP_TIMEOUT_MS, TimeUnit.MILLISECONDS);
            if (reply.ok()) {
                return reply;
            }
            if (!reply.notLeader()) {
                return reply;
            }
            Thread.sleep(25);
        }
        throw new AssertionError("Command did not complete: " + request);
    }

    private static void await(String message, long timeoutMs, BooleanSupplier condition) throws Exception {
        long deadline = System.currentTimeMillis() + timeoutMs;
        while (System.currentTimeMillis() < deadline) {
            if (condition.getAsBoolean()) {
                return;
            }
            Thread.sleep(20);
        }
        throw new AssertionError("Timed out: " + message);
    }

    private static void assertEquals(Object expected, Object actual, String message) {
        if (expected == null ? actual != null : !expected.equals(actual)) {
            throw new AssertionError(message + " expected=" + expected + " actual=" + actual);
        }
    }

    private static void assertTrue(boolean value, String message) {
        if (!value) {
            throw new AssertionError(message);
        }
    }

    private static void singleNodeCrud() throws Exception {
        try (Cluster cluster = startCluster(1, 50)) {
            RaftNode leader = awaitLeader(cluster, -1, 3_000);
            Protocol.CommandReply put = leader.submit(
                    new Protocol.CommandRequest(CommandType.PUT, "alpha", "one"))
                    .get(OP_TIMEOUT_MS, TimeUnit.MILLISECONDS);
            assertTrue(put.ok(), "PUT should succeed on single-node leader");
            Protocol.CommandReply get = leader.submit(
                    new Protocol.CommandRequest(CommandType.GET, "alpha", null))
                    .get(OP_TIMEOUT_MS, TimeUnit.MILLISECONDS);
            assertEquals("one", get.value(), "GET should observe committed PUT");
            leader.submit(new Protocol.CommandRequest(CommandType.DELETE, "alpha", null))
                    .get(OP_TIMEOUT_MS, TimeUnit.MILLISECONDS);
            Protocol.CommandReply missing = leader.submit(
                    new Protocol.CommandRequest(CommandType.GET, "alpha", null))
                    .get(OP_TIMEOUT_MS, TimeUnit.MILLISECONDS);
            assertEquals(null, missing.value(), "GET after DELETE should be nil");
            Protocol.CommandReply invalid = leader.submit(
                    new Protocol.CommandRequest(CommandType.PUT, " ", "x")).join();
            assertTrue(!invalid.ok() && "INVALID_COMMAND".equals(invalid.error()), "invalid command must be rejected");
        }
    }

    private static void threeNodeReplicationAndFailover() throws Exception {
        try (Cluster cluster = startCluster(3, 100)) {
            RaftNode leader = awaitLeader(cluster, -1, 5_000);
            int oldLeader = leader.id();
            Protocol.CommandReply put = leader.submit(
                    new Protocol.CommandRequest(CommandType.PUT, "k1", "v1"))
                    .get(OP_TIMEOUT_MS, TimeUnit.MILLISECONDS);
            assertTrue(put.ok(), "PUT k1 should commit");
            await("all three nodes apply k1", 3_000,
                    () -> cluster.nodes.stream().allMatch(n -> "v1".equals(n.debugState().get("k1"))));
            await("one leader in current term", 2_000,
                    () -> cluster.nodes.stream().filter(n -> n.status().isLeader()).count() == 1);

            cluster.network.remove(oldLeader);
            cluster.nodes.get(oldLeader).close();
            RaftNode next = awaitLeader(cluster, oldLeader, 5_000);
            assertTrue(next.id() != oldLeader, "a different node must become leader");
            Protocol.CommandReply put2 = next.submit(
                    new Protocol.CommandRequest(CommandType.PUT, "k2", "v2"))
                    .get(OP_TIMEOUT_MS, TimeUnit.MILLISECONDS);
            assertTrue(put2.ok(), "PUT k2 should commit after failover");
            Protocol.CommandReply get1 = command(cluster,
                    new Protocol.CommandRequest(CommandType.GET, "k1", null), oldLeader);
            assertEquals("v1", get1.value(), "committed k1 must survive leader failover");
            Protocol.CommandReply get2 = next.submit(
                    new Protocol.CommandRequest(CommandType.GET, "k2", null))
                    .get(OP_TIMEOUT_MS, TimeUnit.MILLISECONDS);
            assertEquals("v2", get2.value(), "new leader must read k2 after failover");
        }
    }

    private static void leaderPartitionSafetyAndHeal() throws Exception {
        try (Cluster cluster = startCluster(3, 100)) {
            RaftNode oldLeader = awaitLeader(cluster, -1, 5_000);
            int oldId = oldLeader.id();
            oldLeader.submit(new Protocol.CommandRequest(CommandType.PUT, "committed", "yes"))
                    .get(OP_TIMEOUT_MS, TimeUnit.MILLISECONDS);
            await("committed key replicated before partition", 3_000,
                    () -> cluster.nodes.stream().allMatch(n -> "yes".equals(n.debugState().get("committed"))));

            cluster.network.isolate(oldId);
            // This write only reaches the isolated old leader's log. It is never committed.
            oldLeader.submit(new Protocol.CommandRequest(CommandType.PUT, "stale-uncommitted", "old"))
                    .whenComplete((r, e) -> { });
            RaftNode newLeader = awaitLeader(cluster, oldId, 5_000);
            assertTrue(newLeader.id() != oldId, "majority side must elect a new leader");
            Protocol.CommandReply newPut = newLeader.submit(
                    new Protocol.CommandRequest(CommandType.PUT, "after-partition", "new"))
                    .get(OP_TIMEOUT_MS, TimeUnit.MILLISECONDS);
            assertTrue(newPut.ok(), "new leader should commit writes");
            await("majority side applies new key", 3_000,
                    () -> "new".equals(newLeader.debugState().get("after-partition")));

            cluster.network.heal();
            await("partitioned old leader rejoins and converges", 5_000,
                    () -> {
                        Map<String, String> expected = newLeader.debugState();
                        return "yes".equals(expected.get("committed"))
                                && expected.get("stale-uncommitted") == null
                                && cluster.nodes.stream().allMatch(n -> n.debugState().equals(expected));
                    });
            for (RaftNode node : cluster.nodes) {
                assertEquals(null, node.debugState().get("stale-uncommitted"),
                        "uncommitted old-leader write must not survive convergence on node " + node.id());
                assertEquals("new", node.debugState().get("after-partition"),
                        "majority write must be present on node " + node.id());
            }
        }
    }

    private static void snapshotCrashRecovery() throws Exception {
        Path dir = Files.createTempDirectory("raftkv-snapshot-test-");
        RaftNode first = null;
        RaftNode second = null;
        try {
            InMemoryNetwork net1 = new InMemoryNetwork();
            first = new RaftNode(0, List.of(), net1.endpointFor(0), dir,
                    ELECTION_MIN, ELECTION_MAX, HEARTBEAT, TICK, 5, OP_TIMEOUT_MS);
            final RaftNode node1 = first;
            net1.register(node1);
            node1.start();
            await("single node leader", 3_000, () -> node1.status().isLeader());
            for (int i = 0; i < 23; i++) {
                Protocol.CommandReply reply = first.submit(new Protocol.CommandRequest(
                        CommandType.PUT, "key-" + i, "value-" + i)).get(OP_TIMEOUT_MS, TimeUnit.MILLISECONDS);
                assertTrue(reply.ok(), "PUT key-" + i + " should succeed");
            }
            Protocol.StatusReply before = first.status();
            assertTrue(before.snapshotIndex() > 0, "snapshot should have been taken automatically");
            first.close();
            first = null;
            Thread.sleep(100);

            InMemoryNetwork net2 = new InMemoryNetwork();
            second = new RaftNode(0, List.of(), net2.endpointFor(0), dir,
                    ELECTION_MIN, ELECTION_MAX, HEARTBEAT, TICK, 5, OP_TIMEOUT_MS);
            final RaftNode node2 = second;
            net2.register(node2);
            node2.start();
            await("recovered node leader", 3_000, () -> node2.status().isLeader());
            for (int i = 0; i < 23; i++) {
                Protocol.CommandReply reply = second.submit(new Protocol.CommandRequest(
                        CommandType.GET, "key-" + i, null)).get(OP_TIMEOUT_MS, TimeUnit.MILLISECONDS);
                assertEquals("value-" + i, reply.value(), "recovered value key-" + i);
            }
            assertTrue(second.status().lastApplied() >= before.lastApplied(),
                    "recovered state should include all applied entries");
        } finally {
            if (first != null) {
                first.close();
            }
            if (second != null) {
                second.close();
            }
            deleteTree(dir);
        }
    }

    private static void laggingFollowerInstallsSnapshot() throws Exception {
        try (Cluster cluster = startCluster(3, 5)) {
            RaftNode leader = awaitLeader(cluster, -1, 5_000);
            RaftNode lagging = cluster.nodes.stream().filter(n -> n.id() != leader.id()).findFirst().orElseThrow();
            cluster.network.isolate(lagging.id());
            for (int i = 0; i < 18; i++) {
                Protocol.CommandReply reply = leader.submit(
                        new Protocol.CommandRequest(CommandType.PUT, "snap-" + i, "v" + i))
                        .get(OP_TIMEOUT_MS, TimeUnit.MILLISECONDS);
                assertTrue(reply.ok(), "PUT snap-" + i + " should commit with the other follower");
            }
            Protocol.StatusReply leaderStatus = leader.status();
            assertTrue(leaderStatus.snapshotIndex() >= 15,
                    "leader should have compacted its log; snapshotIndex=" + leaderStatus.snapshotIndex());
            assertTrue(lagging.status().lastApplied() < leaderStatus.snapshotIndex(),
                    "isolated follower should be behind the leader snapshot");
            cluster.network.heal();
            await("lagging follower restores from InstallSnapshot and catches up", 7_000,
                    () -> lagging.debugState().equals(leader.debugState())
                            && lagging.status().lastApplied() >= leaderStatus.snapshotIndex());
            assertEquals("v17", lagging.debugState().get("snap-17"), "latest value should be restored on lagging follower");
        }
    }

    private static void walPartialTailRepair() throws Exception {
        Path dir = Files.createTempDirectory("raftkv-wal-test-");
        try {
            DiskStorage storage = new DiskStorage(dir);
            storage.saveMeta(7, 2);
            DiskStorage.Meta meta = storage.loadMeta();
            assertEquals(7L, meta.currentTerm(), "meta term roundtrip");
            assertEquals(2, meta.votedFor(), "meta vote roundtrip");
            List<LogEntry> entries = List.of(
                    new LogEntry(1, 1, CommandType.PUT, "a", "first"),
                    new LogEntry(2, 2, CommandType.DELETE, "a", null),
                    new LogEntry(3, 2, CommandType.NOOP, null, null));
            storage.appendLog(entries);
            // Simulate a process dying in the middle of an appended record.
            long damagedSize;
            try (FileChannel channel = FileChannel.open(dir.resolve("wal.bin"), StandardOpenOption.WRITE,
                    StandardOpenOption.APPEND)) {
                channel.write(ByteBuffer.wrap("garbage-partial-record".getBytes(StandardCharsets.UTF_8)));
                channel.force(true);
            }
            damagedSize = Files.size(dir.resolve("wal.bin"));
            assertTrue(damagedSize > 20, "WAL should contain a partial tail");
            List<LogEntry> recovered = storage.loadLog();
            assertEquals(entries, recovered, "verified WAL prefix must be preserved and torn tail ignored");
            long sizeAfter = Files.size(dir.resolve("wal.bin"));
            List<LogEntry> secondRead = storage.loadLog();
            assertEquals(entries, secondRead, "second read after tail repair");
            assertTrue(sizeAfter < damagedSize, "tail should be truncated to the last verified record");

            DiskStorage.Snapshot snapshot = new DiskStorage.Snapshot(9, 3, Map.of("k", "v", "x", "y"));
            storage.saveSnapshot(snapshot);
            DiskStorage.Snapshot loaded = storage.loadSnapshot();
            assertEquals(snapshot, loaded, "snapshot roundtrip");
        } finally {
            deleteTree(dir);
        }
    }

    private static void deleteTree(Path path) throws IOException {
        if (!Files.exists(path)) {
            return;
        }
        try (Stream<Path> walk = Files.walk(path)) {
            for (Path p : walk.sorted(Comparator.reverseOrder()).toList()) {
                Files.deleteIfExists(p);
            }
        }
    }
}
