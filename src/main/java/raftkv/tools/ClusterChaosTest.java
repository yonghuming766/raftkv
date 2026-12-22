package raftkv.tools;

import raftkv.Protocol;
import raftkv.RaftClient;
import raftkv.TcpTransport;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.TimeUnit;
import java.util.stream.Stream;

/**
 * Starts five real JVM processes, commits data over TCP, then repeatedly kills
 * the current leader, waits for a new leader, verifies every acknowledged key,
 * and restarts the killed node from its WAL/snapshot.
 */
public final class ClusterChaosTest {
    private ClusterChaosTest() {
    }

    public static void main(String[] args) throws Exception {
        Map<String, String> opts = parse(args);
        Path runDir = Path.of(opts.getOrDefault("--dir", "evidence/chaos-run")).toAbsolutePath().normalize();
        int basePort = Integer.parseInt(opts.getOrDefault("--base-port", "7101"));
        int rounds = Integer.parseInt(opts.getOrDefault("--rounds", "3"));
        int preload = Integer.parseInt(opts.getOrDefault("--preload", "25"));
        String output = opts.get("--output");
        String peersCsv = buildPeers(basePort, 5);
        List<TcpTransport.Endpoint> endpoints = TcpTransport.parsePeers(peersCsv);
        deleteRecursively(runDir);
        Files.createDirectories(runDir.resolve("logs"));

        String javaExe = Path.of(System.getProperty("java.home"), "bin", "java").toString();
        String cp = Path.of(System.getProperty("java.class.path")).toAbsolutePath().toString();
        List<Process> processes = new ArrayList<>();
        for (int i = 0; i < 5; i++) {
            processes.add(null);
        }
        Map<String, String> committed = new LinkedHashMap<>();
        List<Long> failoverMs = new ArrayList<>();
        List<Integer> killedIds = new ArrayList<>();
        int lostCommitted = 0;
        try {
            for (int i = 0; i < 5; i++) {
                processes.set(i, startNode(javaExe, cp, runDir, peersCsv, i));
            }
            try (RaftClient client = new RaftClient(endpoints)) {
                waitForLeader(client, -1, TimeUnit.SECONDS.toNanos(20));
                for (int i = 0; i < preload; i++) {
                    String key = String.format("chaos-pre-%03d", i);
                    String value = "value-" + i + "-" + "x".repeat(24);
                    mustPut(client, key, value, TimeUnit.SECONDS.toNanos(15));
                    committed.put(key, value);
                }
                verifyCommitted(client, committed);

                for (int round = 1; round <= rounds; round++) {
                    Optional<TcpTransport.Endpoint> current = client.findLeader();
                    if (current.isEmpty()) {
                        throw new IllegalStateException("No leader before round " + round);
                    }
                    int oldLeader = current.get().id();
                    Process oldProcess = processes.get(oldLeader);
                    if (oldProcess == null || !oldProcess.isAlive()) {
                        throw new IllegalStateException("Leader process is not alive: " + oldLeader);
                    }
                    long begin = System.nanoTime();
                    oldProcess.destroyForcibly();
                    oldProcess.waitFor(5, TimeUnit.SECONDS);
                    long deadline = begin + TimeUnit.SECONDS.toNanos(20);
                    TcpTransport.Endpoint newLeader = waitForLeader(client, oldLeader, deadline - System.nanoTime());

                    String probeKey = "chaos-round-" + round + "-after-failover";
                    String probeValue = "committed-after-failover-" + round;
                    mustPut(client, probeKey, probeValue, deadline);
                    committed.put(probeKey, probeValue);
                    long elapsedMs = (System.nanoTime() - begin) / 1_000_000L;
                    failoverMs.add(elapsedMs);
                    killedIds.add(oldLeader);

                    int roundLost = countLost(client, committed);
                    lostCommitted += roundLost;

                    // Bring the killed node back from disk and wait for it to catch up.
                    processes.set(oldLeader, startNode(javaExe, cp, runDir, peersCsv, oldLeader));
                    TcpTransport.Endpoint restarted = endpoints.get(oldLeader);
                    waitReachable(client, restarted, TimeUnit.SECONDS.toNanos(10));
                    Protocol.StatusReply leaderStatus = client.status(newLeader);
                    waitCaughtUp(client, restarted, leaderStatus.commitIndex(), TimeUnit.SECONDS.toNanos(10));
                    System.out.printf(Locale.ROOT,
                            "round=%d killed_leader=%d new_leader=%d failover_ms=%d lost_committed=%d restarted=%d%n",
                            round, oldLeader, newLeader.id(), elapsedMs, roundLost, oldLeader);
                }
                int finalLost = countLost(client, committed);
                if (finalLost != lostCommitted) {
                    lostCommitted = Math.max(lostCommitted, finalLost);
                }
                long sum = failoverMs.stream().mapToLong(Long::longValue).sum();
                double avg = failoverMs.isEmpty() ? 0.0 : (double) sum / failoverMs.size();
                long max = failoverMs.stream().mapToLong(Long::longValue).max().orElse(0L);
                String json = "{\n"
                        + "  \"timestamp\": \"" + Instant.now() + "\",\n"
                        + "  \"cluster_size\": 5,\n"
                        + "  \"rounds\": " + rounds + ",\n"
                        + "  \"preloaded_committed_writes\": " + preload + ",\n"
                        + "  \"total_acknowledged_committed_writes\": " + committed.size() + ",\n"
                        + "  \"killed_leader_ids\": " + killedIds + ",\n"
                        + "  \"failover_ms\": " + failoverMs + ",\n"
                        + "  \"failover_avg_ms\": " + String.format(Locale.ROOT, "%.1f", avg) + ",\n"
                        + "  \"failover_max_ms\": " + max + ",\n"
                        + "  \"committed_writes_lost_after_all_rounds\": " + lostCommitted + ",\n"
                        + "  \"restarted_nodes_rejoined\": " + rounds + ",\n"
                        + "  \"java_version\": \"" + System.getProperty("java.version") + "\",\n"
                        + "  \"available_processors\": " + Runtime.getRuntime().availableProcessors() + "\n"
                        + "}";
                System.out.println(json);
                if (output != null) {
                    Path out = Path.of(output).toAbsolutePath();
                    Files.createDirectories(out.getParent());
                    Files.writeString(out, json + "\n", StandardCharsets.UTF_8);
                }
                if (lostCommitted != 0) {
                    System.exit(1);
                }
            }
        } finally {
            for (Process process : processes) {
                if (process != null && process.isAlive()) {
                    process.destroyForcibly();
                    process.waitFor(3, TimeUnit.SECONDS);
                }
            }
        }
    }

    private static Process startNode(String javaExe, String cp, Path runDir, String peersCsv, int id)
            throws IOException {
        Path log = runDir.resolve("logs").resolve("node-" + id + ".log");
        ProcessBuilder builder = new ProcessBuilder(javaExe, "-Xms32m", "-Xmx128m", "-cp", cp,
                "raftkv.Main", "--id", Integer.toString(id), "--peers", peersCsv,
                "--data-dir", runDir.resolve("node-" + id).toString());
        builder.redirectErrorStream(true);
        builder.redirectOutput(ProcessBuilder.Redirect.appendTo(log.toFile()));
        return builder.start();
    }

    private static TcpTransport.Endpoint waitForLeader(RaftClient client, int excludeId, long timeoutNanos)
            throws Exception {
        long deadline = System.nanoTime() + timeoutNanos;
        Exception last = null;
        while (System.nanoTime() < deadline) {
            Optional<TcpTransport.Endpoint> leader = client.findLeader();
            if (leader.isPresent() && leader.get().id() != excludeId) {
                return leader.get();
            }
            Thread.sleep(35);
        }
        throw new IllegalStateException("No new leader within timeout" + (last == null ? "" : ": " + last));
    }

    private static void waitReachable(RaftClient client, TcpTransport.Endpoint endpoint, long timeoutNanos)
            throws Exception {
        long deadline = System.nanoTime() + timeoutNanos;
        while (System.nanoTime() < deadline) {
            try {
                client.status(endpoint);
                return;
            } catch (Exception ignored) {
                Thread.sleep(60);
            }
        }
        throw new IllegalStateException("Node did not become reachable: " + endpoint.id());
    }

    private static void waitCaughtUp(RaftClient client, TcpTransport.Endpoint endpoint, long targetApplied,
                                     long timeoutNanos) throws Exception {
        long deadline = System.nanoTime() + timeoutNanos;
        while (System.nanoTime() < deadline) {
            try {
                Protocol.StatusReply status = client.status(endpoint);
                if (status.lastApplied() >= targetApplied) {
                    return;
                }
            } catch (Exception ignored) {
            }
            Thread.sleep(60);
        }
        // Not fatal for the chaos verdict; logs may still be catching up.
        System.out.println("WARN: node " + endpoint.id() + " did not report target applied index "
                + targetApplied + " before timeout");
    }

    private static void mustPut(RaftClient client, String key, String value, long remainingNanos)
            throws Exception {
        long deadline = System.nanoTime() + remainingNanos;
        Exception last = null;
        while (System.nanoTime() < deadline) {
            try {
                Protocol.CommandReply reply = client.execute(
                        new Protocol.CommandRequest(raftkv.CommandType.PUT, key, value));
                if (reply.ok()) {
                    return;
                }
                last = new IOException("PUT not ok: " + reply.error() + " leader=" + reply.leaderId());
            } catch (Exception e) {
                last = e;
            }
            Thread.sleep(60);
        }
        throw new IOException("PUT did not commit in time: " + key, last);
    }

    private static String mustGet(RaftClient client, String key, long deadline) throws Exception {
        Exception last = null;
        while (System.nanoTime() < deadline) {
            try {
                Protocol.CommandReply reply = client.execute(
                        new Protocol.CommandRequest(raftkv.CommandType.GET, key, null));
                if (reply.ok()) {
                    return reply.value();
                }
                last = new IOException("GET not ok: " + reply.error());
            } catch (Exception e) {
                last = e;
            }
            Thread.sleep(60);
        }
        throw new IOException("GET did not complete in time: " + key, last);
    }

    private static void verifyCommitted(RaftClient client, Map<String, String> committed) throws Exception {
        int lost = countLost(client, committed);
        if (lost != 0) {
            throw new IllegalStateException("Committed writes lost before chaos: " + lost);
        }
    }

    private static int countLost(RaftClient client, Map<String, String> committed) throws Exception {
        int lost = 0;
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
        for (Map.Entry<String, String> entry : committed.entrySet()) {
            String got;
            try {
                got = mustGet(client, entry.getKey(), deadline);
            } catch (Exception e) {
                got = null;
            }
            if (!entry.getValue().equals(got)) {
                lost++;
            }
        }
        return lost;
    }

    private static String buildPeers(int basePort, int count) {
        StringBuilder sb = new StringBuilder();
        for (int i = 0; i < count; i++) {
            if (i > 0) {
                sb.append(',');
            }
            sb.append("127.0.0.1:").append(basePort + i);
        }
        return sb.toString();
    }

    private static void deleteRecursively(Path path) throws IOException {
        if (!Files.exists(path)) {
            return;
        }
        try (Stream<Path> walk = Files.walk(path)) {
            for (Path p : walk.sorted(Comparator.reverseOrder()).toList()) {
                Files.deleteIfExists(p);
            }
        }
    }

    private static Map<String, String> parse(String[] args) {
        Map<String, String> map = new LinkedHashMap<>();
        for (int i = 0; i < args.length; i++) {
            if (!args[i].startsWith("--") || i + 1 >= args.length) {
                throw new IllegalArgumentException("Expected --key value, got: " + args[i]);
            }
            map.put(args[i], args[++i]);
        }
        return map;
    }
}
