package raftkv.tools;

import raftkv.Protocol;
import raftkv.RaftClient;
import raftkv.TcpTransport;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

/** Reproducible end-to-end TCP load runner against a running cluster. */
public final class LoadRunner {
    private LoadRunner() {
    }

    public static void main(String[] args) throws Exception {
        Map<String, String> opts = parse(args);
        String peersCsv = opts.get("--peers");
        if (peersCsv == null) {
            throw new IllegalArgumentException("--peers is required");
        }
        int ops = Integer.parseInt(opts.getOrDefault("--ops", "200"));
        int concurrency = Integer.parseInt(opts.getOrDefault("--concurrency", "4"));
        int valueBytes = Integer.parseInt(opts.getOrDefault("--value-bytes", "64"));
        String output = opts.get("--output");
        List<TcpTransport.Endpoint> endpoints = TcpTransport.parsePeers(peersCsv);
        String runId = Long.toString(System.currentTimeMillis(), 36);
        String value = "v".repeat(Math.max(1, valueBytes));

        try (RaftClient client = new RaftClient(endpoints)) {
            // Wait for a leader before timing.
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(15);
            while (client.findLeader().isEmpty()) {
                if (System.nanoTime() > deadline) {
                    throw new IllegalStateException("No leader within 15s");
                }
                Thread.sleep(100);
            }
            ConcurrentLinkedQueue<Long> latencies = new ConcurrentLinkedQueue<>();
            AtomicInteger next = new AtomicInteger();
            AtomicInteger successes = new AtomicInteger();
            AtomicInteger errors = new AtomicInteger();
            CountDownLatch ready = new CountDownLatch(concurrency);
            CountDownLatch start = new CountDownLatch(1);
            CountDownLatch done = new CountDownLatch(concurrency);
            ExecutorService pool = Executors.newFixedThreadPool(concurrency);
            for (int t = 0; t < concurrency; t++) {
                pool.submit(() -> {
                    ready.countDown();
                    try {
                        start.await();
                        while (true) {
                            int i = next.getAndIncrement();
                            if (i >= ops) {
                                break;
                            }
                            String key = "bench-" + runId + "-" + i;
                            long begin = System.nanoTime();
                            try {
                                Protocol.CommandReply reply = client.execute(
                                        new Protocol.CommandRequest(raftkv.CommandType.PUT, key, value));
                                if (reply.ok()) {
                                    successes.incrementAndGet();
                                } else {
                                    errors.incrementAndGet();
                                }
                            } catch (Exception e) {
                                errors.incrementAndGet();
                            }
                            latencies.add(System.nanoTime() - begin);
                        }
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    } finally {
                        done.countDown();
                    }
                });
            }
            ready.await();
            long windowStart = System.nanoTime();
            start.countDown();
            done.await();
            long windowNanos = System.nanoTime() - windowStart;
            pool.shutdownNow();

            int verified = 0;
            for (int i = 0; i < ops; i++) {
                String key = "bench-" + runId + "-" + i;
                Protocol.CommandReply reply = client.execute(
                        new Protocol.CommandRequest(raftkv.CommandType.GET, key, null));
                if (reply.ok() && value.equals(reply.value())) {
                    verified++;
                }
            }
            List<Long> sorted = new ArrayList<>(latencies);
            Collections.sort(sorted);
            double seconds = windowNanos / 1_000_000_000.0;
            double opsPerSec = successes.get() / seconds;
            List<Protocol.StatusReply> statuses = client.reachableStatuses();
            for (int attempt = 0; attempt < 10 && statuses.size() < endpoints.size(); attempt++) {
                Thread.sleep(120);
                statuses = client.reachableStatuses();
            }
            int leaderId = client.knownLeaderId();
            String json = "{\n"
                    + "  \"timestamp\": \"" + Instant.now() + "\",\n"
                    + "  \"operation\": \"PUT\",\n"
                    + "  \"peers\": " + endpoints.size() + ",\n"
                    + "  \"ops_requested\": " + ops + ",\n"
                    + "  \"concurrency\": " + concurrency + ",\n"
                    + "  \"value_bytes\": " + valueBytes + ",\n"
                    + "  \"successes\": " + successes.get() + ",\n"
                    + "  \"errors\": " + errors.get() + ",\n"
                    + "  \"verified_gets\": " + verified + ",\n"
                    + "  \"elapsed_seconds\": " + String.format(Locale.ROOT, "%.4f", seconds) + ",\n"
                    + "  \"throughput_ops_per_sec\": " + String.format(Locale.ROOT, "%.2f", opsPerSec) + ",\n"
                    + "  \"latency_ms\": " + latencyJson(sorted) + ",\n"
                    + "  \"java_version\": \"" + System.getProperty("java.version") + "\",\n"
                    + "  \"os\": \"" + System.getProperty("os.name") + " " + System.getProperty("os.version") + "\",\n"
                    + "  \"available_processors\": " + Runtime.getRuntime().availableProcessors() + ",\n"
                    + "  \"leader_id\": " + leaderId + ",\n"
                    + "  \"reachable_nodes\": " + statuses.size() + "\n"
                    + "}";
            System.out.println(json);
            if (output != null) {
                Path out = Path.of(output);
                if (out.getParent() != null) {
                    Files.createDirectories(out.getParent());
                }
                Files.writeString(out, json + "\n", StandardCharsets.UTF_8);
            }
            if (successes.get() != ops || errors.get() != 0 || verified != ops) {
                System.exit(1);
            }
        }
    }

    private static String latencyJson(List<Long> sorted) {
        return String.format(Locale.ROOT,
                "{\"p50\": %.3f, \"p95\": %.3f, \"p99\": %.3f, \"max\": %.3f}",
                percentile(sorted, 50), percentile(sorted, 95), percentile(sorted, 99),
                sorted.isEmpty() ? 0.0 : sorted.get(sorted.size() - 1) / 1_000_000.0);
    }

    private static double percentile(List<Long> sorted, double p) {
        if (sorted.isEmpty()) {
            return 0.0;
        }
        int rank = (int) Math.ceil(p / 100.0 * sorted.size());
        return sorted.get(Math.max(0, rank - 1)) / 1_000_000.0;
    }

    private static Map<String, String> parse(String[] args) {
        Map<String, String> map = new HashMap<>();
        for (int i = 0; i < args.length; i++) {
            if (!args[i].startsWith("--") || i + 1 >= args.length) {
                throw new IllegalArgumentException("Expected --key value, got: " + args[i]);
            }
            map.put(args[i], args[++i]);
        }
        return map;
    }
}
