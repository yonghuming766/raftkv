package raftkv;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;

/** Starts one RaftKV node. */
public final class Main {
    private Main() {
    }

    public static void main(String[] args) throws Exception {
        Map<String, String> options = parse(args);
        int id = Integer.parseInt(required(options, "--id"));
        String peersCsv = required(options, "--peers");
        Path dataDir = Path.of(required(options, "--data-dir"));
        List<TcpTransport.Endpoint> endpoints = TcpTransport.parsePeers(peersCsv);
        if (id < 0 || id >= endpoints.size()) {
            throw new IllegalArgumentException("--id must be in [0, " + (endpoints.size() - 1) + "]");
        }
        TcpTransport.Endpoint self = endpoints.get(id);
        List<Integer> peers = new ArrayList<>();
        for (TcpTransport.Endpoint endpoint : endpoints) {
            if (endpoint.id() != id) {
                peers.add(endpoint.id());
            }
        }
        Map<Integer, TcpTransport.Endpoint> outbound = new HashMap<>();
        for (TcpTransport.Endpoint endpoint : endpoints) {
            if (endpoint.id() != id) {
                outbound.put(endpoint.id(), endpoint);
            }
        }
        long electionMin = Long.parseLong(options.getOrDefault("--election-min-ms",
                String.valueOf(RaftNode.DEFAULT_ELECTION_MIN_MS)));
        long electionMax = Long.parseLong(options.getOrDefault("--election-max-ms",
                String.valueOf(RaftNode.DEFAULT_ELECTION_MAX_MS)));
        long heartbeat = Long.parseLong(options.getOrDefault("--heartbeat-ms",
                String.valueOf(RaftNode.DEFAULT_HEARTBEAT_MS)));
        int snapshotThreshold = Integer.parseInt(options.getOrDefault("--snapshot-threshold",
                String.valueOf(RaftNode.DEFAULT_SNAPSHOT_THRESHOLD)));
        RaftTransport transport = new TcpTransport(outbound);
        RaftNode node = new RaftNode(id, peers, transport, dataDir, electionMin, electionMax,
                heartbeat, RaftNode.DEFAULT_TICK_MS, snapshotThreshold,
                RaftNode.DEFAULT_REQUEST_TIMEOUT_MS);
        RpcServer server = new RpcServer(node, self.port());
        server.start();
        node.start();
        System.out.printf("RAFTKV node=%d listening=%s dataDir=%s%n", id, self.address(), dataDir);
        System.out.flush();

        CountDownLatch stopped = new CountDownLatch(1);
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            try {
                server.close();
            } finally {
                node.close();
                stopped.countDown();
            }
        }, "raft-" + id + "-shutdown"));
        stopped.await();
    }

    static Map<String, String> parse(String[] args) {
        Map<String, String> options = new HashMap<>();
        for (int i = 0; i < args.length; i++) {
            if (!args[i].startsWith("--") || i + 1 >= args.length) {
                throw new IllegalArgumentException("Expected --key value, got: " + args[i]);
            }
            options.put(args[i], args[++i]);
        }
        return options;
    }

    static String required(Map<String, String> options, String name) {
        String value = options.get(name);
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException("Missing required option " + name);
        }
        return value;
    }
}
