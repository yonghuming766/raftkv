package raftkv;

import java.util.Arrays;
import java.util.List;
import java.util.Optional;

/** Command line client: status | get KEY | put KEY VALUE | del KEY. */
public final class Cli {
    private Cli() {
    }

    public static void main(String[] args) {
        try {
            run(args);
        } catch (Exception e) {
            System.err.println("ERROR: " + e.getMessage());
            System.exit(1);
        }
    }

    private static void run(String[] args) throws Exception {
        String peersCsv = System.getenv("RAFTKV_PEERS");
        List<String> rest = new java.util.ArrayList<>();
        for (int i = 0; i < args.length; i++) {
            if ("--peers".equals(args[i]) && i + 1 < args.length) {
                peersCsv = args[++i];
            } else {
                rest.add(args[i]);
            }
        }
        if (peersCsv == null || peersCsv.isBlank() || rest.isEmpty()) {
            usage();
            System.exit(2);
        }
        List<TcpTransport.Endpoint> endpoints = TcpTransport.parsePeers(peersCsv);
        try (RaftClient client = new RaftClient(endpoints)) {
            String command = rest.get(0).toLowerCase();
            switch (command) {
                case "status" -> {
                    List<Protocol.StatusReply> statuses = client.reachableStatuses();
                    if (statuses.isEmpty()) {
                        throw new IllegalStateException("No reachable node");
                    }
                    for (Protocol.StatusReply s : statuses) {
                        System.out.printf("node=%d role=%s term=%d leader=%d commit=%d applied=%d lastIndex=%d snapshot=%d logSize=%d%n",
                                s.id(), s.role(), s.term(), s.leaderId(), s.commitIndex(),
                                s.lastApplied(), s.lastIndex(), s.snapshotIndex(), s.logSize());
                    }
                }
                case "get" -> {
                    requireArgs(rest, 2, "get KEY");
                    Protocol.CommandReply reply = client.execute(
                            new Protocol.CommandRequest(CommandType.GET, rest.get(1), null));
                    if (!reply.ok()) {
                        fail(reply);
                    }
                    System.out.println(reply.value() == null ? "(nil)" : reply.value());
                }
                case "put" -> {
                    requireArgs(rest, 3, "put KEY VALUE");
                    Protocol.CommandReply reply = client.execute(
                            new Protocol.CommandRequest(CommandType.PUT, rest.get(1), rest.get(2)));
                    if (!reply.ok()) {
                        fail(reply);
                    }
                    System.out.println("OK");
                }
                case "del", "delete" -> {
                    requireArgs(rest, 2, "del KEY");
                    Protocol.CommandReply reply = client.execute(
                            new Protocol.CommandRequest(CommandType.DELETE, rest.get(1), null));
                    if (!reply.ok()) {
                        fail(reply);
                    }
                    System.out.println("OK");
                }
                default -> {
                    usage();
                    System.exit(2);
                }
            }
        }
    }

    private static void fail(Protocol.CommandReply reply) {
        System.err.println("ERROR: " + reply.error()
                + (reply.leaderId() >= 0 ? " leaderId=" + reply.leaderId() : ""));
        System.exit(1);
    }

    private static void requireArgs(List<String> args, int count, String usage) {
        if (args.size() != count) {
            throw new IllegalArgumentException("Usage: " + usage);
        }
    }

    private static void usage() {
        System.err.println("Usage: kvctl [--peers host:port,host:port,...] status | get KEY | put KEY VALUE | del KEY");
        System.err.println("       (or set RAFTKV_PEERS)");
    }
}
