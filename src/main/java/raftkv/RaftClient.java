package raftkv;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ThreadLocalRandom;

/** Small smart client used by the CLI, benchmark, and chaos test. */
public final class RaftClient implements AutoCloseable {
    private final List<TcpTransport.Endpoint> endpoints;
    private final TcpTransport transport;
    private final Map<Integer, TcpTransport.Endpoint> byId;
    private volatile TcpTransport.Endpoint leader;
    private volatile int knownLeaderId = -1;

    public RaftClient(List<TcpTransport.Endpoint> endpoints) {
        this.endpoints = List.copyOf(endpoints);
        this.byId = TcpTransport.byId(endpoints);
        this.transport = new TcpTransport(byId, 500, 1_500);
    }

    public Optional<TcpTransport.Endpoint> findLeader() {
        TcpTransport.Endpoint best = null;
        long bestTerm = -1;
        for (TcpTransport.Endpoint endpoint : endpoints) {
            try {
                Object reply = transport.send(endpoint.id(), new Protocol.StatusRequest());
                if (reply instanceof Protocol.StatusReply status && status.isLeader()
                        && status.term() > bestTerm) {
                    best = endpoint;
                    bestTerm = status.term();
                    knownLeaderId = endpoint.id();
                }
            } catch (Exception ignored) {
                // Node may be down; ask the others.
            }
        }
        leader = best;
        return Optional.ofNullable(best);
    }

    public List<Protocol.StatusReply> reachableStatuses() {
        List<Protocol.StatusReply> result = new ArrayList<>();
        for (TcpTransport.Endpoint endpoint : endpoints) {
            try {
                Object reply = transport.send(endpoint.id(), new Protocol.StatusRequest());
                if (reply instanceof Protocol.StatusReply status) {
                    result.add(status);
                    if (status.isLeader()) {
                        leader = endpoint;
                        knownLeaderId = endpoint.id();
                    }
                }
            } catch (Exception ignored) {
            }
        }
        return result;
    }

    public Protocol.CommandReply execute(Protocol.CommandRequest request) throws IOException {
        Exception last = null;
        for (int attempt = 0; attempt < 6; attempt++) {
            TcpTransport.Endpoint target = leader;
            if (target == null && knownLeaderId >= 0) {
                target = byId.get(knownLeaderId);
            }
            if (target == null) {
                target = findLeader().orElse(null);
            }
            if (target == null) {
                sleepBriefly(attempt, last);
                continue;
            }
            try {
                Object reply = transport.send(target.id(), request);
                if (reply instanceof Protocol.CommandReply commandReply) {
                    if (commandReply.notLeader()) {
                        leader = null;
                        if (commandReply.leaderId() >= 0) {
                            knownLeaderId = commandReply.leaderId();
                            leader = byId.get(knownLeaderId);
                        } else {
                            knownLeaderId = -1;
                        }
                        continue;
                    }
                    return commandReply;
                }
                last = new IOException("Unexpected reply: " + reply);
            } catch (Exception e) {
                last = e;
                leader = null;
            }
            sleepBriefly(attempt, last);
        }
        if (last instanceof IOException ioe) {
            throw ioe;
        }
        throw new IOException("No leader available" + (last == null ? "" : ": " + last.getMessage()), last);
    }

    private static void sleepBriefly(int attempt, Exception last) throws IOException {
        try {
            Thread.sleep(Math.min(40, 8L + attempt * 4L + ThreadLocalRandom.current().nextInt(8)));
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IOException("Interrupted while waiting for leader", e);
        }
    }

    public List<TcpTransport.Endpoint> endpoints() {
        return endpoints;
    }

    public Protocol.StatusReply status(TcpTransport.Endpoint endpoint) throws Exception {
        Object reply = transport.send(endpoint.id(), new Protocol.StatusRequest());
        return (Protocol.StatusReply) reply;
    }

    public int knownLeaderId() {
        return knownLeaderId;
    }

    @Override
    public void close() {
        transport.close();
    }
}
