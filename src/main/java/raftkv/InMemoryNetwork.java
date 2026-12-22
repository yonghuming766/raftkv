package raftkv;

import java.io.IOException;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

/**
 * In-process transport used by deterministic integration tests. It can cut
 * links in either direction to simulate a network partition or a dead node.
 */
public final class InMemoryNetwork {
    private final Map<Integer, RaftNode> nodes = new ConcurrentHashMap<>();
    private final Set<Long> blocked = ConcurrentHashMap.newKeySet();

    public void register(RaftNode node) {
        nodes.put(node.id(), node);
    }

    public void remove(int id) {
        nodes.remove(id);
    }

    public void block(int from, int to) {
        blocked.add(link(from, to));
        blocked.add(link(to, from));
    }

    public void blockOneWay(int from, int to) {
        blocked.add(link(from, to));
    }

    public void heal() {
        blocked.clear();
    }

    public void isolate(int id) {
        for (int other : List.copyOf(nodes.keySet())) {
            if (other != id) {
                block(id, other);
            }
        }
    }

    private static long link(int from, int to) {
        return ((long) from << 32) | (to & 0xffffffffL);
    }

    public RaftTransport endpointFor(int from) {
        return new RaftTransport() {
            @Override
            public Object send(int peerId, Object request) throws Exception {
                if (blocked.contains(link(from, peerId)) || blocked.contains(link(peerId, from))) {
                    throw new IOException("link " + from + "->" + peerId + " is partitioned");
                }
                RaftNode target = nodes.get(peerId);
                if (target == null) {
                    throw new IOException("node " + peerId + " is unavailable");
                }
                return target.handleMessage(request);
            }
        };
    }
}
