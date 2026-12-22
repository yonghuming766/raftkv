package raftkv;

/**
 * Synchronous outbound RPC transport. RaftNode invokes it from its RPC worker
 * pool, never while holding the node state lock.
 */
public interface RaftTransport extends AutoCloseable {
    Object send(int peerId, Object request) throws Exception;

    @Override
    default void close() {
    }
}
