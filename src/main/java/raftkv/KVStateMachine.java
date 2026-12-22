package raftkv;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.TreeMap;

/** Deterministic in-memory key-value state machine. */
public final class KVStateMachine {
    private final TreeMap<String, String> data = new TreeMap<>();

    /** Returns the value produced by applying this entry, or null for writes/no-op. */
    public String apply(LogEntry entry) {
        return switch (entry.op()) {
            case NOOP -> null;
            case PUT -> {
                if (entry.key() == null || entry.value() == null) {
                    throw new IllegalArgumentException("PUT requires key and value");
                }
                data.put(entry.key(), entry.value());
                yield null;
            }
            case DELETE -> {
                if (entry.key() == null) {
                    throw new IllegalArgumentException("DELETE requires key");
                }
                data.remove(entry.key());
                yield null;
            }
            case GET -> data.get(entry.key());
        };
    }

    public Map<String, String> snapshot() {
        return new LinkedHashMap<>(data);
    }

    public void restore(Map<String, String> snapshot) {
        data.clear();
        data.putAll(snapshot);
    }

    public int size() {
        return data.size();
    }
}
