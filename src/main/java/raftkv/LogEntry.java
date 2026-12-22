package raftkv;

import java.io.Serializable;

/**
 * One replicated log entry. Indices are contiguous and start at 1; index 0 is
 * a sentinel. The sentinel after snapshot compaction carries the snapshot index.
 */
public record LogEntry(long index, long term, CommandType op, String key, String value)
        implements Serializable {
    public static LogEntry noop(long index, long term) {
        return new LogEntry(index, term, CommandType.NOOP, null, null);
    }
}
