package raftkv;

import java.io.Serializable;
import java.util.List;
import java.util.Map;

/** Wire messages shared by in-process and TCP transports. */
public final class Protocol {
    private Protocol() {
    }

    public record RequestVoteRequest(long term, int candidateId, long lastLogIndex, long lastLogTerm)
            implements Serializable {
    }

    public record RequestVoteReply(long term, boolean voteGranted) implements Serializable {
    }

    public record AppendEntriesRequest(long term, int leaderId, long prevLogIndex, long prevLogTerm,
                                       List<LogEntry> entries, long leaderCommit) implements Serializable {
    }

    public record AppendEntriesReply(long term, boolean success, long matchIndex, long conflictIndex)
            implements Serializable {
    }

    public record InstallSnapshotRequest(long term, int leaderId, long lastIncludedIndex,
                                         long lastIncludedTerm, Map<String, String> data)
            implements Serializable {
    }

    public record InstallSnapshotReply(long term, boolean success) implements Serializable {
    }

    public record CommandRequest(CommandType op, String key, String value) implements Serializable {
    }

    public record CommandReply(boolean ok, boolean notLeader, int leaderId, String value, String error)
            implements Serializable {
        public static CommandReply success(String value) {
            return new CommandReply(true, false, -1, value, null);
        }

        public static CommandReply failure(String error) {
            return new CommandReply(false, false, -1, null, error);
        }

        public static CommandReply notLeader(int leaderId) {
            return new CommandReply(false, true, leaderId, null, "NOT_LEADER");
        }
    }

    public record StatusRequest() implements Serializable {
    }

    public record StatusReply(int id, long term, NodeRole role, int leaderId, long commitIndex,
                              long lastApplied, long lastIndex, long snapshotIndex, int logSize)
            implements Serializable {
        public boolean isLeader() {
            return role == NodeRole.LEADER;
        }
    }
}
