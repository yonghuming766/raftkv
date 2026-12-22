package raftkv;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * A compact, fixed-membership Raft implementation.
 *
 * <p>All mutable protocol state is guarded by {@code lock}. Outbound RPCs run
 * on worker threads and never while the state lock is held. State is persisted
 * before the corresponding RPC reply is sent (term/vote and log entries), and a
 * leader only commits entries from its current term.</p>
 */
public final class RaftNode implements AutoCloseable {
    public static final long DEFAULT_ELECTION_MIN_MS = 350;
    public static final long DEFAULT_ELECTION_MAX_MS = 650;
    public static final long DEFAULT_HEARTBEAT_MS = 70;
    public static final long DEFAULT_TICK_MS = 10;
    public static final int DEFAULT_SNAPSHOT_THRESHOLD = 200;
    public static final long DEFAULT_REQUEST_TIMEOUT_MS = 5_000;

    private final int id;
    private final List<Integer> peers;
    private final int clusterSize;
    private final int majority;
    private final RaftTransport transport;
    private final DiskStorage storage;
    private final Random random;
    private final long electionMinMs;
    private final long electionMaxMs;
    private final long heartbeatMs;
    private final long tickMs;
    private final long requestTimeoutMs;
    private final int snapshotThreshold;
    private final ScheduledExecutorService scheduler;
    private final ExecutorService rpcExecutor;
    private final Object lock = new Object();
    private final AtomicBoolean started = new AtomicBoolean(false);
    private final KVStateMachine stateMachine = new KVStateMachine();

    private volatile boolean running = false;
    private NodeRole role = NodeRole.FOLLOWER;
    private long currentTerm;
    private int votedFor = -1;
    private int leaderId = -1;
    private long snapshotIndex;
    private long snapshotTerm;
    private final ArrayList<LogEntry> log = new ArrayList<>();
    private long commitIndex;
    private long lastApplied;
    private final Map<Integer, Long> nextIndex = new HashMap<>();
    private final Map<Integer, Long> matchIndex = new HashMap<>();
    private final Set<Integer> votesGranted = new HashSet<>();
    private final Map<Long, CompletableFuture<Protocol.CommandReply>> pending = new HashMap<>();
    private long electionDeadlineNanos;
    private long heartbeatDeadlineNanos;

    public RaftNode(int id, List<Integer> peerIds, RaftTransport transport, Path dataDir) throws IOException {
        this(id, peerIds, transport, dataDir, DEFAULT_ELECTION_MIN_MS, DEFAULT_ELECTION_MAX_MS,
                DEFAULT_HEARTBEAT_MS, DEFAULT_TICK_MS, DEFAULT_SNAPSHOT_THRESHOLD,
                DEFAULT_REQUEST_TIMEOUT_MS);
    }

    public RaftNode(int id, List<Integer> peerIds, RaftTransport transport, Path dataDir,
                    long electionMinMs, long electionMaxMs, long heartbeatMs, long tickMs,
                    int snapshotThreshold, long requestTimeoutMs) throws IOException {
        if (id < 0 || peerIds == null || peerIds.contains(id) || electionMinMs <= 0
                || electionMaxMs < electionMinMs || heartbeatMs <= 0 || heartbeatMs >= electionMinMs
                || tickMs <= 0 || snapshotThreshold < 0 || requestTimeoutMs <= 0) {
            throw new IllegalArgumentException("Invalid RaftNode configuration");
        }
        this.id = id;
        this.peers = List.copyOf(peerIds);
        this.clusterSize = peers.size() + 1;
        this.majority = clusterSize / 2 + 1;
        this.transport = transport;
        this.storage = new DiskStorage(dataDir);
        this.random = new Random(0x9E3779B97F4A7C15L ^ id);
        this.electionMinMs = electionMinMs;
        this.electionMaxMs = electionMaxMs;
        this.heartbeatMs = heartbeatMs;
        this.tickMs = tickMs;
        this.requestTimeoutMs = requestTimeoutMs;
        this.snapshotThreshold = snapshotThreshold;
        this.scheduler = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, "raft-" + id + "-ticker");
            t.setDaemon(true);
            return t;
        });
        this.rpcExecutor = Executors.newVirtualThreadPerTaskExecutor();
        loadState();
    }

    private void loadState() throws IOException {
        DiskStorage.Meta meta = storage.loadMeta();
        DiskStorage.Snapshot snapshot = storage.loadSnapshot();
        currentTerm = meta.currentTerm();
        votedFor = meta.votedFor();
        snapshotIndex = snapshot.lastIncludedIndex();
        snapshotTerm = snapshot.lastIncludedTerm();
        stateMachine.restore(snapshot.data());
        log.clear();
        log.add(LogEntry.noop(snapshotIndex, snapshotTerm));
        for (LogEntry entry : storage.loadLog()) {
            if (entry.index() <= snapshotIndex) {
                continue;
            }
            long expected = lastIndexLocked() + 1;
            if (entry.index() != expected) {
                throw new IOException("Non-contiguous WAL: expected index " + expected
                        + " but found " + entry.index());
            }
            log.add(entry);
        }
        commitIndex = snapshotIndex;
        lastApplied = snapshotIndex;
    }

    public void start() {
        if (!started.compareAndSet(false, true)) {
            return;
        }
        synchronized (lock) {
            running = true;
            resetElectionDeadline(now());
        }
        scheduler.scheduleAtFixedRate(this::tickSafely, tickMs, tickMs, TimeUnit.MILLISECONDS);
    }

    private static long now() {
        return System.nanoTime();
    }

    private long randomElectionTimeoutMs() {
        return electionMinMs + random.nextInt((int) Math.min(Integer.MAX_VALUE,
                electionMaxMs - electionMinMs + 1));
    }

    private void resetElectionDeadline(long now) {
        electionDeadlineNanos = now + TimeUnit.MILLISECONDS.toNanos(randomElectionTimeoutMs());
    }

    private void tickSafely() {
        try {
            synchronized (lock) {
                if (!running) {
                    return;
                }
                long now = now();
                if (role == NodeRole.LEADER) {
                    if (now >= heartbeatDeadlineNanos) {
                        heartbeatDeadlineNanos = now + TimeUnit.MILLISECONDS.toNanos(heartbeatMs);
                        replicateToAllLocked();
                    }
                } else if (now >= electionDeadlineNanos) {
                    startElectionLocked(now);
                }
            }
        } catch (Throwable t) {
            System.err.println("[node " + id + "] tick failure: " + t);
            t.printStackTrace(System.err);
        }
    }

    private void startElectionLocked(long now) {
        role = NodeRole.CANDIDATE;
        currentTerm++;
        votedFor = id;
        leaderId = -1;
        persistMetaLocked();
        votesGranted.clear();
        votesGranted.add(id);
        resetElectionDeadline(now);
        if (clusterSize == 1) {
            becomeLeaderLocked();
            return;
        }
        long lastIndex = lastIndexLocked();
        long lastTerm = lastLogTermLocked();
        Protocol.RequestVoteRequest request =
                new Protocol.RequestVoteRequest(currentTerm, id, lastIndex, lastTerm);
        for (int peer : peers) {
            submitRpc(peer, request);
        }
    }

    private void becomeLeaderLocked() {
        role = NodeRole.LEADER;
        leaderId = id;
        votesGranted.clear();
        appendLocalEntryLocked(new LogEntry(lastIndexLocked() + 1, currentTerm,
                CommandType.NOOP, null, null));
        for (int peer : peers) {
            nextIndex.put(peer, lastIndexLocked() + 1);
            matchIndex.put(peer, 0L);
        }
        heartbeatDeadlineNanos = now();
        if (clusterSize == 1) {
            advanceCommitIndexLocked();
        } else {
            replicateToAllLocked();
        }
    }

    private void stepDownLocked(long newTerm, int newLeaderId) {
        boolean termChanged = newTerm > currentTerm;
        if (termChanged) {
            currentTerm = newTerm;
            votedFor = -1;
            persistMetaLocked();
        }
        role = NodeRole.FOLLOWER;
        leaderId = newLeaderId;
        votesGranted.clear();
        failPendingLocked();
        if (termChanged || newLeaderId != -1) {
            resetElectionDeadline(now());
        }
    }

    private void failPendingLocked() {
        if (pending.isEmpty()) {
            return;
        }
        Protocol.CommandReply reply = Protocol.CommandReply.notLeader(leaderId);
        for (CompletableFuture<Protocol.CommandReply> future : pending.values()) {
            future.complete(reply);
        }
        pending.clear();
    }

    private void persistMetaLocked() {
        try {
            storage.saveMeta(currentTerm, votedFor);
        } catch (IOException e) {
            throw new UncheckedIOException("Failed to persist Raft metadata", e);
        }
    }

    private void appendLocalEntryLocked(LogEntry entry) {
        try {
            storage.appendLog(List.of(entry));
        } catch (IOException e) {
            throw new UncheckedIOException("Failed to append WAL", e);
        }
        log.add(entry);
    }

    private void rewriteLogLocked() {
        try {
            storage.rewriteLog(new ArrayList<>(log.subList(1, log.size())));
        } catch (IOException e) {
            throw new UncheckedIOException("Failed to rewrite WAL", e);
        }
    }

    private long lastIndexLocked() {
        return log.get(log.size() - 1).index();
    }

    private long lastLogTermLocked() {
        return log.get(log.size() - 1).term();
    }

    private long termAtLocked(long index) {
        if (index < snapshotIndex || index > lastIndexLocked()) {
            return -1;
        }
        return log.get((int) (index - snapshotIndex)).term();
    }

    private LogEntry entryAtLocked(long index) {
        if (index < snapshotIndex || index > lastIndexLocked()) {
            throw new IllegalArgumentException("Log index out of range: " + index);
        }
        return log.get((int) (index - snapshotIndex));
    }

    private void submitRpc(int peer, Object request) {
        if (!running) {
            return;
        }
        try {
            rpcExecutor.submit(() -> {
                try {
                    Object reply = transport.send(peer, request);
                    handleReply(peer, request, reply);
                } catch (Exception ignored) {
                    // Timeouts/connection failures are expected during crashes and
                    // partitions; the next heartbeat retries replication.
                }
            });
        } catch (RejectedExecutionException ignored) {
            // Node is shutting down.
        }
    }

    private void handleReply(int peer, Object request, Object reply) {
        if (request instanceof Protocol.RequestVoteRequest r && reply instanceof Protocol.RequestVoteReply p) {
            synchronized (lock) {
                handleVoteReplyLocked(peer, r, p);
            }
        } else if (request instanceof Protocol.AppendEntriesRequest r
                && reply instanceof Protocol.AppendEntriesReply p) {
            synchronized (lock) {
                handleAppendReplyLocked(peer, r, p);
            }
        } else if (request instanceof Protocol.InstallSnapshotRequest r
                && reply instanceof Protocol.InstallSnapshotReply p) {
            synchronized (lock) {
                handleSnapshotReplyLocked(peer, r, p);
            }
        }
    }

    private void handleVoteReplyLocked(int peer, Protocol.RequestVoteRequest request,
                                       Protocol.RequestVoteReply reply) {
        if (reply.term() > currentTerm) {
            stepDownLocked(reply.term(), -1);
            return;
        }
        if (role != NodeRole.CANDIDATE || request.term() != currentTerm || reply.term() != currentTerm) {
            return;
        }
        if (reply.voteGranted()) {
            votesGranted.add(peer);
            if (votesGranted.size() >= majority) {
                becomeLeaderLocked();
            }
        }
    }

    private void handleAppendReplyLocked(int peer, Protocol.AppendEntriesRequest request,
                                         Protocol.AppendEntriesReply reply) {
        if (reply.term() > currentTerm) {
            stepDownLocked(reply.term(), -1);
            return;
        }
        if (role != NodeRole.LEADER || request.term() != currentTerm || reply.term() != currentTerm) {
            return;
        }
        long sentNext = request.prevLogIndex() + 1;
        if (reply.success()) {
            long acknowledged = Math.min(reply.matchIndex(), lastIndexLocked());
            long newMatch = Math.max(matchIndex.getOrDefault(peer, 0L), acknowledged);
            matchIndex.put(peer, newMatch);
            long curNext = nextIndex.getOrDefault(peer, sentNext);
            nextIndex.put(peer, Math.max(curNext, newMatch + 1));
            advanceCommitIndexLocked();
            replicateToLocked(peer);
        } else {
            long curNext = nextIndex.getOrDefault(peer, sentNext);
            if (sentNext <= curNext) {
                long newNext = Math.max(1, sentNext - 1);
                long hint = reply.conflictIndex();
                if (hint >= 1 && hint < newNext) {
                    newNext = hint;
                }
                nextIndex.put(peer, newNext);
            }
            replicateToLocked(peer);
        }
    }

    private void handleSnapshotReplyLocked(int peer, Protocol.InstallSnapshotRequest request,
                                           Protocol.InstallSnapshotReply reply) {
        if (reply.term() > currentTerm) {
            stepDownLocked(reply.term(), -1);
            return;
        }
        if (role != NodeRole.LEADER || request.term() != currentTerm) {
            return;
        }
        if (reply.success()) {
            matchIndex.put(peer, Math.max(matchIndex.getOrDefault(peer, 0L), request.lastIncludedIndex()));
            nextIndex.put(peer, Math.max(nextIndex.getOrDefault(peer, 1L), request.lastIncludedIndex() + 1));
            replicateToLocked(peer);
        } else {
            replicateToLocked(peer);
        }
    }

    private void replicateToAllLocked() {
        if (role != NodeRole.LEADER) {
            return;
        }
        for (int peer : peers) {
            replicateToLocked(peer);
        }
    }

    private void replicateToLocked(int peer) {
        if (role != NodeRole.LEADER || !running) {
            return;
        }
        long next = nextIndex.getOrDefault(peer, lastIndexLocked() + 1);
        Object request;
        if (next <= snapshotIndex) {
            request = new Protocol.InstallSnapshotRequest(currentTerm, id, snapshotIndex, snapshotTerm,
                    new LinkedHashMap<>(stateMachine.snapshot()));
        } else {
            long prev = next - 1;
            long prevTerm = termAtLocked(prev);
            if (prevTerm < 0) {
                // Defensive fallback; normally nextIndex is always inside [snapshotIndex+1, lastIndex+1].
                nextIndex.put(peer, snapshotIndex + 1);
                replicateToLocked(peer);
                return;
            }
            List<LogEntry> entries = new ArrayList<>();
            for (long index = next; index <= lastIndexLocked(); index++) {
                entries.add(entryAtLocked(index));
            }
            request = new Protocol.AppendEntriesRequest(currentTerm, id, prev, prevTerm,
                    entries, commitIndex);
        }
        submitRpc(peer, request);
    }

    private void advanceCommitIndexLocked() {
        if (role != NodeRole.LEADER) {
            return;
        }
        long last = lastIndexLocked();
        for (long index = last; index > commitIndex; index--) {
            if (termAtLocked(index) != currentTerm) {
                continue;
            }
            int replicated = 1;
            for (int peer : peers) {
                if (matchIndex.getOrDefault(peer, 0L) >= index) {
                    replicated++;
                }
            }
            if (replicated >= majority) {
                commitIndex = index;
                applyCommittedLocked();
                return;
            }
        }
    }

    private void applyCommittedLocked() {
        while (lastApplied < commitIndex) {
            long index = lastApplied + 1;
            LogEntry entry = entryAtLocked(index);
            String value = stateMachine.apply(entry);
            lastApplied = index;
            CompletableFuture<Protocol.CommandReply> future = pending.remove(index);
            if (future != null) {
                future.complete(new Protocol.CommandReply(true, false, leaderId, value, null));
            }
            if (snapshotThreshold > 0 && lastApplied - snapshotIndex >= snapshotThreshold) {
                takeSnapshotLocked();
            }
        }
    }

    private void takeSnapshotLocked() {
        if (lastApplied <= snapshotIndex) {
            return;
        }
        long index = lastApplied;
        long term = termAtLocked(index);
        if (term < 0) {
            return;
        }
        Map<String, String> state = stateMachine.snapshot();
        List<LogEntry> tail = new ArrayList<>(
                log.subList((int) (index - snapshotIndex) + 1, log.size()));
        try {
            storage.saveSnapshot(new DiskStorage.Snapshot(index, term, state));
            storage.rewriteLog(tail);
        } catch (IOException e) {
            throw new UncheckedIOException("Failed to compact log", e);
        }
        snapshotIndex = index;
        snapshotTerm = term;
        log.clear();
        log.add(LogEntry.noop(snapshotIndex, snapshotTerm));
        log.addAll(tail);
    }

    // ---------- Inbound RPC handlers ----------

    public Protocol.RequestVoteReply handleRequestVote(Protocol.RequestVoteRequest request) {
        synchronized (lock) {
            boolean stale = request.term() < currentTerm;
            if (request.term() > currentTerm) {
                currentTerm = request.term();
                votedFor = -1;
                role = NodeRole.FOLLOWER;
                leaderId = -1;
                votesGranted.clear();
                failPendingLocked();
                persistMetaLocked();
                resetElectionDeadline(now());
            }
            long lastTerm = lastLogTermLocked();
            long lastIndex = lastIndexLocked();
            boolean upToDate = request.lastLogTerm() > lastTerm
                    || (request.lastLogTerm() == lastTerm && request.lastLogIndex() >= lastIndex);
            boolean grant = false;
            if (!stale && upToDate && (votedFor == -1 || votedFor == request.candidateId())) {
                votedFor = request.candidateId();
                persistMetaLocked();
                resetElectionDeadline(now());
                grant = true;
            }
            return new Protocol.RequestVoteReply(currentTerm, grant);
        }
    }

    public Protocol.AppendEntriesReply handleAppendEntries(Protocol.AppendEntriesRequest request) {
        synchronized (lock) {
            if (request.term() < currentTerm) {
                return new Protocol.AppendEntriesReply(currentTerm, false, 0, 0);
            }
            if (request.term() > currentTerm) {
                currentTerm = request.term();
                votedFor = -1;
                persistMetaLocked();
            }
            role = NodeRole.FOLLOWER;
            leaderId = request.leaderId();
            votesGranted.clear();
            failPendingLocked();
            resetElectionDeadline(now());

            long prev = request.prevLogIndex();
            if (prev < snapshotIndex) {
                return new Protocol.AppendEntriesReply(currentTerm, false, 0, snapshotIndex + 1);
            }
            long lastBefore = lastIndexLocked();
            if (prev > lastBefore) {
                return new Protocol.AppendEntriesReply(currentTerm, false, 0, lastBefore + 1);
            }
            if (termAtLocked(prev) != request.prevLogTerm()) {
                return new Protocol.AppendEntriesReply(currentTerm, false, 0, prev);
            }

            List<LogEntry> incoming = request.entries() == null ? List.of() : request.entries();
            boolean changed = false;
            for (int i = 0; i < incoming.size(); i++) {
                long index = prev + 1 + i;
                LogEntry candidate = incoming.get(i);
                if (index <= snapshotIndex) {
                    continue;
                }
                LogEntry normalized = new LogEntry(index, candidate.term(), candidate.op(),
                        candidate.key(), candidate.value());
                if (index <= lastIndexLocked()) {
                    if (termAtLocked(index) != candidate.term()) {
                        while (lastIndexLocked() >= index) {
                            log.remove(log.size() - 1);
                        }
                        log.add(normalized);
                        changed = true;
                    }
                } else {
                    log.add(normalized);
                    changed = true;
                }
            }
            if (changed) {
                rewriteLogLocked();
            }
            long matched = prev + incoming.size();
            if (request.leaderCommit() > commitIndex) {
                commitIndex = Math.min(request.leaderCommit(), lastIndexLocked());
                applyCommittedLocked();
            }
            return new Protocol.AppendEntriesReply(currentTerm, true, matched, 0);
        }
    }

    public Protocol.InstallSnapshotReply handleInstallSnapshot(Protocol.InstallSnapshotRequest request) {
        synchronized (lock) {
            if (request.term() < currentTerm) {
                return new Protocol.InstallSnapshotReply(currentTerm, false);
            }
            if (request.term() > currentTerm) {
                currentTerm = request.term();
                votedFor = -1;
                persistMetaLocked();
            }
            role = NodeRole.FOLLOWER;
            leaderId = request.leaderId();
            votesGranted.clear();
            failPendingLocked();
            resetElectionDeadline(now());
            if (request.lastIncludedIndex() <= snapshotIndex
                    || request.lastIncludedIndex() <= commitIndex) {
                return new Protocol.InstallSnapshotReply(currentTerm, true);
            }
            List<LogEntry> tail = new ArrayList<>();
            long localLast = lastIndexLocked();
            if (request.lastIncludedIndex() <= localLast
                    && termAtLocked(request.lastIncludedIndex()) == request.lastIncludedTerm()) {
                for (long idx = request.lastIncludedIndex() + 1; idx <= localLast; idx++) {
                    tail.add(entryAtLocked(idx));
                }
            }
            stateMachine.restore(new LinkedHashMap<>(request.data()));
            try {
                storage.saveSnapshot(new DiskStorage.Snapshot(request.lastIncludedIndex(),
                        request.lastIncludedTerm(), stateMachine.snapshot()));
                storage.rewriteLog(tail);
            } catch (IOException e) {
                throw new UncheckedIOException("Failed to install snapshot", e);
            }
            snapshotIndex = request.lastIncludedIndex();
            snapshotTerm = request.lastIncludedTerm();
            log.clear();
            log.add(LogEntry.noop(snapshotIndex, snapshotTerm));
            log.addAll(tail);
            commitIndex = Math.max(commitIndex, snapshotIndex);
            lastApplied = Math.max(lastApplied, snapshotIndex);
            return new Protocol.InstallSnapshotReply(currentTerm, true);
        }
    }

    public Protocol.StatusReply status() {
        synchronized (lock) {
            return new Protocol.StatusReply(id, currentTerm, role, leaderId, commitIndex,
                    lastApplied, lastIndexLocked(), snapshotIndex, log.size() - 1);
        }
    }

    public Map<String, String> debugState() {
        synchronized (lock) {
            return stateMachine.snapshot();
        }
    }

    public int id() {
        return id;
    }

    public List<Integer> peers() {
        return peers;
    }

    /** Appends a client command on the leader and returns a future completed after apply. */
    public CompletableFuture<Protocol.CommandReply> submit(Protocol.CommandRequest request) {
        synchronized (lock) {
            if (role != NodeRole.LEADER) {
                return CompletableFuture.completedFuture(Protocol.CommandReply.notLeader(leaderId));
            }
            if (request == null || request.op() == null || request.op() == CommandType.NOOP
                    || request.key() == null || request.key().isBlank()
                    || (request.op() == CommandType.PUT && request.value() == null)) {
                return CompletableFuture.completedFuture(Protocol.CommandReply.failure("INVALID_COMMAND"));
            }
            long index = lastIndexLocked() + 1;
            LogEntry entry = new LogEntry(index, currentTerm, request.op(), request.key(), request.value());
            appendLocalEntryLocked(entry);
            CompletableFuture<Protocol.CommandReply> future = new CompletableFuture<>();
            pending.put(index, future);
            if (clusterSize == 1) {
                advanceCommitIndexLocked();
            } else {
                replicateToAllLocked();
            }
            return future;
        }
    }

    public Protocol.CommandReply handleCommand(Protocol.CommandRequest request) {
        CompletableFuture<Protocol.CommandReply> future = submit(request);
        try {
            return future.get(requestTimeoutMs, TimeUnit.MILLISECONDS);
        } catch (TimeoutException e) {
            return Protocol.CommandReply.failure("REQUEST_TIMEOUT");
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return Protocol.CommandReply.failure("INTERRUPTED");
        } catch (ExecutionException e) {
            return Protocol.CommandReply.failure("APPLY_ERROR: " + e.getCause());
        }
    }

    /** Dispatches internal RPCs, client commands, or status requests (used by TCP/InMemory transports). */
    public Object handleMessage(Object message) {
        if (message instanceof Protocol.RequestVoteRequest r) {
            return handleRequestVote(r);
        }
        if (message instanceof Protocol.AppendEntriesRequest r) {
            return handleAppendEntries(r);
        }
        if (message instanceof Protocol.InstallSnapshotRequest r) {
            return handleInstallSnapshot(r);
        }
        if (message instanceof Protocol.CommandRequest r) {
            return handleCommand(r);
        }
        if (message instanceof Protocol.StatusRequest) {
            return status();
        }
        throw new IllegalArgumentException("Unknown message: " + message);
    }

    public boolean forceSnapshot() {
        synchronized (lock) {
            if (lastApplied <= snapshotIndex) {
                return false;
            }
            int before = (int) (lastApplied - snapshotIndex);
            takeSnapshotLocked();
            return before > 0;
        }
    }

    @Override
    public void close() {
        running = false;
        synchronized (lock) {
            failPendingLocked();
        }
        scheduler.shutdownNow();
        rpcExecutor.shutdownNow();
        try {
            transport.close();
        } catch (Exception ignored) {
        }
    }
}
