package raftkv;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.EOFException;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.AtomicMoveNotSupportedException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.zip.CRC32;

/**
 * Durable Raft state:
 *  - meta.bin: currentTerm + votedFor (small atomic file);
 *  - wal.bin: checksummed append-only log records, rewritten on truncation or compaction;
 *  - snapshot.bin: last included index/term + compressed state-machine image.
 *
 * All public methods are synchronized; callers already hold the RaftNode lock.
 */
final class DiskStorage {
    static final int META_MAGIC = 0x5241564D; // "RAVM"
    static final int SNAP_MAGIC = 0x52415653; // "RAVS"
    static final int VERSION = 1;
    static final int MAX_PAYLOAD = 128 * 1024 * 1024;

    private final Path directory;
    private final Path metaPath;
    private final Path walPath;
    private final Path snapshotPath;

    record Meta(long currentTerm, int votedFor) {
        static Meta fresh() {
            return new Meta(0L, -1);
        }
    }

    record Snapshot(long lastIncludedIndex, long lastIncludedTerm, Map<String, String> data) {
        static Snapshot empty() {
            return new Snapshot(0L, 0L, Map.of());
        }
    }

    DiskStorage(Path directory) throws IOException {
        this.directory = directory;
        Files.createDirectories(directory);
        this.metaPath = directory.resolve("meta.bin");
        this.walPath = directory.resolve("wal.bin");
        this.snapshotPath = directory.resolve("snapshot.bin");
    }

    Path directory() {
        return directory;
    }

    synchronized Meta loadMeta() throws IOException {
        if (!Files.exists(metaPath)) {
            return Meta.fresh();
        }
        byte[] bytes = Files.readAllBytes(metaPath);
        if (bytes.length != 20) {
            throw new IOException("Corrupt meta file length: " + bytes.length);
        }
        ByteBuffer buf = ByteBuffer.wrap(bytes);
        if (buf.getInt() != META_MAGIC) {
            throw new IOException("Corrupt meta magic");
        }
        byte[] payload = new byte[12];
        buf.get(payload);
        int expected = buf.getInt();
        if (crc(payload) != expected) {
            throw new IOException("Corrupt meta checksum");
        }
        ByteBuffer p = ByteBuffer.wrap(payload);
        long term = p.getLong();
        int votedFor = p.getInt();
        if (term < 0) {
            throw new IOException("Negative term in meta");
        }
        return new Meta(term, votedFor);
    }

    synchronized void saveMeta(long currentTerm, int votedFor) throws IOException {
        ByteBuffer payload = ByteBuffer.allocate(12);
        payload.putLong(currentTerm).putInt(votedFor);
        byte[] p = payload.array();
        ByteBuffer out = ByteBuffer.allocate(20);
        out.putInt(META_MAGIC).put(p).putInt(crc(p));
        writeAtomic(metaPath, out.array());
    }

    synchronized Snapshot loadSnapshot() throws IOException {
        if (!Files.exists(snapshotPath)) {
            return Snapshot.empty();
        }
        byte[] bytes = Files.readAllBytes(snapshotPath);
        if (bytes.length < 16) {
            throw new IOException("Corrupt snapshot: too short");
        }
        ByteBuffer buf = ByteBuffer.wrap(bytes);
        if (buf.getInt() != SNAP_MAGIC) {
            throw new IOException("Corrupt snapshot magic");
        }
        int length = buf.getInt();
        if (length < 0 || length > MAX_PAYLOAD || length > buf.remaining() - 4) {
            throw new IOException("Corrupt snapshot payload length: " + length);
        }
        byte[] payload = new byte[length];
        buf.get(payload);
        if (buf.getInt() != crc(payload)) {
            throw new IOException("Corrupt snapshot checksum");
        }
        DataInputStream in = new DataInputStream(new ByteArrayInputStream(payload));
        int version = in.readInt();
        if (version != VERSION) {
            throw new IOException("Unsupported snapshot version: " + version);
        }
        long index = in.readLong();
        long term = in.readLong();
        int count = in.readInt();
        if (count < 0) {
            throw new IOException("Negative snapshot entry count");
        }
        Map<String, String> data = new LinkedHashMap<>();
        for (int i = 0; i < count; i++) {
            data.put(readString(in), readString(in));
        }
        return new Snapshot(index, term, data);
    }

    synchronized void saveSnapshot(Snapshot snapshot) throws IOException {
        ByteArrayOutputStream baos = new ByteArrayOutputStream();
        DataOutputStream out = new DataOutputStream(baos);
        out.writeInt(VERSION);
        out.writeLong(snapshot.lastIncludedIndex());
        out.writeLong(snapshot.lastIncludedTerm());
        out.writeInt(snapshot.data().size());
        for (Map.Entry<String, String> e : snapshot.data().entrySet()) {
            writeString(out, e.getKey());
            writeString(out, e.getValue());
        }
        out.flush();
        byte[] payload = baos.toByteArray();
        ByteBuffer bytes = ByteBuffer.allocate(8 + payload.length + 4);
        bytes.putInt(SNAP_MAGIC).putInt(payload.length).put(payload).putInt(crc(payload));
        writeAtomic(snapshotPath, bytes.array());
    }

    synchronized List<LogEntry> loadLog() throws IOException {
        if (!Files.exists(walPath)) {
            return new ArrayList<>();
        }
        byte[] bytes = Files.readAllBytes(walPath);
        ByteBuffer buf = ByteBuffer.wrap(bytes);
        List<LogEntry> entries = new ArrayList<>();
        int validBytes = 0;
        while (buf.remaining() >= 4) {
            int start = buf.position();
            int length = buf.getInt();
            if (length <= 0 || length > MAX_PAYLOAD || buf.remaining() < length + 4) {
                break;
            }
            byte[] payload = new byte[length];
            buf.get(payload);
            int expected = buf.getInt();
            if (crc(payload) != expected) {
                break;
            }
            entries.add(decodeEntry(payload));
            validBytes = buf.position();
            if (validBytes == start) {
                break;
            }
        }
        if (validBytes < bytes.length) {
            // A crash can leave a partial trailing record. Repair only the tail;
            // everything before validBytes is checksum-verified.
            try (FileChannel channel = FileChannel.open(walPath, StandardOpenOption.WRITE)) {
                channel.truncate(validBytes);
                channel.force(true);
            }
        }
        return entries;
    }

    synchronized void appendLog(List<LogEntry> entries) throws IOException {
        if (entries.isEmpty()) {
            return;
        }
        ByteArrayOutputStream all = new ByteArrayOutputStream();
        DataOutputStream out = new DataOutputStream(all);
        for (LogEntry entry : entries) {
            byte[] payload = encodeEntry(entry);
            out.writeInt(payload.length);
            out.write(payload);
            out.writeInt(crc(payload));
        }
        out.flush();
        byte[] bytes = all.toByteArray();
        try (FileChannel channel = FileChannel.open(walPath, StandardOpenOption.CREATE,
                StandardOpenOption.WRITE, StandardOpenOption.APPEND)) {
            ByteBuffer buffer = ByteBuffer.wrap(bytes);
            while (buffer.hasRemaining()) {
                channel.write(buffer);
            }
            channel.force(true);
        }
    }

    synchronized void rewriteLog(List<LogEntry> entries) throws IOException {
        ByteArrayOutputStream all = new ByteArrayOutputStream();
        DataOutputStream out = new DataOutputStream(all);
        for (LogEntry entry : entries) {
            byte[] payload = encodeEntry(entry);
            out.writeInt(payload.length);
            out.write(payload);
            out.writeInt(crc(payload));
        }
        out.flush();
        writeAtomic(walPath, all.toByteArray());
    }

    private static byte[] encodeEntry(LogEntry entry) throws IOException {
        ByteArrayOutputStream baos = new ByteArrayOutputStream();
        DataOutputStream out = new DataOutputStream(baos);
        out.writeLong(entry.index());
        out.writeLong(entry.term());
        out.writeByte(entry.op().ordinal());
        writeNullableString(out, entry.key());
        writeNullableString(out, entry.value());
        out.flush();
        return baos.toByteArray();
    }

    private static LogEntry decodeEntry(byte[] payload) throws IOException {
        DataInputStream in = new DataInputStream(new ByteArrayInputStream(payload));
        long index = in.readLong();
        long term = in.readLong();
        int ordinal = in.readUnsignedByte();
        if (ordinal >= CommandType.values().length) {
            throw new IOException("Unknown command ordinal " + ordinal);
        }
        String key = readNullableString(in);
        String value = readNullableString(in);
        return new LogEntry(index, term, CommandType.values()[ordinal], key, value);
    }

    private static void writeString(DataOutputStream out, String value) throws IOException {
        byte[] bytes = value.getBytes(StandardCharsets.UTF_8);
        out.writeInt(bytes.length);
        out.write(bytes);
    }

    private static String readString(DataInputStream in) throws IOException {
        int length = in.readInt();
        if (length < 0 || length > MAX_PAYLOAD) {
            throw new IOException("Invalid string length " + length);
        }
        byte[] bytes = in.readNBytes(length);
        if (bytes.length != length) {
            throw new EOFException("Truncated string");
        }
        return new String(bytes, StandardCharsets.UTF_8);
    }

    private static void writeNullableString(DataOutputStream out, String value) throws IOException {
        if (value == null) {
            out.writeInt(-1);
        } else {
            writeString(out, value);
        }
    }

    private static String readNullableString(DataInputStream in) throws IOException {
        int length = in.readInt();
        if (length == -1) {
            return null;
        }
        if (length < 0 || length > MAX_PAYLOAD) {
            throw new IOException("Invalid nullable string length " + length);
        }
        byte[] bytes = in.readNBytes(length);
        if (bytes.length != length) {
            throw new EOFException("Truncated string");
        }
        return new String(bytes, StandardCharsets.UTF_8);
    }

    private static int crc(byte[] payload) {
        CRC32 crc = new CRC32();
        crc.update(payload);
        return (int) crc.getValue();
    }

    private static void writeAtomic(Path target, byte[] bytes) throws IOException {
        Path tmp = target.resolveSibling(target.getFileName() + ".tmp");
        try (FileChannel channel = FileChannel.open(tmp, StandardOpenOption.CREATE,
                StandardOpenOption.TRUNCATE_EXISTING, StandardOpenOption.WRITE)) {
            ByteBuffer buffer = ByteBuffer.wrap(bytes);
            while (buffer.hasRemaining()) {
                channel.write(buffer);
            }
            channel.force(true);
        }
        try {
            Files.move(tmp, target, StandardCopyOption.REPLACE_EXISTING,
                    StandardCopyOption.ATOMIC_MOVE);
        } catch (AtomicMoveNotSupportedException e) {
            Files.move(tmp, target, StandardCopyOption.REPLACE_EXISTING);
        }
    }
}
