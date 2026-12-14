package io.astrastream.cluster;

import java.io.Closeable;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.zip.CRC32C;

import static java.nio.file.LinkOption.NOFOLLOW_LINKS;
import static java.nio.file.StandardCopyOption.*;
import static java.nio.file.StandardOpenOption.*;

final class RaftDisk implements Closeable {
    private static final int LOG_MAGIC = 0x41524C31, STATE_MAGIC = 0x41525331;
    private static final int HEADER = 28, FOOTER = 4, STATE_BYTES = 28;
    static final int MAX_ENTRY = ClusterConfig.MAX_EVENT_BYTES + 16;

    record State(long term, int vote, long commit) { }
    record Entry(long term, byte[] command) {
        boolean same(Entry other) { return term == other.term && Arrays.equals(command, other.command); }
    }
    private record Location(long position, long term, int length) { }

    private final Path statePath;
    private final FileChannel log;
    private final List<Location> index = new ArrayList<>();
    private long end;
    private State state;

    RaftDisk(Path path) throws IOException {
        Files.createDirectories(path);
        statePath = path.resolve("term-vote-commit");
        Path logPath = path.resolve("raft.log");
        if (Files.exists(statePath, NOFOLLOW_LINKS) && !Files.exists(logPath, NOFOLLOW_LINKS))
            throw new IOException("Missing Raft log");
        log = FileChannel.open(logPath, CREATE, READ, WRITE, NOFOLLOW_LINKS);
        try {
            if (!Files.exists(statePath, NOFOLLOW_LINKS)) {
                if (log.size() != 0) throw new IOException("Missing Raft state beside nonempty log");
                save(new State(0, 0, 0));
            } else {
                if (!Files.isRegularFile(statePath, NOFOLLOW_LINKS) || Files.size(statePath) != STATE_BYTES)
                    throw new IOException("Invalid Raft state size");
                byte[] array = Files.readAllBytes(statePath);
                ByteBuffer data = ByteBuffer.wrap(array);
                if (data.getInt() != STATE_MAGIC || data.getInt(24) != crc(array, 24))
                    throw new IOException("Corrupt Raft state");
                state = new State(data.getLong(), data.getInt(), data.getLong());
                if (state.term < 0 || state.vote < 0 || state.vote > 3 || state.commit < 0 ||
                        (state.term == 0 && (state.vote != 0 || state.commit != 0)))
                    throw new IOException("Invalid persisted term, vote or commit");
            }
            recover();
        } catch (IOException | RuntimeException ex) {
            try { log.close(); } catch (IOException cleanup) { ex.addSuppressed(cleanup); }
            throw ex;
        }
    }

    State state() { return state; }
    long size() { return index.size(); }
    long term(long at) { return at == 0 ? 0 : index.get(Math.toIntExact(at - 1)).term; }

    void save(State next) throws IOException {
        if (state != null && (next.term < state.term || next.commit < state.commit || next.commit > size() ||
                next.term == state.term && state.vote != 0 && next.vote != state.vote))
            throw new IOException("Nonmonotonic term, vote or commit");
        ByteBuffer data = ByteBuffer.allocate(STATE_BYTES);
        data.putInt(STATE_MAGIC).putLong(next.term).putInt(next.vote).putLong(next.commit)
                .putInt(crc(data.array(), STATE_BYTES - 4));
        atomic(statePath, data.array(), true);
        state = next;
    }

    long append(Entry entry) throws IOException {
        int n = entry.command.length;
        long i = size() + 1;
        if (n > MAX_ENTRY || entry.term <= 0 || entry.term < term(size()) || entry.term > state.term)
            throw new IOException("Invalid Raft entry ordering or size");
        var b = ByteBuffer.allocate(HEADER + n + FOOTER);
        b.putInt(LOG_MAGIC).putInt(n).putLong(i).putLong(entry.term).putInt(crc(b.array(), HEADER - 4))
                .put(entry.command).putInt(crc(b.array(), HEADER + n)).flip();
        writeFully(log, b, end);
        log.force(true);
        index.add(new Location(end, entry.term, n));
        end += HEADER + n + FOOTER;
        return i;
    }

    Entry read(long at) throws IOException {
        Location l = index.get(Math.toIntExact(at - 1));
        byte[] record = readBytes(log, l.position, HEADER + l.length + FOOTER);
        if (ByteBuffer.wrap(record).getInt(HEADER + l.length) != crc(record, HEADER + l.length))
            throw new IOException("Raft log CRC mismatch at " + at);
        return new Entry(l.term, Arrays.copyOfRange(record, HEADER, HEADER + l.length));
    }

    void truncateFrom(long from) throws IOException {
        if (from <= state.commit || from < 1 || from > size() + 1)
            throw new IOException("Attempt to truncate a committed or invalid index");
        if (from == size() + 1) return;
        int position = Math.toIntExact(from - 1);
        long cut = index.get(position).position;
        log.truncate(cut);
        log.force(true);
        index.subList(position, index.size()).clear();
        end = cut;
    }

    private void recover() throws IOException {
        long total = log.size();
        while (end < total) {
            long remaining = total - end;
            if (remaining < HEADER) {
                byte[] shortData = readBytes(log, end, (int) remaining);
                byte[] prefix = ByteBuffer.allocate(4).putInt(LOG_MAGIC).array();
                for (int i = 0; i < Math.min(prefix.length, shortData.length); i++)
                    if (prefix[i] != shortData[i]) throw new IOException("Corrupt short Raft tail");
                break;
            }
            var header = ByteBuffer.wrap(readBytes(log, end, HEADER));
            int magic = header.getInt(), n = header.getInt();
            long at = header.getLong(), term = header.getLong();
            if (magic != LOG_MAGIC || n < 0 || n > MAX_ENTRY || at != size() + 1 ||
                term <= 0 || term < term(size()) || term > state.term || header.getInt() != crc(header.array(), HEADER - 4))
                throw new IOException("Corrupt Raft header at " + at);
            if (remaining < HEADER + n + FOOTER) break;
            index.add(new Location(end, term, n));
            read(at);
            end += HEADER + n + FOOTER;
        }
        if (state.commit > size()) throw new IOException("Committed Raft entry is missing");
        if (end < total) { log.truncate(end); log.force(true); }
    }

    static void atomic(Path path, byte[] bytes, boolean replace) throws IOException {
        Path temporary = Files.createTempFile(path.getParent(), ".raft-", ".tmp");
        try {
            try (var channel = FileChannel.open(temporary, WRITE)) {
                writeFully(channel, ByteBuffer.wrap(bytes), 0);
                channel.force(true);
            }
            if (replace) Files.move(temporary, path, ATOMIC_MOVE, REPLACE_EXISTING);
            else Files.move(temporary, path, ATOMIC_MOVE);
        } finally { Files.deleteIfExists(temporary); }
    }

    static int crc(byte[] bytes, int length) {
        CRC32C crc = new CRC32C();
        crc.update(bytes, 0, length);
        return (int) crc.getValue();
    }

    private static byte[] readBytes(FileChannel channel, long pos, int size) throws IOException {
        var buffer = ByteBuffer.allocate(size);
        while (buffer.hasRemaining()) {
            int n = channel.read(buffer, pos);
            if (n <= 0) throw new IOException("Short Raft log read");
            pos += n;
        }
        return buffer.array();
    }

    private static void writeFully(FileChannel channel, ByteBuffer bytes, long pos) throws IOException {
        while (bytes.hasRemaining()) {
            int n = channel.write(bytes, pos);
            if (n <= 0) throw new IOException("Raft write stalled");
            pos += n;
        }
    }

    @Override public void close() throws IOException { log.close(); }
}
