package io.astrastream.storage.index;

import io.astrastream.storage.codec.RecordCodec;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.ArrayList;
import java.util.List;

import static java.nio.file.StandardOpenOption.*;

public final class SparseIndex {
    public record Entry(long offset, long position) { }
    private final List<Entry> entries = new ArrayList<>();
    private static final int ENTRY_SIZE = 16;

    public void add(Entry entry) { entries.add(entry); }

    public Entry floor(long offset) {
        int low = 0;
        int high = entries.size() - 1;
        while (low <= high) {
            int mid = low + (high - low) / 2;
            if (entries.get(mid).offset() <= offset) low = mid + 1;
            else high = mid - 1;
        }
        return entries.get(high);
    }

    public void append(FileChannel channel, Entry entry) throws IOException {
        write(channel, entries.size(), entry);
        add(entry);
    }

    public void ensureOnDisk(Path path) throws IOException {
        if (matches(path)) return;
        Path temporary = Files.createTempFile(path.getParent(), ".index-", ".tmp");
        try {
            try (FileChannel channel = FileChannel.open(temporary, WRITE)) {
                for (int i = 0; i < entries.size(); i++) write(channel, i, entries.get(i));
            }
            // A partial replacement is recoverable: log is authoritative and checked on every open.
            Files.move(temporary, path, StandardCopyOption.REPLACE_EXISTING);
        } finally {
            Files.deleteIfExists(temporary);
        }
    }

    private boolean matches(Path path) throws IOException {
        if (Files.notExists(path)) return false;
        try (FileChannel channel = FileChannel.open(path, READ)) {
            if (channel.size() != (long) entries.size() * ENTRY_SIZE) return false;
            ByteBuffer buffer = ByteBuffer.allocate(ENTRY_SIZE);
            long position = 0;
            for (Entry entry : entries) {
                buffer.clear();
                while (buffer.hasRemaining()) {
                    int n = channel.read(buffer, position);
                    if (n <= 0) return false;
                    position += n;
                }
                buffer.flip();
                if (buffer.getLong() != entry.offset() || buffer.getLong() != entry.position()) return false;
            }
            return true;
        }
    }

    private static void write(FileChannel channel, int i, Entry entry) throws IOException {
        ByteBuffer buffer = ByteBuffer.allocate(ENTRY_SIZE);
        buffer.putLong(entry.offset()).putLong(entry.position()).flip();
        RecordCodec.writeFully(channel, buffer, (long) i * ENTRY_SIZE);
    }
}
