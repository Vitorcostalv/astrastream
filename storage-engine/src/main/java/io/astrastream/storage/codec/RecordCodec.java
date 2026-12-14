package io.astrastream.storage.codec;

import io.astrastream.storage.api.StoredRecord;
import io.astrastream.storage.exception.CorruptLogException;
import io.astrastream.storage.exception.RecordTooLargeException;

import java.io.EOFException;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.util.Objects;
import java.util.zip.CRC32C;

public final class RecordCodec {
    public static final int MAGIC = 0x41535452;
    public static final int VERSION = 1;
    public static final int HEADER_BYTES = 40;
    public static final int OVERHEAD = HEADER_BYTES + Integer.BYTES;

    private RecordCodec() { }

    public static ByteBuffer encode(long offset, long millis, byte[] key, byte[] value, int max) {
        Objects.requireNonNull(value, "value");
        long size = (long) OVERHEAD + (key == null ? 0 : key.length) + value.length;
        if (size > max) throw new RecordTooLargeException(size, max);
        ByteBuffer out = ByteBuffer.allocate((int) size);
        out.putInt(MAGIC).putShort((short) VERSION).putShort((short) 0).putInt((int) size)
                .putLong(offset).putLong(millis).putInt(key == null ? -1 : key.length).putInt(value.length);
        out.putInt(checksum(out, out.position()));
        if (key != null) out.put(key);
        out.put(value);
        out.putInt(checksum(out, out.position()));
        return out.flip();
    }

    public record Decoded(StoredRecord record, int size) { }

    /** EOFException specifically marks a structurally plausible short final record. */
    public static Decoded decode(FileChannel channel, long pos, long end, int max, long expected)
            throws IOException {
        long available = end - pos;
        ByteBuffer header = ByteBuffer.allocate((int) Math.min(available, HEADER_BYTES));
        readFully(channel, header, pos);
        header.flip();
        if (available < HEADER_BYTES) {
            validatePrefix(header, max, expected);
            throw new EOFException("Incomplete record header");
        }
        validatePrefix(header, max, expected);
        if (header.getInt(36) != checksum(header, 36))
            throw new CorruptLogException("Header CRC32C mismatch");
        int size = header.getInt(8);
        long millis = header.getLong(20);
        int keyBytes = header.getInt(28);
        int valueBytes = header.getInt(32);
        if (keyBytes < -1 || valueBytes < 0 ||
                (long) OVERHEAD + Math.max(0, keyBytes) + valueBytes != size)
            throw new CorruptLogException("Record lengths disagree");
        if (available < size) throw new EOFException("Incomplete record payload");

        ByteBuffer data = ByteBuffer.allocate(size);
        data.put(header);
        readFully(channel, data, pos + HEADER_BYTES);
        if (data.getInt(size - Integer.BYTES) != checksum(data, size - Integer.BYTES))
            throw new CorruptLogException("CRC32C mismatch");
        data.position(HEADER_BYTES);
        byte[] key = keyBytes < 0 ? null : new byte[keyBytes];
        if (key != null) data.get(key);
        byte[] value = new byte[valueBytes];
        data.get(value);
        return new Decoded(new StoredRecord(expected, millis, key, value), size);
    }

    private static void validatePrefix(ByteBuffer header, int max, long expected) throws CorruptLogException {
        byte[] prefix = {0x41, 0x53, 0x54, 0x52, 0, VERSION, 0, 0};
        for (int i = 0; i < Math.min(header.limit(), prefix.length); i++) {
            if (header.get(i) != prefix[i]) throw new CorruptLogException("Bad magic, version, or flags");
        }
        if (header.limit() >= 12 && (header.getInt(8) < OVERHEAD || header.getInt(8) > max))
            throw new CorruptLogException("Invalid record size or incompatible configuration");
        if (header.limit() >= 20 && header.getLong(12) != expected)
            throw new CorruptLogException("Expected offset " + expected + ", found " + header.getLong(12));
    }

    private static int checksum(ByteBuffer buffer, int length) {
        CRC32C crc = new CRC32C();
        crc.update(buffer.duplicate().position(0).limit(length));
        return (int) crc.getValue();
    }

    private static void readFully(FileChannel channel, ByteBuffer out, long position) throws IOException {
        while (out.hasRemaining()) {
            int n = channel.read(out, position);
            if (n <= 0) throw new IOException("File changed or stalled during read at " + position);
            position += n;
        }
    }

    public static void writeFully(FileChannel channel, ByteBuffer in, long position) throws IOException {
        while (in.hasRemaining()) {
            int n = channel.write(in, position);
            if (n <= 0) throw new IOException("File stalled during write at " + position);
            position += n;
        }
    }
}
