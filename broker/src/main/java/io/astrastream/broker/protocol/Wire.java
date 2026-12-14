package io.astrastream.broker.protocol;

import io.astrastream.broker.BrokerConfig;
import io.astrastream.broker.core.Models.TopicInfo;
import io.astrastream.storage.api.StoredRecord;

import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.StandardCharsets;
import java.util.zip.CRC32C;

public final class Wire {
    public static final int MAGIC = 0x41535442;
    public static final int VERSION = 1;
    public static final int MIN_FRAME = 20;
    public static final int PING = 1, CREATE = 2, LIST = 3, DESCRIBE = 4, PRODUCE = 5, FETCH = 6;
    public static final int RESPONSE = 128;
    public record Frame(int operation, long id, byte[] payload) { }

    public static final class FrameError extends IOException {
        @java.io.Serial private static final long serialVersionUID = 1L;
        public final Status status;
        public final int operation;
        public final long id;

        private FrameError(Status status, int operation, long id) {
            super(status.name());
            this.status = status;
            this.operation = operation;
            this.id = id;
        }
    }

    private Wire() { }

    public static byte[] encode(Frame frame, int max) throws IOException {
        return encodeVersion(frame, max, VERSION, 0);
    }

    public static byte[] encodeVersion(Frame frame, int max, int version, int flags) throws IOException {
        int length = checkedLength((long) MIN_FRAME + frame.payload().length, max);
        ByteBuffer out = ByteBuffer.allocate(length + 4);
        out.putInt(length).putInt(MAGIC).put((byte) version).put((byte) frame.operation()).putShort((short) flags)
                .putLong(frame.id()).put(frame.payload());
        out.putInt(checksum(out.array(), 4, length - 4));
        return out.array();
    }

    public static Frame read(DataInputStream input, int max) throws IOException {
        int length = checkedLength(input.readInt(), max);
        byte[] body = new byte[length];
        input.readFully(body);
        return decode(body, max);
    }

    public static int checkedLength(long length, int max) throws IOException {
        if (length < MIN_FRAME || length > max) throw new IOException("Invalid frame length");
        return (int) length;
    }

    public static Frame decode(byte[] body, int max) throws IOException {
        int length = checkedLength(body.length, max);
        var input = ByteBuffer.wrap(body);
        int magic = input.getInt();
        int version = Byte.toUnsignedInt(input.get());
        int operation = Byte.toUnsignedInt(input.get());
        int flags = Short.toUnsignedInt(input.getShort());
        long id = input.getLong();
        if (magic != MAGIC || input.getInt(length - 4) != checksum(body, 0, length - 4))
            throw new FrameError(Status.CORRUPT_FRAME, operation, id);
        if (version != VERSION) throw new FrameError(Status.UNSUPPORTED_VERSION, operation, id);
        if (flags != 0) throw new FrameError(Status.INVALID_REQUEST, operation, id);
        byte[] payload = new byte[length - MIN_FRAME];
        input.get(payload);
        return new Frame(operation, id, payload);
    }

    public static Frame error(int op, long id, Status status, String message) {
        return new Frame(op | RESPONSE, id, new Writer().u16(status.ordinal()).string(message).finish());
    }

    private static int checksum(byte[] bytes, int offset, int length) {
        CRC32C crc = new CRC32C();
        crc.update(bytes, offset, length);
        return (int) crc.getValue();
    }

    public static final class Writer {
        private final ByteArrayOutputStream out = new ByteArrayOutputStream();
        public Writer u16(int value) { out.write(value >>> 8); out.write(value); return this; }
        public Writer i32(int value) {
            for (int i = 24; i >= 0; i -= 8) out.write(value >>> i);
            return this;
        }
        public Writer i64(long value) { return i32((int) (value >>> 32)).i32((int) value); }
        public Writer string(String value) {
            byte[] bytes = value.getBytes(StandardCharsets.UTF_8);
            if (bytes.length > 65535) throw new IllegalArgumentException("String too large");
            return u16(bytes.length).bytes(bytes);
        }
        public Writer bytes(byte[] value) { if (value != null) out.writeBytes(value); return this; }
        public Writer blobPair(byte[] key, byte[] value) {
            return i32(key == null ? -1 : key.length).i32(value.length).bytes(key).bytes(value);
        }
        public Writer topic(TopicInfo info) { return string(info.name()).i32(info.partitions()).i64(info.createdAtMillis()); }
        public Writer record(StoredRecord record) {
            return i64(record.offset()).i64(record.timestampMillis()).blobPair(record.key(), record.value());
        }
        public byte[] finish() { return out.toByteArray(); }
    }

    public record Blobs(byte[] key, byte[] value) { }
    public static final class Reader {
        private final ByteBuffer in;
        public Reader(byte[] payload) { in = ByteBuffer.wrap(payload); }
        public int u16() throws BrokerException { require(2); return Short.toUnsignedInt(in.getShort()); }
        public int i32() throws BrokerException { require(4); return in.getInt(); }
        public long i64() throws BrokerException { require(8); return in.getLong(); }
        public String string(int max) throws BrokerException {
            int n = u16();
            if (n > max) throw invalid("String too large");
            try { return StandardCharsets.UTF_8.newDecoder().decode(ByteBuffer.wrap(bytes(n))).toString(); }
            catch (CharacterCodingException ex) { throw invalid("Invalid UTF-8"); }
        }
        private byte[] bytes(int length) throws BrokerException {
            require(length);
            byte[] result = new byte[length];
            in.get(result);
            return result;
        }
        public Blobs blobs(int limit) throws BrokerException {
            int key = i32(), value = i32();
            if (key < -1 || value < 0) throw invalid("Invalid key/value lengths");
            long bytes = Math.max(0, key) + (long) value;
            if (bytes > in.remaining()) throw invalid("Incomplete key/value");
            if (bytes > limit) throw new BrokerException(Status.RECORD_TOO_LARGE, "Record exceeds broker limit");
            return new Blobs(key == -1 ? null : bytes(key), bytes(value));
        }
        public TopicInfo topic() throws BrokerException { return new TopicInfo(string(BrokerConfig.MAX_NAME), i32(), i64()); }
        public StoredRecord record(int limit) throws BrokerException {
            long offset = i64(), time = i64();
            Blobs data = blobs(limit);
            return new StoredRecord(offset, time, data.key(), data.value());
        }
        public void end() throws BrokerException { if (in.hasRemaining()) throw invalid("Trailing payload bytes"); }
        private void require(int n) throws BrokerException {
            if (n < 0 || n > in.remaining()) throw invalid("Incomplete payload");
        }
        private static BrokerException invalid(String message) { return new BrokerException(Status.INVALID_REQUEST, message); }
    }
}
