package io.astrastream.broker.core;

import io.astrastream.broker.BrokerConfig;
import io.astrastream.broker.core.Models.TopicInfo;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.AtomicMoveNotSupportedException;
import java.nio.file.StandardCopyOption;
import java.util.zip.CRC32C;

import static java.nio.file.LinkOption.NOFOLLOW_LINKS;
import static java.nio.file.StandardOpenOption.*;

final class TopicMetadata {
    private static final int MAGIC = 0x4153544D;
    private static final short VERSION = 1;
    private static final int FIXED_BYTES = 24;

    private TopicMetadata() { }

    static void write(Path directory, TopicInfo metadata) throws IOException {
        byte[] name = metadata.name().getBytes(StandardCharsets.US_ASCII);
        ByteBuffer buffer = ByteBuffer.allocate(FIXED_BYTES + name.length);
        buffer.putInt(MAGIC).putShort(VERSION).putShort((short) name.length)
              .putInt(metadata.partitions()).putLong(metadata.createdAtMillis()).put(name);
        buffer.putInt(checksum(buffer.array(), buffer.position())).flip();
        Path temporary = Files.createTempFile(directory, ".topic-meta-", ".tmp");
        try {
            try (var channel = FileChannel.open(temporary, WRITE)) {
                while (buffer.hasRemaining()) {
                    if (channel.write(buffer) <= 0) throw new IOException("Topic metadata write stalled");
                }
                channel.force(true);
            }
            move(temporary, directory.resolve("topic.meta"));
        } finally { Files.deleteIfExists(temporary); }
    }

    static TopicInfo read(Path directory) throws IOException {
        Path path = directory.resolve("topic.meta");
        if (!Files.isRegularFile(path, NOFOLLOW_LINKS)) throw new IOException("Missing topic metadata: " + path);
        byte[] bytes;
        try (var channel = FileChannel.open(path, READ, NOFOLLOW_LINKS)) {
            long length = channel.size();
            if (length < FIXED_BYTES + 1 || length > FIXED_BYTES + BrokerConfig.MAX_NAME)
                throw new IOException("Invalid topic metadata size: " + path);
            var buffer = ByteBuffer.allocate((int) length);
            while (buffer.hasRemaining()) {
                if (channel.read(buffer) <= 0) throw new IOException("Short topic metadata: " + path);
            }
            bytes = buffer.array();
        }
        var input = ByteBuffer.wrap(bytes);
        if (input.getInt() != MAGIC || input.getShort() != VERSION)
            throw new IOException("Unknown topic metadata format: " + path);
        int size = Short.toUnsignedInt(input.getShort());
        int partitions = input.getInt();
        long timestamp = input.getLong();
        if (size != bytes.length - FIXED_BYTES || partitions < 1 || partitions > BrokerConfig.MAX_TOPIC_PARTITIONS ||
            timestamp < 0 || checksum(bytes, bytes.length - 4) != input.getInt(bytes.length - 4))
            throw new IOException("Invalid topic metadata: " + path);
        String name = new String(bytes, 20, size, StandardCharsets.US_ASCII);
        if (!name.equals(directory.getFileName().toString()) || !BrokerCore.validName(name))
            throw new IOException("Topic name does not match metadata: " + path);
        return new TopicInfo(name, partitions, timestamp);
    }

    static void move(Path from, Path to) throws IOException {
        try { Files.move(from, to, StandardCopyOption.ATOMIC_MOVE); }
        catch (AtomicMoveNotSupportedException ex) { Files.move(from, to); }
    }

    private static int checksum(byte[] data, int length) {
        CRC32C crc = new CRC32C();
        crc.update(data, 0, length);
        return (int) crc.getValue();
    }
}
