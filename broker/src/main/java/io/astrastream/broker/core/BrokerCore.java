package io.astrastream.broker.core;

import io.astrastream.broker.BrokerConfig;
import io.astrastream.broker.core.Models.*;
import io.astrastream.broker.protocol.BrokerException;
import io.astrastream.broker.protocol.Status;
import io.astrastream.storage.api.StorageEngine;
import io.astrastream.storage.config.StorageConfig;
import io.astrastream.storage.config.SyncPolicy;

import java.io.Closeable;
import java.io.IOException;
import java.nio.channels.FileChannel;
import java.nio.channels.OverlappingFileLockException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.List;
import java.util.Locale;
import java.util.NavigableMap;
import java.util.TreeMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.regex.Pattern;

import static java.nio.file.LinkOption.NOFOLLOW_LINKS;
import static java.nio.file.StandardOpenOption.*;

public final class BrokerCore implements Closeable {
    private static final Pattern NAME = Pattern.compile("[A-Za-z0-9_.-]{1,249}");
    private static final Pattern WINDOWS_RESERVED = Pattern.compile("(?i)(CON|PRN|AUX|NUL|COM[1-9]|LPT[1-9])(?:\\..*)?");
    private record Topic(TopicInfo data, List<Partition> partitions, AtomicInteger next) { }

    private final NavigableMap<String, Topic> topics = new TreeMap<>();
    private final BrokerConfig config;
    private final Path directory;
    private final FileChannel lock;
    private int slots;
    private boolean closed;

    public static BrokerCore open(BrokerConfig config) throws IOException {
        return new BrokerCore(config);
    }

    private BrokerCore(BrokerConfig config) throws IOException {
        this.config = config;
        Files.createDirectories(config.directory());
        lock = FileChannel.open(config.directory().resolve(".broker.lock"), WRITE, CREATE, NOFOLLOW_LINKS);
        directory = config.directory().resolve("topics");
        try {
            try { if (lock.tryLock() == null) throw new IOException("Broker data directory is in use"); }
            catch (OverlappingFileLockException ex) { throw new IOException("Broker data directory is in use", ex); }
            if (!Files.exists(directory, NOFOLLOW_LINKS)) Files.createDirectory(directory);
            requireDirectory(directory);
            try (var paths = Files.list(directory)) {
                for (Path path : paths.sorted().toList()) {
                    String name = path.getFileName().toString();
                    if (name.startsWith(".staging-")) continue;
                    if (!validName(name)) throw new IOException("Invalid topic directory: " + path);
                    requireDirectory(path);
                    var data = TopicMetadata.read(path);
                    if (slots + data.partitions() > BrokerConfig.MAX_PARTITIONS || topics.containsKey(key(name)))
                        throw new IOException("Topics exceed partition capacity or contain a name conflict");
                    topics.put(key(name), openTopic(path, data, false));
                    slots += data.partitions();
                }
            }
        } catch (IOException | RuntimeException ex) {
            try { close(); } catch (IOException cleanup) { ex.addSuppressed(cleanup); }
            throw ex;
        }
    }

    public synchronized TopicInfo create(String name, int count) throws IOException {
        requireOpen();
        validateName(name);
        if (count < 1 || count > BrokerConfig.MAX_TOPIC_PARTITIONS)
            throw new BrokerException(Status.INVALID_PARTITION, "Invalid partition count");
        String key = key(name);
        if (topics.containsKey(key)) throw new BrokerException(Status.TOPIC_ALREADY_EXISTS, "Topic already exists");
        if (slots + count > BrokerConfig.MAX_PARTITIONS)
            throw new BrokerException(Status.OVERLOADED, "Broker partition capacity reached");
        var metadata = new TopicInfo(name, count, System.currentTimeMillis());
        Path staging = Files.createTempDirectory(directory, ".staging-");
        Path target = directory.resolve(name);
        boolean moved = false;
        try {
            // Close open handles before rename (required by some filesystems).
            closePartitions(openTopic(staging, metadata, true).partitions());
            TopicMetadata.write(staging, metadata);
            if (Files.exists(target, NOFOLLOW_LINKS)) throw new IOException("Topic destination is unexpectedly occupied");
            Files.move(staging, target, java.nio.file.StandardCopyOption.ATOMIC_MOVE);
            moved = true;
            topics.put(key, openTopic(target, metadata, false));
            slots += count;
            return metadata;
        } catch (IOException | RuntimeException ex) {
            // A published directory is never destroyed. If reopening it fails, require restart.
            if (moved || Files.exists(target, NOFOLLOW_LINKS)) {
                try { close(); } catch (IOException cleanup) { ex.addSuppressed(cleanup); }
            } else {
                try (var paths = Files.walk(staging)) {
                    for (Path path : paths.sorted(Comparator.reverseOrder()).toList()) Files.deleteIfExists(path);
                } catch (IOException cleanup) { ex.addSuppressed(cleanup); }
            }
            throw ex;
        }
    }

    public synchronized List<TopicInfo> list() throws BrokerException {
        requireOpen();
        return topics.values().stream().map(Topic::data).toList();
    }

    public synchronized void ping() throws BrokerException { requireOpen(); }

    public TopicInfo describe(String name) throws BrokerException { return topic(name).data(); }

    public Receipt produce(String name, int requested, byte[] key, byte[] value) throws IOException {
        Topic topic = topic(name);
        int count = topic.partitions().size();
        if (requested < -1 || requested >= count)
            throw new BrokerException(Status.INVALID_PARTITION, "Invalid partition");
        if (value == null) throw new BrokerException(Status.INVALID_REQUEST, "Value is required");
        if (44L + (key == null ? 0 : key.length) + value.length > config.maxRecordBytes())
            throw new BrokerException(Status.RECORD_TOO_LARGE, "Record exceeds broker limit");
        int selected = requested >= 0 ? requested : key != null ? Math.floorMod(Arrays.hashCode(key), count)
                : topic.next().getAndUpdate(previous -> (previous + 1) % count);
        var record = topic.partitions().get(selected).append(key, value);
        return new Receipt(topic.data().name(), selected, record.offset(), record.timestampMillis());
    }

    public Batch fetch(String name, int partition, long offset, int limit, int bytes) throws IOException {
        Topic topic = topic(name);
        if (partition < 0 || partition >= topic.partitions().size())
            throw new BrokerException(Status.INVALID_PARTITION, "Invalid partition");
        if (limit < 1 || limit > config.maxFetchRecords() || bytes < 1 || bytes > config.maxFetchBytes())
            throw new BrokerException(Status.INVALID_REQUEST, "FETCH limits outside broker configuration");
        return topic.partitions().get(partition).fetch(offset, limit, bytes);
    }

    private synchronized Topic topic(String name) throws BrokerException {
        requireOpen();
        validateName(name);
        Topic topic = topics.get(key(name));
        if (topic == null) throw new BrokerException(Status.TOPIC_NOT_FOUND, "Unknown topic");
        return topic;
    }

    private void requireOpen() throws BrokerException {
        if (closed) throw new BrokerException(Status.BROKER_UNAVAILABLE, "Broker not available");
    }

    private Topic openTopic(Path directory, TopicInfo data, boolean create) throws IOException {
        Path base = directory.resolve("partitions");
        if (create) Files.createDirectory(base);
        else requireDirectory(base);
        List<Partition> opened = new ArrayList<>();
        try {
            for (int i = 0; i < data.partitions(); i++) {
                Path path = base.resolve(String.format(Locale.ROOT, "%08d", i));
                if (!create) {
                    requireDirectory(path);
                    if (!Files.isRegularFile(path.resolve("00000000000000000000.log"), NOFOLLOW_LINKS))
                        throw new IOException("Missing partition log: " + path);
                }
                opened.add(new Partition(StorageEngine.open(new StorageConfig(path, config.maxSegmentBytes(),
                        config.maxRecordBytes(), config.indexInterval(), SyncPolicy.ALWAYS, create))));
            }
            return new Topic(data, List.copyOf(opened), new AtomicInteger());
        } catch (IOException | RuntimeException ex) {
            try { closePartitions(opened); } catch (IOException cleanup) { ex.addSuppressed(cleanup); }
            throw ex;
        }
    }

    private static String key(String name) { return name.toLowerCase(Locale.ROOT); }

    static boolean validName(String name) {
        return name != null && NAME.matcher(name).matches() && !key(name).startsWith(".staging-") &&
                !name.endsWith(".") && !WINDOWS_RESERVED.matcher(name).matches();
    }

    private static void validateName(String name) throws BrokerException {
        if (!validName(name)) throw new BrokerException(Status.INVALID_TOPIC, "Invalid topic name");
    }

    private static void requireDirectory(Path path) throws IOException {
        if (!Files.isDirectory(path, NOFOLLOW_LINKS)) throw new IOException("Missing or invalid directory: " + path);
    }

    private static void closePartitions(List<Partition> partitions) throws IOException {
        IOException failure = null;
        for (Partition partition : partitions) {
            try { partition.close(); } catch (IOException ex) {
                if (failure == null) failure = ex; else failure.addSuppressed(ex);
            }
        }
        if (failure != null) throw failure;
    }

    @Override public synchronized void close() throws IOException {
        if (closed) return;
        closed = true;
        IOException failure = null;
        try { closePartitions(topics.values().stream().flatMap(t -> t.partitions().stream()).toList()); }
        catch (IOException ex) { failure = ex; }
        finally {
            try { lock.close(); } catch (IOException ex) {
                if (failure == null) failure = ex; else failure.addSuppressed(ex);
            }
        }
        if (failure != null) throw failure;
    }
}
