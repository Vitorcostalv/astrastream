package io.astrastream.storage.recovery;

import io.astrastream.storage.codec.RecordCodec;
import io.astrastream.storage.config.StorageConfig;
import io.astrastream.storage.exception.CorruptLogException;
import io.astrastream.storage.index.SparseIndex.Entry;
import io.astrastream.storage.segment.Segment;

import java.io.EOFException;
import java.io.IOException;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;

import static java.nio.file.LinkOption.NOFOLLOW_LINKS;
import static java.nio.file.StandardOpenOption.*;

public final class LogRecovery {
    private LogRecovery() { }

    public static List<Segment> scan(StorageConfig config) throws IOException {
        List<Path> files;
        try (var dir = Files.list(config.directory())) {
            files = dir.filter(path -> path.getFileName().toString().endsWith(".log"))
                    .sorted(Comparator.comparing(Path::getFileName)).toList();
        }
        List<Segment> segments = new ArrayList<>();
        long expected = 0;
        for (int i = 0; i < files.size(); i++) {
            Path file = files.get(i);
            String name = file.getFileName().toString();
            if (!name.matches("[0-9]{20}\\.log") || !Files.isRegularFile(file, NOFOLLOW_LINKS))
                throw new CorruptLogException("Invalid segment file: " + name);
            long base;
            try { base = Long.parseLong(name.substring(0, 20)); }
            catch (NumberFormatException ex) { throw new CorruptLogException("Invalid segment base: " + name, ex); }
            if (base != expected) throw new CorruptLogException("Unexpected segment base: " + name + "; expected " + expected);
            Segment segment = new Segment(config.directory(), base);
            scanSegment(segment, i == files.size() - 1, config);
            expected = segment.nextOffset;
            segments.add(segment);
        }
        for (Segment segment : segments) {
            if (Files.exists(segment.indexPath, NOFOLLOW_LINKS) &&
                    !Files.isRegularFile(segment.indexPath, NOFOLLOW_LINKS))
                throw new CorruptLogException("Not a regular index file: " + segment.indexPath);
            segment.index.ensureOnDisk(segment.indexPath);
        }
        return segments;
    }

    private static void scanSegment(Segment segment, boolean active, StorageConfig config) throws IOException {
        try (FileChannel channel = active ? FileChannel.open(segment.log, READ, WRITE) :
                FileChannel.open(segment.log, READ)) {
            long end = channel.size();
            if (end == 0 && !active) throw new CorruptLogException("Empty sealed segment: " + segment.log);
            long pos = 0;
            long offset = segment.base;
            while (pos < end) {
                try {
                    if (offset == Long.MAX_VALUE) throw new CorruptLogException("Offset space exhausted");
                    var decoded = RecordCodec.decode(channel, pos, end, config.maxRecordBytes(), offset);
                    if ((offset - segment.base) % config.indexInterval() == 0)
                        segment.index.add(new Entry(offset, pos));
                    offset++;
                    pos += decoded.size();
                } catch (EOFException ex) {
                    if (!active) throw contextual(segment, pos, ex);
                    channel.truncate(pos);
                    channel.force(true);
                    break;
                } catch (CorruptLogException ex) {
                    throw contextual(segment, pos, ex);
                }
            }
            segment.endBytes = pos;
            segment.nextOffset = offset;
        }
    }

    private static CorruptLogException contextual(Segment segment, long pos, IOException ex) {
        return new CorruptLogException(segment.log.getFileName() + " at byte " + pos + ": " + ex.getMessage(), ex);
    }
}
