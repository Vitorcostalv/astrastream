package io.astrastream.storage.segment;

import io.astrastream.storage.index.SparseIndex;
import java.nio.file.Path;
import java.util.Locale;

public final class Segment {
    public final long base;
    public final Path log;
    public final Path indexPath;
    public final SparseIndex index = new SparseIndex();
    public long endBytes;
    public long nextOffset;

    public Segment(Path directory, long base) {
        this.base = base;
        String stem = String.format(Locale.ROOT, "%020d", base);
        log = directory.resolve(stem + ".log");
        indexPath = directory.resolve(stem + ".index");
        nextOffset = base;
    }
}
