package io.astrastream.storage;

import io.astrastream.storage.api.StorageEngine;
import io.astrastream.storage.config.StorageConfig;
import io.astrastream.storage.exception.StoreLockedException;

import java.nio.charset.StandardCharsets;
import java.nio.file.Path;

public final class StorageProcessProbe {
    private StorageProcessProbe() { }

    public static void main(String[] args) throws Exception {
        try (var store = StorageEngine.open(StorageConfig.defaults(Path.of(args[0])))) {
            for (int i = 0; i < 12; i++) {
                long offset = store.append(null, ("event-" + i).getBytes(StandardCharsets.UTF_8));
                System.out.println("ACK " + offset);
                System.out.flush();
            }
            Thread.sleep(60_000);
        } catch (StoreLockedException ex) {
            System.out.println("LOCKED");
            System.exit(17);
        }
    }
}
