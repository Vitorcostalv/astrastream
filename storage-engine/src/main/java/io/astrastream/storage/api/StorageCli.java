package io.astrastream.storage.api;

import io.astrastream.storage.config.StorageConfig;

import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.HexFormat;

public final class StorageCli {
    private StorageCli() { }

    public static void main(String[] args) {
        if (args.length < 2) {
            System.err.println("Usage: <directory> append <text> | <directory> read <offset> | <directory> scan <offset> <limit>");
            System.exit(2);
        }
        try {
            int expected = switch (args[1]) {
                case "append", "read" -> 3;
                case "scan" -> 4;
                default -> throw new IllegalArgumentException("Unknown command: " + args[1]);
            };
            if (args.length != expected) throw new IllegalArgumentException("Wrong number of arguments");
            try (StorageEngine store = StorageEngine.open(StorageConfig.defaults(Path.of(args[0])))) {
                switch (args[1]) {
                    case "append" -> System.out.println("offset=" + store.append(null, args[2].getBytes(StandardCharsets.UTF_8)));
                    case "read" -> System.out.println(store.read(Long.parseLong(args[2])).map(StorageCli::display).orElse("record not found"));
                    case "scan" -> store.readFrom(Long.parseLong(args[2]), Integer.parseInt(args[3]))
                            .forEach(record -> System.out.println(display(record)));
                    default -> throw new AssertionError(args[1]);
                }
            }
        } catch (Exception ex) {
            System.err.println(ex.getMessage());
            System.exit(1);
        }
    }

    private static String display(StoredRecord record) {
        return "offset=" + record.offset() + " timestamp=" + record.timestampMillis() +
                " valueHex=" + HexFormat.of().formatHex(record.value());
    }
}
