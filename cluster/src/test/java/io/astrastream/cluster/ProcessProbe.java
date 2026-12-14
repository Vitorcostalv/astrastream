package io.astrastream.cluster;

import java.util.concurrent.CountDownLatch;

public final class ProcessProbe {
    private ProcessProbe() { }
    public static void main(String[] args) throws Exception {
        int hit = Integer.parseInt(args[0]);
        String stageToPause = args.length == 2 ? args[1] : "";
        // The crash matrix uses one partition and arms only the selected child, after election.
        var arm = java.nio.file.Path.of(System.getenv("ASTRA_DATA")).resolve("test-crash-arm");
        try (var node = new ClusterNode(ClusterMain.fromEnvironment(System.getenv()),
                (from, to, group, request, transport) -> transport.send(), offset -> {
                    if (offset == hit) {
                        System.out.println("QUORUM_AND_APPLICATION " + offset);
                        try { new CountDownLatch(1).await(); }
                        catch (InterruptedException ex) { Thread.currentThread().interrupt(); }
                    }
                }, (stage, index) -> {
                    if (!stage.name().equals(stageToPause)) return;
                    try {
                        if (java.nio.file.Files.exists(arm)
                                && index == Long.parseLong(java.nio.file.Files.readString(arm))) {
                            System.out.println("CHECKPOINT " + stage + " " + index);
                            new CountDownLatch(1).await();
                        }
                    } catch (java.io.IOException ex) {
                        throw new java.io.UncheckedIOException(ex);
                    } catch (InterruptedException ex) {
                        Thread.currentThread().interrupt();
                    }
                })) {
            System.out.println("READY " + node.port());
            new CountDownLatch(1).await();
        }
    }
}
