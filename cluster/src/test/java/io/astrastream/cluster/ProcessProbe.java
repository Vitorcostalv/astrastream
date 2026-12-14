package io.astrastream.cluster;

import java.util.concurrent.CountDownLatch;

public final class ProcessProbe {
    private ProcessProbe() { }
    public static void main(String[] args) throws Exception {
        int hit = Integer.parseInt(args[0]);
        try (var node = new ClusterNode(ClusterMain.fromEnvironment(System.getenv()),
                (from, to, group, request, transport) -> transport.send(), offset -> {
                    if (offset == hit) {
                        System.out.println("QUORUM_AND_APPLICATION " + offset);
                        try { new CountDownLatch(1).await(); }
                        catch (InterruptedException ex) { Thread.currentThread().interrupt(); }
                    }
                })) {
            System.out.println("READY " + node.port());
            new CountDownLatch(1).await();
        }
    }
}
