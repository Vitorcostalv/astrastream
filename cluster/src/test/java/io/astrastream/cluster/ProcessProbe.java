package io.astrastream.cluster;

import java.util.concurrent.CountDownLatch;

public final class ProcessProbe {
    private ProcessProbe() { }
    public static void main(String[] args) throws Exception {
        Thread.setDefaultUncaughtExceptionHandler((thread, error) -> {
            System.err.println("Uncaught exception in " + thread.getName());
            error.printStackTrace(System.err);
        });
        int hit = Integer.parseInt(args[0]);
        String stageToPause = args.length >= 2 ? args[1] : "";
        // The crash matrix uses one partition and arms only the selected child, after election.
        var arm = java.nio.file.Path.of(System.getenv("ASTRA_DATA")).resolve("test-crash-arm");
        var faultRoot = arm.getParent().getParent();
        var config = ClusterMain.fromEnvironment(System.getenv());
        boolean control = stageToPause.equals("TRACE_CONTROL");
        boolean load = !control && args.length >= 3 && args[2].equals("load");
        if (load) {
            // Avoid making this storage/load check a subsecond scheduling test on shared CI runners.
            config = new ClusterConfig(config.node(), config.publicHost(), config.publicPort(), config.peerBind(),
                    config.peers(), config.directory(), config.topics(), config.secret(),
                    new ClusterConfig.Timing(35, 1500, 3000, 1000, 8000));
        }
        boolean gate = stageToPause.equals("PARTITION_GATE");
        var transportErrors = new java.util.concurrent.ConcurrentHashMap<String, java.util.concurrent.atomic.AtomicInteger>();
        try (var diagnostic = load ? new ProcessDiagnostics(config.directory()) : null;
                var trace = (load || control) ? new HeartbeatTrace(config.directory(), control) : null;
                var node = new ClusterNode(config,
                (from, to, group, request, transport) -> {
                    if (gate && (java.nio.file.Files.exists(faultRoot.resolve("test-isolate-" + from))
                            || java.nio.file.Files.exists(faultRoot.resolve("test-isolate-" + to))))
                        throw new java.io.IOException("Test RPC partition");
                    try {
                        return diagnostic == null ? transport.send() : diagnostic.exchange(to, group, request, transport);
                    } catch (java.io.IOException ex) {
                        String label = ex.getClass().getSimpleName() + ": " + ex.getMessage();
                        int count = transportErrors.computeIfAbsent(label,
                                ignored -> new java.util.concurrent.atomic.AtomicInteger()).incrementAndGet();
                        if (count == 1 || count % 250 == 0)
                            System.out.printf("%s peer failure %d -> %d group=%d count=%d %s%n",
                                    java.time.Instant.now(), from, to, group, count, label);
                        throw ex;
                    }
                }, offset -> {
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
                }, trace == null ? ClusterTrace.NONE : trace)) {
            if (trace != null) trace.attach(node);
            System.out.printf("PROCESS pid=%d java=%s os=%s osVersion=%s cpus=%d peer=%d%n",
                    ProcessHandle.current().pid(), System.getProperty("java.runtime.version"),
                    System.getProperty("os.name"), System.getProperty("os.version"),
                    Runtime.getRuntime().availableProcessors(), config.peers().get(config.node()).getPort());
            System.out.println("READY " + node.port());
            new CountDownLatch(1).await();
        }
    }
}
