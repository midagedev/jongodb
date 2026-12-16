package org.jongodb.benchmark.harness;

import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoClients;
import java.util.LinkedHashMap;
import java.util.Map;
import org.bson.Document;

/**
 * Cold start in a fresh JVM: start the backend, open a driver connection, get the first {@code ping}
 * reply. One sample per process, so class loading and JIT warm-up are part of the number.
 */
public final class StartupProbe {
    private StartupProbe() {}

    public static void main(final String[] args) throws Exception {
        final MongoBackend backend = MongoBackend.current();

        // Resource runs take a heap baseline first; timing runs skip it so the forced GC costs nothing.
        final boolean sample = Probe.sampleResources();
        final long heapBefore = sample ? Probe.heapUsedAfterGcBytes() : 0;
        final int classesBefore = Probe.loadedClassCount();
        final int threadsBefore = Probe.liveThreadCount();

        final long startNanos = System.nanoTime();
        final String uri = backend.connectionString();
        final long backendReadyNanos = System.nanoTime();
        final Map<String, Object> serverInfo;
        final long firstPingNanos;
        final long jvmToFirstPingMillis;
        final Map<String, Object> result = new LinkedHashMap<>();
        try (MongoClient client = MongoClients.create(uri)) {
            client.getDatabase(MongoBackend.DATABASE).runCommand(new Document("ping", 1));
            firstPingNanos = System.nanoTime();
            jvmToFirstPingMillis = Probe.millisSinceJvmStart();
            serverInfo = Probe.serverInfo(client);
            if (sample) {
                // Measured while the backend and one driver connection are still up, with no data stored.
                result.put("classesLoadedByStartup", Probe.loadedClassCount() - classesBefore);
                result.put("threadsAddedByStartup", Probe.liveThreadCount() - threadsBefore);
                result.put("heapAddedByStartupBytes", Probe.heapUsedAfterGcBytes() - heapBefore);
                result.putAll(backend.externalResources());
            }
        }

        result.put("backend", backend.name());
        result.put("backendStartMillis", (backendReadyNanos - startNanos) / 1_000_000.0);
        result.put("startToFirstPingMillis", (firstPingNanos - startNanos) / 1_000_000.0);
        result.put("jvmStartToFirstPingMillis", jvmToFirstPingMillis);
        result.putAll(serverInfo);
        Probe.emit(result);
        System.exit(0);
    }
}
