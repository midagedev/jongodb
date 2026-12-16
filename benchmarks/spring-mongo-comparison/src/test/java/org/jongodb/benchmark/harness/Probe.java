package org.jongodb.benchmark.harness;

import com.mongodb.client.MongoClient;
import java.io.IOException;
import java.lang.management.ManagementFactory;
import java.lang.management.MemoryPoolMXBean;
import java.lang.management.MemoryType;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.LinkedHashMap;
import java.util.Map;
import org.bson.Document;

/** Shared helpers for the three probe entry points. */
final class Probe {
    private Probe() {}

    static long jvmStartEpochMillis() {
        return ManagementFactory.getRuntimeMXBean().getStartTime();
    }

    static long millisSinceJvmStart() {
        return System.currentTimeMillis() - jvmStartEpochMillis();
    }

    static long heapPeakBytes() {
        long total = 0;
        for (final MemoryPoolMXBean pool : ManagementFactory.getMemoryPoolMXBeans()) {
            if (pool.getType() == MemoryType.HEAP && pool.getPeakUsage() != null) {
                total += pool.getPeakUsage().getUsed();
            }
        }
        return total;
    }

    static long heapUsedAfterGcBytes() {
        System.gc();
        return ManagementFactory.getMemoryMXBean().getHeapMemoryUsage().getUsed();
    }

    static int loadedClassCount() {
        return ManagementFactory.getClassLoadingMXBean().getLoadedClassCount();
    }

    static int liveThreadCount() {
        return ManagementFactory.getThreadMXBean().getThreadCount();
    }

    static boolean sampleResources() {
        return Boolean.getBoolean("bench.sampleResources");
    }

    static Map<String, Object> serverInfo(final MongoClient client) {
        final Document buildInfo = client.getDatabase("admin").runCommand(new Document("buildInfo", 1));
        final Map<String, Object> info = new LinkedHashMap<>();
        info.put("serverVersion", buildInfo.getString("version"));
        return info;
    }

    static void emit(final Map<String, Object> result) throws IOException {
        final String json = Json.write(result);
        final String target = System.getProperty("bench.resultFile");
        if (target == null) {
            System.out.println(json);
        } else {
            Files.writeString(Path.of(target), json);
        }
    }
}
