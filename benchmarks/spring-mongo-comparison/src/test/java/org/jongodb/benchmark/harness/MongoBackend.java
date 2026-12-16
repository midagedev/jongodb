package org.jongodb.benchmark.harness;

import java.util.LinkedHashMap;
import java.util.Map;
import org.jongodb.server.TcpMongoServer;
import org.jongodb.spring.test.JongodbMongoDynamicPropertySupport;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.testcontainers.DockerClientFactory;
import org.testcontainers.containers.MongoDBContainer;
import org.testcontainers.utility.DockerImageName;

/**
 * The only place where the two backends differ.
 *
 * <p>Selected with {@code -Dbench.backend=jongodb|testcontainers}. Everything else (application code,
 * test classes, driver, JVM flags) is shared.
 */
public abstract class MongoBackend {
    public static final String BACKEND_PROPERTY = "bench.backend";
    public static final String IMAGE_PROPERTY = "bench.mongoImage";
    public static final String DATABASE = "bench";

    private static MongoBackend instance;

    public static synchronized MongoBackend current() {
        if (instance == null) {
            final String name = System.getProperty(BACKEND_PROPERTY, "jongodb");
            instance = switch (name) {
                case "jongodb" -> new Jongodb();
                case "testcontainers" -> new Testcontainers();
                default -> throw new IllegalArgumentException("unknown " + BACKEND_PROPERTY + ": " + name);
            };
        }
        return instance;
    }

    public abstract String name();

    /** Starts the backend if needed and returns a connection string for {@link #DATABASE}. */
    public abstract String connectionString();

    /** Wires Spring the way the README migration notes show for each backend. */
    public abstract void register(DynamicPropertyRegistry registry);

    /** Memory and CPU the backend uses outside the test JVM. Empty for in-process backends. */
    public Map<String, Object> externalResources() {
        return Map.of();
    }

    public void stop() {}

    private static final class Jongodb extends MongoBackend {
        private TcpMongoServer server;

        @Override
        public String name() {
            return "jongodb";
        }

        @Override
        public synchronized String connectionString() {
            if (server == null) {
                server = TcpMongoServer.inMemory();
                server.start();
            }
            return server.connectionString(DATABASE);
        }

        @Override
        public void register(final DynamicPropertyRegistry registry) {
            JongodbMongoDynamicPropertySupport.register(registry, DATABASE);
        }

        @Override
        public synchronized void stop() {
            if (server != null) {
                server.close();
                server = null;
            }
        }
    }

    private static final class Testcontainers extends MongoBackend {
        private MongoDBContainer container;

        @Override
        public String name() {
            return "testcontainers";
        }

        private synchronized MongoDBContainer container() {
            if (container == null) {
                final String image = System.getProperty(IMAGE_PROPERTY, "mongo:7.0");
                // Singleton-container pattern: started once per JVM and reaped by Ryuk at exit.
                container = new MongoDBContainer(DockerImageName.parse(image));
                container.start();
            }
            return container;
        }

        @Override
        public String connectionString() {
            return container().getReplicaSetUrl(DATABASE);
        }

        @Override
        public void register(final DynamicPropertyRegistry registry) {
            final MongoDBContainer mongo = container();
            registry.add("spring.data.mongodb.uri", () -> mongo.getReplicaSetUrl(DATABASE));
        }

        @Override
        public Map<String, Object> externalResources() {
            final Map<String, Object> resources = new LinkedHashMap<>();
            // cgroup v2 counters of the mongod container itself.
            resources.put("mongoContainerMemoryCurrentBytes", readCgroupLong("memory.current", null));
            resources.put("mongoContainerMemoryPeakBytes", readCgroupLong("memory.peak", null));
            resources.put("mongoContainerCpuMicros", readCgroupLong("cpu.stat", "usage_usec"));
            // Ryuk is the reaper sidecar Testcontainers starts next to every session.
            resources.put(
                    "ryukContainerMemoryBytes",
                    dockerStatsMemoryBytes("testcontainers-ryuk-" + DockerClientFactory.SESSION_ID));
            return resources;
        }

        private Long readCgroupLong(final String file, final String key) {
            try {
                final String out = container()
                        .execInContainer("cat", "/sys/fs/cgroup/" + file)
                        .getStdout()
                        .trim();
                if (key == null) {
                    return out.isEmpty() ? null : Long.valueOf(out);
                }
                for (final String line : out.split("\\R")) {
                    final String[] parts = line.trim().split("\\s+");
                    if (parts.length == 2 && parts[0].equals(key)) {
                        return Long.valueOf(parts[1]);
                    }
                }
                return null;
            } catch (final Exception e) {
                return null;
            }
        }

        private static Long dockerStatsMemoryBytes(final String containerName) {
            try {
                final Process process = new ProcessBuilder(
                                "docker", "stats", "--no-stream", "--format", "{{.MemUsage}}", containerName)
                        .redirectErrorStream(true)
                        .start();
                final String out = new String(process.getInputStream().readAllBytes()).trim();
                if (process.waitFor() != 0 || out.isEmpty()) {
                    return null;
                }
                return parseDockerSize(out.split("/")[0].trim());
            } catch (final Exception e) {
                return null;
            }
        }

        private static Long parseDockerSize(final String text) {
            final String[] units = {"GiB", "MiB", "KiB", "kB", "B"};
            final double[] factors = {1024.0 * 1024 * 1024, 1024.0 * 1024, 1024.0, 1000.0, 1.0};
            for (int i = 0; i < units.length; i++) {
                if (text.endsWith(units[i])) {
                    final String number = text.substring(0, text.length() - units[i].length());
                    return Math.round(Double.parseDouble(number) * factors[i]);
                }
            }
            return null;
        }

        @Override
        public synchronized void stop() {
            if (container != null) {
                container.stop();
                container = null;
            }
        }
    }
}
