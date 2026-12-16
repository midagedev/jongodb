package org.jongodb.benchmark.harness;

import static com.mongodb.client.model.Filters.and;
import static com.mongodb.client.model.Filters.eq;
import static com.mongodb.client.model.Filters.gte;

import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoClients;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.model.Accumulators;
import com.mongodb.client.model.Aggregates;
import com.mongodb.client.model.Indexes;
import com.mongodb.client.model.Sorts;
import com.mongodb.client.model.Updates;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.function.IntConsumer;
import org.bson.Document;

/**
 * Single-operation latency through the official sync driver, one client, one thread.
 *
 * <p>Each operation runs {@code bench.warmupOps} unmeasured iterations and then {@code bench.measuredOps}
 * measured ones against a collection preloaded with {@code bench.collectionSize} documents.
 */
public final class OperationProbe {
    private static final String[] STATUSES = {"NEW", "PAID", "SHIPPED", "CANCELLED"};

    private OperationProbe() {}

    public static void main(final String[] args) throws Exception {
        final int collectionSize = Integer.getInteger("bench.collectionSize", 1_000);
        final int warmupOps = Integer.getInteger("bench.warmupOps", 500);
        final int measuredOps = Integer.getInteger("bench.measuredOps", 2_000);
        final int customers = Math.max(10, collectionSize / 20);

        final MongoBackend backend = MongoBackend.current();
        final Map<String, Object> result = new LinkedHashMap<>();
        result.put("backend", backend.name());
        result.put("collectionSize", collectionSize);
        result.put("warmupOps", warmupOps);
        result.put("measuredOps", measuredOps);

        try (MongoClient client = MongoClients.create(backend.connectionString())) {
            result.putAll(Probe.serverInfo(client));
            final MongoCollection<Document> orders =
                    client.getDatabase(MongoBackend.DATABASE).getCollection("orders");
            orders.drop();
            orders.createIndex(Indexes.ascending("customerId"));

            final boolean sample = Probe.sampleResources();
            final long heapBeforeSeed = sample ? Probe.heapUsedAfterGcBytes() : 0;
            final Map<String, Object> externalBeforeSeed = sample ? backend.externalResources() : Map.of();

            final long seedStart = System.nanoTime();
            final List<Document> batch = new ArrayList<>();
            for (int i = 0; i < collectionSize; i++) {
                batch.add(order(i, customers));
                if (batch.size() == 1_000) {
                    orders.insertMany(batch);
                    batch.clear();
                }
            }
            if (!batch.isEmpty()) {
                orders.insertMany(batch);
            }
            result.put("seedMillis", (System.nanoTime() - seedStart) / 1_000_000.0);
            if (sample) {
                // Where the documents live: test JVM heap for jongodb, the container for mongod.
                result.put("heapAddedBySeedBytes", Probe.heapUsedAfterGcBytes() - heapBeforeSeed);
                final Object before = externalBeforeSeed.get("mongoContainerMemoryCurrentBytes");
                final Object after = backend.externalResources().get("mongoContainerMemoryCurrentBytes");
                if (before instanceof Long b && after instanceof Long a) {
                    result.put("mongoContainerMemoryAddedBySeedBytes", a - b);
                }
            }

            final Map<String, Object> operations = new LinkedHashMap<>();
            final int[] nextId = {collectionSize};
            operations.put(
                    "insertOne",
                    measure(warmupOps, measuredOps, i -> orders.insertOne(order(nextId[0]++, customers))));
            operations.put(
                    "findById",
                    measure(warmupOps, measuredOps, i -> orders.find(eq("_id", (i * 7919) % collectionSize))
                            .first()));
            operations.put(
                    "findByIndexedField",
                    measure(warmupOps, measuredOps, i -> orders.find(eq("customerId", "c" + (i % customers)))
                            .into(new ArrayList<>())));
            operations.put(
                    "findByUnindexedFieldSortLimit",
                    measure(warmupOps, measuredOps, i -> orders.find(
                                    and(eq("status", STATUSES[i % STATUSES.length]), gte("totalCents", 5_000)))
                            .sort(Sorts.descending("totalCents"))
                            .limit(20)
                            .into(new ArrayList<>())));
            operations.put(
                    "updateOne",
                    measure(
                            warmupOps,
                            measuredOps,
                            i -> orders.updateOne(
                                    eq("_id", (i * 7919) % collectionSize),
                                    Updates.combine(Updates.set("status", "PAID"), Updates.inc("version", 1)))));
            operations.put(
                    "aggregateMatchGroup",
                    measure(warmupOps, measuredOps, i -> orders.aggregate(Arrays.asList(
                                    Aggregates.match(eq("status", STATUSES[i % STATUSES.length])),
                                    Aggregates.group(
                                            "$customerId",
                                            Accumulators.sum("revenue", "$totalCents"),
                                            Accumulators.sum("orders", 1)),
                                    Aggregates.sort(Sorts.descending("revenue")),
                                    Aggregates.limit(10)))
                            .into(new ArrayList<>())));
            operations.put(
                    "deleteOne",
                    measure(warmupOps, measuredOps, i -> orders.deleteOne(eq("_id", collectionSize + i))));
            result.put("operations", operations);
        }
        Probe.emit(result);
        System.exit(0);
    }

    private static Document order(final int id, final int customers) {
        return new Document("_id", id)
                .append("orderNumber", "ORD-" + id)
                .append("customerId", "c" + (id % customers))
                .append("status", STATUSES[id % STATUSES.length])
                .append("totalCents", 1_000L + (id * 37L) % 20_000L)
                .append("version", 0)
                .append(
                        "lines",
                        List.of(
                                new Document("sku", "sku-" + (id % 50)).append("quantity", 1 + id % 3),
                                new Document("sku", "sku-" + ((id + 7) % 50)).append("quantity", 1)))
                .append("tags", List.of("t" + (id % 5), "t" + (id % 11)));
    }

    private static Map<String, Object> measure(final int warmupOps, final int measuredOps, final IntConsumer op) {
        for (int i = 0; i < warmupOps; i++) {
            op.accept(i);
        }
        final long[] nanos = new long[measuredOps];
        for (int i = 0; i < measuredOps; i++) {
            final long start = System.nanoTime();
            op.accept(warmupOps + i);
            nanos[i] = System.nanoTime() - start;
        }
        Arrays.sort(nanos);
        final Map<String, Object> stats = new LinkedHashMap<>();
        stats.put("p50Micros", percentile(nanos, 0.50) / 1_000.0);
        stats.put("p95Micros", percentile(nanos, 0.95) / 1_000.0);
        stats.put("p99Micros", percentile(nanos, 0.99) / 1_000.0);
        stats.put("meanMicros", Arrays.stream(nanos).average().orElse(0) / 1_000.0);
        return stats;
    }

    private static long percentile(final long[] sorted, final double quantile) {
        final int index = (int) Math.ceil(quantile * sorted.length) - 1;
        return sorted[Math.max(0, Math.min(sorted.length - 1, index))];
    }
}
