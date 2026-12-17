package org.jongodb.engine;

import java.time.Clock;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;

/**
 * In-memory implementation of the engine store.
 */
public final class InMemoryEngineStore implements EngineStore {
    private final ConcurrentMap<Namespace, InMemoryCollectionStore> collections = new ConcurrentHashMap<>();
    private final Clock clock;
    private final ChangeEventLog changeLog;

    public InMemoryEngineStore() {
        this(Clock.systemUTC());
    }

    public InMemoryEngineStore(final Clock clock) {
        this(clock, new ChangeEventLog(clock));
    }

    private InMemoryEngineStore(final Clock clock, final ChangeEventLog changeLog) {
        this.clock = Objects.requireNonNull(clock, "clock");
        this.changeLog = changeLog;
    }

    /** Journal of this store's committed changes; {@code null} for snapshots. */
    public ChangeEventLog changeEventLog() {
        return changeLog;
    }

    @Override
    public CollectionStore collection(Namespace namespace) {
        Objects.requireNonNull(namespace, "namespace");
        return collections.computeIfAbsent(namespace, key -> attach(key, new InMemoryCollectionStore(clock)));
    }

    @Override
    public CollectionStore existingCollection(final Namespace namespace) {
        Objects.requireNonNull(namespace, "namespace");
        return collections.get(namespace);
    }

    @Override
    public boolean createCollection(
            final String database, final String collection, final CollectionStore.CollectionOptions validation) {
        final Namespace namespace = Namespace.of(database, collection);
        if (collections.containsKey(namespace)) {
            return false;
        }
        final InMemoryCollectionStore created = new InMemoryCollectionStore(clock, validation);
        return collections.putIfAbsent(namespace, attach(namespace, created)) == null;
    }

    private InMemoryCollectionStore attach(final Namespace namespace, final InMemoryCollectionStore store) {
        store.setNamespace(namespace);
        if (changeLog != null) {
            store.attachChangeLog(namespace, changeLog);
        }
        return store;
    }

    @Override
    public boolean collectionExists(final Namespace namespace) {
        Objects.requireNonNull(namespace, "namespace");
        return collections.containsKey(namespace);
    }

    @Override
    public synchronized List<String> listCollectionNames(final String database) {
        Objects.requireNonNull(database, "database");
        return collections.keySet().stream()
                .filter(namespace -> namespace.database().equals(database))
                .map(Namespace::collection)
                .sorted()
                .toList();
    }

    @Override
    public synchronized List<String> listDatabaseNames() {
        return collections.keySet().stream().map(Namespace::database).distinct().sorted().toList();
    }

    @Override
    public synchronized void renameCollection(
            final String fromDatabase,
            final String fromCollection,
            final String toDatabase,
            final String toCollection,
            final boolean dropTarget) {
        final Namespace from = Namespace.of(fromDatabase, fromCollection);
        final Namespace to = Namespace.of(toDatabase, toCollection);
        final InMemoryCollectionStore source = collections.get(from);
        if (source == null) {
            throw new IllegalArgumentException("source collection does not exist: " + fromDatabase + "." + fromCollection);
        }
        if (collections.containsKey(to) && !dropTarget) {
            throw new IllegalStateException("target namespace exists: " + toDatabase + "." + toCollection);
        }
        collections.remove(from);
        // ponytail: the change journal does not record renames; open change streams on either namespace see nothing
        collections.put(to, attach(to, source));
    }

    @Override
    public synchronized boolean dropCollection(final String database, final String collection) {
        return collections.remove(Namespace.of(database, collection)) != null;
    }

    @Override
    public synchronized int dropDatabase(final String database) {
        Objects.requireNonNull(database, "database");
        int dropped = 0;
        for (final Namespace namespace : List.copyOf(collections.keySet())) {
            if (namespace.database().equals(database) && collections.remove(namespace) != null) {
                dropped++;
            }
        }
        return dropped;
    }

    public synchronized InMemoryEngineStore snapshot() {
        final InMemoryEngineStore snapshot = new InMemoryEngineStore(clock, null);
        for (final var entry : collections.entrySet()) {
            snapshot.collections.put(entry.getKey(), entry.getValue().snapshot());
        }
        return snapshot;
    }

    public synchronized void replaceWith(final InMemoryEngineStore source) {
        Objects.requireNonNull(source, "source");
        collections.clear();
        for (final var entry : source.collections.entrySet()) {
            collections.put(entry.getKey(), attach(entry.getKey(), entry.getValue().snapshot()));
        }
    }

    /**
     * Replaces every collection with {@code source}'s contents. Per-document differences are written to the
     * change log, so change-stream consumers observe a restore as ordinary inserts, updates, and deletes.
     */
    public void restoreFrom(final InMemoryEngineStore source) {
        Objects.requireNonNull(source, "source");
        restoreStates(source.collectionStatesSnapshot());
    }

    synchronized void restoreStates(final Map<Namespace, InMemoryCollectionStore.CollectionState> target) {
        for (final Namespace namespace : List.copyOf(collections.keySet())) {
            if (!target.containsKey(namespace)) {
                final InMemoryCollectionStore dropped = collections.get(namespace);
                dropped.replaceState(new InMemoryCollectionStore.CollectionState(
                        List.of(), dropped.listIndexes(), dropped.options()));
                collections.remove(namespace);
            }
        }
        for (final var entry : target.entrySet()) {
            collections.computeIfAbsent(entry.getKey(), key -> attach(key, new InMemoryCollectionStore(clock)))
                    .replaceState(entry.getValue());
        }
    }

    Map<Namespace, InMemoryCollectionStore.CollectionState> statesForExport() {
        return collectionStatesSnapshot();
    }

    /** Applies what a transaction changed, all of it or nothing: fails if another write changed the same documents. */
    public synchronized void mergeTransactionSnapshot(
            final InMemoryEngineStore baselineSnapshot, final InMemoryEngineStore transactionSnapshot) {
        Objects.requireNonNull(baselineSnapshot, "baselineSnapshot");
        Objects.requireNonNull(transactionSnapshot, "transactionSnapshot");
        commit(
                List.copyOf(transactionSnapshot.collections.keySet()).iterator(),
                baselineSnapshot,
                transactionSnapshot,
                new ArrayList<>());
    }

    /** Takes the lock of one collection after the other, so that all are held once the last one is checked. */
    private void commit(
            final Iterator<Namespace> remaining,
            final InMemoryEngineStore baselineSnapshot,
            final InMemoryEngineStore transactionSnapshot,
            final List<Runnable> prepared) {
        if (!remaining.hasNext()) {
            prepared.forEach(Runnable::run);
            return;
        }
        final Namespace namespace = remaining.next();
        final InMemoryCollectionStore transaction = transactionSnapshot.collections.get(namespace);
        final InMemoryCollectionStore known = baselineSnapshot.collections.get(namespace);
        if (known != null && transaction.isUnchangedFrom(known)) {
            commit(remaining, baselineSnapshot, transactionSnapshot, prepared);
            return;
        }
        final InMemoryCollectionStore baseline = known == null ? new InMemoryCollectionStore(clock) : known;
        final boolean created = !collections.containsKey(namespace);
        final InMemoryCollectionStore live = collections.computeIfAbsent(
                namespace, key -> attach(key, new InMemoryCollectionStore(clock, transaction.options())));
        synchronized (live) {
            try {
                prepared.add(live.prepareCommit(baseline, transaction));
                commit(remaining, baselineSnapshot, transactionSnapshot, prepared);
            } catch (final RuntimeException conflict) {
                live.cancelCommit();
                if (created && live.isEmpty()) {
                    collections.remove(namespace, live);
                }
                throw conflict;
            }
        }
    }

    private synchronized Map<Namespace, InMemoryCollectionStore.CollectionState> collectionStatesSnapshot() {
        final Map<Namespace, InMemoryCollectionStore.CollectionState> states = new LinkedHashMap<>();
        for (final var entry : collections.entrySet()) {
            states.put(entry.getKey(), entry.getValue().snapshotState());
        }
        return states;
    }
}
