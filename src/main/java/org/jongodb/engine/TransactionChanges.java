package org.jongodb.engine;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.bson.Document;

/**
 * What a transaction did to one collection. A stored document is never modified, only replaced, and a snapshot shares
 * the documents of its source, so a document that is still the same object did not change.
 */
final class TransactionChanges {
    /** {@code before} is null for an inserted document, {@code after} for a deleted one. */
    record Change(Document before, Document after) {}

    private TransactionChanges() {}

    /** The changes in collection order, the inserted documents last. */
    static List<Change> between(final List<Document> baseline, final List<Document> transaction) {
        // A collection replaces documents in place and appends new ones, so both lists have the same order.
        final List<Change> changes = new ArrayList<>();
        int next = 0;
        for (final Document before : baseline) {
            final Document candidate = next < transaction.size() ? transaction.get(next) : null;
            if (candidate == before) {
                next++;
            } else if (candidate != null && sameId(before, candidate)) {
                changes.add(new Change(before, candidate));
                next++;
            } else {
                changes.add(new Change(before, null));
            }
        }
        if (next == transaction.size()) {
            return changes;
        }
        return withInserted(changes, transaction.subList(next, transaction.size()));
    }

    /** A document that was deleted and inserted again with the same {@code _id} counts as changed. */
    private static List<Change> withInserted(final List<Change> changes, final List<Document> inserted) {
        final Map<Object, Integer> deleted = new LinkedHashMap<>();
        for (int index = 0; index < changes.size(); index++) {
            if (changes.get(index).after() == null) {
                deleted.put(idKey(changes.get(index).before()), index);
            }
        }
        final List<Change> result = new ArrayList<>(changes);
        for (final Document after : inserted) {
            final Integer index = deleted.remove(idKey(after));
            if (index == null) {
                result.add(new Change(null, after));
            } else {
                result.set(index, new Change(changes.get(index).before(), after));
            }
        }
        result.removeIf(change -> change.before() == change.after());
        return result;
    }

    private static boolean sameId(final Document left, final Document right) {
        return left.containsKey("_id") && idKey(left).equals(idKey(right));
    }

    private static Object idKey(final Document document) {
        return document.containsKey("_id") ? new Document("_id", document.get("_id")).toJson() : new Object();
    }
}
