package org.jongodb.engine;

import java.util.List;
import java.util.Map;

/** A value usable as a hash key under BSON equality and the collation of the running pipeline. */
final class AggregationKey {
    private final Object value;
    private final CollationSupport.Config collation;
    private final int hashCode;

    AggregationKey(final Object value) {
        this.value = DocumentCopies.copyAny(value);
        this.collation = AggregationExpressions.collation();
        this.hashCode = hash(this.value);
    }

    Object value() {
        return value;
    }

    private int hash(final Object item) {
        if (item instanceof String text) {
            return collation.equalityHash(text);
        }
        if (item instanceof Map<?, ?> map) {
            int hash = 1;
            for (final Map.Entry<?, ?> entry : map.entrySet()) {
                hash = 31 * (31 * hash + String.valueOf(entry.getKey()).hashCode()) + hash(entry.getValue());
            }
            return hash;
        }
        if (item instanceof List<?> list) {
            int hash = 1;
            for (final Object element : list) {
                hash = 31 * hash + hash(element);
            }
            return hash;
        }
        return AggregationExpressions.isMissing(item) ? 0 : MongoValueComparator.hash(item);
    }

    @Override
    public boolean equals(final Object other) {
        return other instanceof AggregationKey that
                && hashCode == that.hashCode
                && AggregationExpressions.valuesEqual(value, that.value);
    }

    @Override
    public int hashCode() {
        return hashCode;
    }
}
