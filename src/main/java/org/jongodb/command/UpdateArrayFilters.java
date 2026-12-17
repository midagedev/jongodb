package org.jongodb.command;

import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import org.bson.BsonArray;
import org.bson.BsonDocument;
import org.bson.BsonValue;

/** Reads the {@code arrayFilters} option; the engine checks the identifiers against the update paths. */
final class UpdateArrayFilters {
    private UpdateArrayFilters() {}

    static ParseResult parse(final BsonValue value) {
        if (value == null) {
            return new ParseResult(List.of(), null);
        }
        if (!value.isArray()) {
            return new ParseResult(List.of(), CommandErrors.typeMismatch("arrayFilters must be an array"));
        }
        final List<BsonDocument> filters = new ArrayList<>(value.asArray().size());
        for (final BsonValue item : value.asArray()) {
            if (!item.isDocument()) {
                return new ParseResult(
                        List.of(), CommandErrors.typeMismatch("arrayFilters entries must be documents"));
            }
            filters.add(item.asDocument());
        }
        return new ParseResult(List.copyOf(filters), null);
    }

    record ParseResult(List<BsonDocument> filters, BsonDocument error) {
        ParseResult {
            Objects.requireNonNull(filters, "filters");
        }

        BsonArray toBsonArray() {
            return new BsonArray(filters);
        }
    }
}
