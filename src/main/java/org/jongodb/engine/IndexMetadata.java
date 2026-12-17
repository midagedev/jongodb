package org.jongodb.engine;

import java.util.List;
import org.bson.Document;

/** An index as the engine keeps it; {@code uniqueFieldPaths} is empty for an index that is not unique. */
record IndexMetadata(
        String name,
        Document key,
        boolean unique,
        boolean sparse,
        Document partialFilterExpression,
        Document collation,
        Long expireAfterSeconds,
        Document options,
        List<String> uniqueFieldPaths) {}
