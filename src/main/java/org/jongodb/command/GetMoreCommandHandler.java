package org.jongodb.command;

import org.bson.BsonArray;
import org.bson.BsonDocument;
import org.bson.BsonDouble;
import org.bson.BsonInt64;
import org.bson.BsonString;
import org.bson.BsonValue;
import org.jongodb.engine.ServerErrorException;

public final class GetMoreCommandHandler implements CommandHandler {
    private static final long DEFAULT_AWAIT_MILLIS = 1_000L;
    private static final long POLL_MILLIS = 10L;

    private final CursorRegistry cursorRegistry;
    private final ChangeStreamCursors changeStreams;

    public GetMoreCommandHandler(final CursorRegistry cursorRegistry) {
        this(cursorRegistry, null);
    }

    GetMoreCommandHandler(final CursorRegistry cursorRegistry, final ChangeStreamCursors changeStreams) {
        this.cursorRegistry = cursorRegistry;
        this.changeStreams = changeStreams;
    }

    @Override
    public BsonDocument handle(final BsonDocument command) {
        final String database = readDatabase(command);
        final String collection = readRequiredString(command, "collection");
        if (collection == null) {
            return CommandErrors.typeMismatch("collection must be a string");
        }

        final BsonValue getMoreValue = command.get("getMore");
        final Long cursorId = readIntegralLong(getMoreValue);
        if (cursorId == null) {
            return CommandErrors.typeMismatch("getMore must be an integer");
        }
        if (cursorId < 0) {
            return CommandErrors.badValue("getMore must be a non-negative integer");
        }
        if (changeStreams != null && changeStreams.owns(cursorId)) {
            return changeStreams.getMore(cursorId, database + "." + collection, command);
        }

        final BsonValue batchSizeValue = command.get("batchSize");
        int batchSize = Integer.MAX_VALUE;
        if (batchSizeValue != null) {
            final Long parsedBatchSize = readIntegralLong(batchSizeValue);
            if (parsedBatchSize == null) {
                return CommandErrors.typeMismatch("batchSize must be an integer");
            }
            if (parsedBatchSize < 0 || parsedBatchSize > Integer.MAX_VALUE) {
                return CommandErrors.badValue("batchSize must be a non-negative integer");
            }
            batchSize = parsedBatchSize.intValue();
        }

        final String namespace = database + "." + collection;
        final CursorRegistry.GetMoreResult result;
        try {
            result = read(cursorId, namespace, batchSize, command.get("maxTimeMS"));
        } catch (final ServerErrorException exception) {
            return CommandExceptionMapper.fromIllegalArgument(exception);
        }
        if (!result.found()) {
            return CommandErrors.cursorNotFound(cursorId);
        }

        final BsonArray nextBatch = new BsonArray();
        for (final BsonDocument document : result.nextBatch()) {
            nextBatch.add(document);
        }

        final BsonDocument cursor = new BsonDocument()
                .append("id", new BsonInt64(result.cursorId()))
                .append("ns", new BsonString(namespace))
                .append("nextBatch", nextBatch);

        return new BsonDocument()
                .append("cursor", cursor)
                .append("ok", new BsonDouble(1.0));
    }

    private CursorRegistry.GetMoreResult read(
            final long cursorId, final String namespace, final int batchSize, final BsonValue maxTime) {
        final long started = System.nanoTime();
        while (true) {
            final CursorRegistry.GetMoreResult result = cursorRegistry.getMore(cursorId, namespace, batchSize);
            final boolean awaits = result.tail() != null && result.tail().awaitsData();
            if (result.tail() != null && !awaits && maxTime != null) {
                throw ServerErrorException.of(
                        2, "BadValue", "cannot set maxTimeMS on getMore command for a non-awaitData cursor");
            }
            final long waitMillis = maxTime != null && maxTime.isNumber()
                    ? maxTime.asNumber().longValue()
                    : DEFAULT_AWAIT_MILLIS;
            if (!awaits
                    || batchSize == 0
                    || !result.nextBatch().isEmpty()
                    || System.nanoTime() - started >= waitMillis * 1_000_000L) {
                return result;
            }
            try {
                Thread.sleep(POLL_MILLIS);
            } catch (final InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                return result;
            }
        }
    }

    private static String readDatabase(final BsonDocument command) {
        final BsonValue value = command.get("$db");
        if (value == null || !value.isString()) {
            return "test";
        }
        return value.asString().getValue();
    }

    private static String readRequiredString(final BsonDocument command, final String key) {
        final BsonValue value = command.get(key);
        if (!(value instanceof BsonString bsonString)) {
            return null;
        }
        return bsonString.getValue();
    }

    private static Long readIntegralLong(final BsonValue value) {
        if (value == null) {
            return null;
        }
        if (value.isInt32()) {
            return (long) value.asInt32().getValue();
        }
        if (value.isInt64()) {
            return value.asInt64().getValue();
        }
        if (value.isDouble()) {
            final double doubleValue = value.asDouble().getValue();
            if (!Double.isFinite(doubleValue) || Math.rint(doubleValue) != doubleValue) {
                return null;
            }
            if (doubleValue < Long.MIN_VALUE || doubleValue > Long.MAX_VALUE) {
                return null;
            }
            return (long) doubleValue;
        }
        return null;
    }
}
