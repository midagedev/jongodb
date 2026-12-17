package org.jongodb.command;

import java.util.ArrayList;
import java.util.List;
import org.bson.BsonArray;
import org.bson.BsonBoolean;
import org.bson.BsonDocument;
import org.bson.BsonDouble;
import org.bson.BsonInt32;
import org.bson.BsonString;
import org.bson.BsonValue;
import org.jongodb.engine.DuplicateKeyException;
import org.jongodb.engine.InMemoryCollectionStore;

public final class CreateIndexesCommandHandler implements CommandHandler {
    private final CommandStore store;

    public CreateIndexesCommandHandler(final CommandStore store) {
        this.store = store;
    }

    @Override
    public BsonDocument handle(final BsonDocument command) {
        final String database = readDatabase(command);
        final String collection = readRequiredString(command, "createIndexes");
        if (collection == null) {
            return CommandErrors.typeMismatch("createIndexes must be a string");
        }

        final BsonValue indexesValue = command.get("indexes");
        if (indexesValue == null || !indexesValue.isArray()) {
            return CommandErrors.typeMismatch("indexes must be an array");
        }

        final BsonArray indexesArray = indexesValue.asArray();
        if (indexesArray.isEmpty()) {
            return CommandErrors.badValue("indexes must not be empty");
        }

        final List<CommandStore.IndexRequest> indexes = new ArrayList<>(indexesArray.size());
        for (final BsonValue value : indexesArray) {
            if (!value.isDocument()) {
                return CommandErrors.typeMismatch("all entries in indexes must be BSON documents");
            }

            final IndexSpecification index = IndexSpecification.parse(
                    value.asDocument(), CommandErrors.truthy(command.get("ignoreUnknownIndexOptions")));
            if (index.error() != null) {
                return index.error();
            }
            indexes.add(index.request());
        }

        final CommandStore.CreateIndexesResult result;
        try {
            result = store.createIndexes(database, collection, List.copyOf(indexes));
        } catch (final DuplicateKeyException exception) {
            return CommandErrors.duplicateKey(exception.getMessage());
        } catch (final InMemoryCollectionStore.IndexConflictException exception) {
            if (exception.code() == 86) {
                return CommandErrors.indexKeySpecsConflict(exception.getMessage());
            }
            return CommandErrors.indexOptionsConflict(exception.getMessage());
        } catch (final IllegalArgumentException exception) {
            return CommandExceptionMapper.fromIllegalArgument(exception);
        }

        final BsonDocument response = new BsonDocument()
                .append("numIndexesBefore", new BsonInt32(result.numIndexesBefore()))
                .append("numIndexesAfter", new BsonInt32(result.numIndexesAfter()));
        if (result.numIndexesBefore() == result.numIndexesAfter()) {
            response.append("note", new BsonString("all indexes already exist"));
        } else {
            response.append(
                    "createdCollectionAutomatically", BsonBoolean.valueOf(result.createdCollectionAutomatically()));
        }
        response.append("ok", new BsonDouble(1.0));
        final BsonValue commitQuorum = command.get("commitQuorum");
        response.append(
                "commitQuorum",
                commitQuorum == null ? new BsonString("votingMembers") : commitQuorum);
        return response;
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
}
