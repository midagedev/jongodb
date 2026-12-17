package org.jongodb.command;

import java.util.Set;
import java.util.function.UnaryOperator;
import org.bson.BsonArray;
import org.bson.BsonDocument;
import org.bson.BsonInt32;
import org.bson.BsonValue;
import org.jongodb.engine.CollationSupport;

/**
 * What the options of a collection change about a command that names it: a view refuses everything except reads, and
 * a default collation applies to commands that bring none.
 */
final class CollectionRules {
    private static final Set<String> READS = Set.of("find", "aggregate", "count", "countdocuments", "distinct");
    private static final Set<String> STATEMENT_WRITES = Set.of("insert", "update", "delete");
    private static final Set<String> OTHERS = Set.of(
            "findandmodify", "findoneandupdate", "findoneandreplace", "replaceone", "bulkwrite", "createindexes",
            "listindexes", "dropindexes", "collstats", "converttocapped");
    private static final Set<String> COLLECTION_STAGES = Set.of("$changeStream", "$collStats", "$indexStats");
    private static final Set<String> FIND_PROJECTION_OPERATORS = Set.of("$elemMatch", "$meta");

    private CollectionRules() {}

    /** Either the command to run or the error that answers it. */
    record Result(BsonDocument command, BsonDocument error) {}

    static Result apply(final CommandStore store, final String commandName, final BsonDocument command) {
        final boolean known =
                READS.contains(commandName) || STATEMENT_WRITES.contains(commandName) || OTHERS.contains(commandName);
        final BsonValue target = command.get(command.getFirstKey());
        if (!known || !target.isString()) {
            return new Result(command, null);
        }
        final String database = CommandCanonicalizer.readDatabase(command);
        final String collection = target.asString().getValue();
        final CommandStore.CollectionOptions options = store.collectionOptions(database, collection);
        if (options == null || options.storage().isEmpty()) {
            return new Result(command, null);
        }
        final BsonDocument collation = options.storage().getDocument("collation", null);
        if (options.isView()) {
            final BsonDocument error = viewError(commandName, command, database + "." + collection, collation);
            if (error != null) {
                return new Result(null, error);
            }
        }
        return new Result(collation == null ? command : withDefaultCollation(commandName, command, collation), null);
    }

    private static BsonDocument viewError(
            final String commandName, final BsonDocument command, final String namespace, final BsonDocument collation) {
        final BsonDocument notSupported = notSupportedOnView("Namespace " + namespace + " is a view, not a collection");
        if (STATEMENT_WRITES.contains(commandName)) {
            return failedStatements(commandName, command, notSupported);
        }
        if (!READS.contains(commandName) || COLLECTION_STAGES.contains(firstStage(command))) {
            return notSupported;
        }
        if (command.containsKey("collation") && !sameCollation(command.get("collation"), collation)) {
            return CommandErrors.error(
                    "Cannot override a view's default collation", 167, "OptionNotSupportedOnView");
        }
        // The server turns a find on a view into an aggregation, whose $project knows fewer operators.
        if (commandName.equals("find") && command.isDocument("projection")) {
            for (final var field : command.getDocument("projection").entrySet()) {
                if (field.getKey().endsWith(".$")) {
                    return CommandErrors.location(
                            31324,
                            "Invalid $project :: caused by :: Cannot use positional projection in aggregation projection");
                }
                if (field.getValue().isDocument()
                        && !field.getValue().asDocument().isEmpty()
                        && FIND_PROJECTION_OPERATORS.contains(field.getValue().asDocument().getFirstKey())) {
                    return CommandErrors.error(
                            "Invalid $project :: caused by :: Cannot use "
                                    + field.getValue().asDocument().getFirstKey() + " in this context",
                            168,
                            "InvalidPipelineOperator");
                }
            }
        }
        return null;
    }

    static BsonDocument notSupportedOnView(final String message) {
        return CommandErrors.error(message, 166, "CommandNotSupportedOnView");
    }

    private static String firstStage(final BsonDocument command) {
        final BsonValue pipeline = command.get("pipeline");
        return pipeline != null
                        && pipeline.isArray()
                        && !pipeline.asArray().isEmpty()
                        && pipeline.asArray().get(0).isDocument()
                        && !pipeline.asArray().get(0).asDocument().isEmpty()
                ? pipeline.asArray().get(0).asDocument().getFirstKey()
                : "";
    }

    private static BsonDocument failedStatements(
            final String commandName, final BsonDocument command, final BsonDocument error) {
        final String statements = commandName.equals("insert") ? "documents" : commandName + "s";
        final boolean ordered = !command.isBoolean("ordered") || command.getBoolean("ordered").getValue();
        final int failed = ordered || !command.isArray(statements) ? 1 : command.getArray(statements).size();
        final BsonArray writeErrors = new BsonArray();
        for (int index = 0; index < failed; index++) {
            writeErrors.add(CommandErrors.writeError(index, error));
        }
        final BsonDocument response = new BsonDocument("n", new BsonInt32(0));
        if (commandName.equals("update")) {
            response.append("nModified", new BsonInt32(0));
        }
        return AdminCommandSupport.ok(response.append("writeErrors", writeErrors));
    }

    private static boolean sameCollation(final BsonValue given, final BsonDocument defaults) {
        return given.isDocument()
                && CollationSupport.describe(given.asDocument())
                        .equals(CollationSupport.describe(defaults == null ? new BsonDocument() : defaults));
    }

    private static BsonDocument withDefaultCollation(
            final String commandName, final BsonDocument command, final BsonDocument collation) {
        // Parts of a command read from the wire are immutable, so everything on the way to a change is copied.
        final BsonDocument changed = new BsonDocument();
        changed.putAll(command);
        switch (commandName) {
            case "insert", "listindexes", "dropindexes", "collstats", "converttocapped" -> {
                return command;
            }
            case "update" -> changeEach(changed, "updates", statement -> withCollation(statement, collation));
            case "delete" -> changeEach(changed, "deletes", statement -> withCollation(statement, collation));
            case "createindexes" -> changeEach(changed, "indexes", index -> hasSpecialKey(index)
                    ? index
                    : withCollation(index, collation));
            case "bulkwrite" -> {
                for (final String operations : new String[] {"operations", "requests"}) {
                    changeEach(changed, operations, operation -> {
                        final String name = operation.isEmpty() ? "insertOne" : operation.getFirstKey();
                        return name.equals("insertOne") || !operation.isDocument(name)
                                ? operation
                                : new BsonDocument(name, withCollation(operation.getDocument(name), collation));
                    });
                }
            }
            default -> {
                if (!"$changeStream".equals(firstStage(command))) {
                    return withCollation(command, collation);
                }
            }
        }
        return changed;
    }

    private static void changeEach(
            final BsonDocument command, final String field, final UnaryOperator<BsonDocument> change) {
        if (!command.isArray(field)) {
            return;
        }
        final BsonArray changed = new BsonArray();
        for (final BsonValue item : command.getArray(field)) {
            changed.add(item.isDocument() ? change.apply(item.asDocument()) : item);
        }
        command.put(field, changed);
    }

    private static BsonDocument withCollation(final BsonDocument statement, final BsonDocument collation) {
        if (statement.containsKey("collation")) {
            return statement;
        }
        final BsonDocument changed = new BsonDocument();
        changed.putAll(statement);
        return changed.append("collation", collation);
    }

    /** Text and geo indexes only exist with the simple collation. */
    private static boolean hasSpecialKey(final BsonDocument index) {
        return index.isDocument("key")
                && index.getDocument("key").values().stream().anyMatch(BsonValue::isString);
    }
}
