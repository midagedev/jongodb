package org.jongodb.command;

import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import org.bson.BsonArray;
import org.bson.BsonDocument;
import org.bson.BsonString;
import org.bson.BsonValue;
import org.bson.Document;
import org.jongodb.engine.AggregationPipeline;
import org.jongodb.engine.CollationSupport;

public final class CreateCollectionCommandHandler implements CommandHandler {
    /** Options whose semantics change results; accepting them silently would make the server lie. */
    private static final Set<String> REJECTED_OPTIONS = Set.of(
            "timeseries", "clusteredIndex", "encryptedFields", "expireAfterSeconds");

    private static final Set<String> STORAGE_OPTIONS =
            Set.of("capped", "size", "max", "viewOn", "pipeline", "collation");
    private static final Set<String> VIEW_OPTIONS = Set.of("viewOn", "pipeline", "collation");

    /** Options that are accepted and ignored: storage tuning is not modelled. */
    private static final Set<String> IGNORED_OPTIONS = Set.of(
            "storageEngine",
            "indexOptionDefaults",
            "autoIndexId",
            "changeStreamPreAndPostImages",
            "recordPreImages");

    private final CommandStore store;

    public CreateCollectionCommandHandler(final CommandStore store) {
        this.store = store;
    }

    @Override
    public BsonDocument handle(final BsonDocument command) {
        final String database = CommandCanonicalizer.readDatabase(command);
        final String collection = AdminCommandSupport.string(command, "create");
        if (collection == null) {
            return CommandErrors.typeMismatch("create must be a string");
        }
        if (!AdminCommandSupport.isValidCollectionName(collection)) {
            return CommandErrors.invalidNamespace("Invalid collection name: " + collection);
        }
        for (final String key : command.keySet()) {
            if (key.equals("create")
                    || CollectionValidationOptions.FIELDS.contains(key)
                    || STORAGE_OPTIONS.contains(key)
                    || IGNORED_OPTIONS.contains(key)
                    || AdminCommandSupport.ENVELOPE_FIELDS.contains(key)) {
                continue;
            }
            if (REJECTED_OPTIONS.contains(key)) {
                return CommandErrors.notImplemented("create option '" + key + "' is not supported");
            }
            return CommandErrors.failedToParse("BSON field 'create." + key + "' is an unknown field.");
        }

        final CollectionValidationOptions.ParseResult validation =
                CollectionValidationOptions.parse(command, "create", database + "." + collection);
        if (validation.error() != null) {
            return validation.error();
        }
        final BsonDocument storageError = storageError(database, collection, command);
        if (storageError != null) {
            return storageError;
        }
        final CommandStore.CollectionOptions options = options(command, validation.options());
        try {
            // Creating a collection again with the same options succeeds since MongoDB 7.0.
            if (!store.createCollection(database, collection, options)
                    && !options.equals(store.collectionOptions(database, collection))) {
                return CommandErrors.namespaceExists("Collection already exists. NS: " + database + "." + collection);
            }
        } catch (final IllegalArgumentException exception) {
            return CommandExceptionMapper.fromIllegalArgument(exception);
        }
        return AdminCommandSupport.ok(new BsonDocument());
    }

    /** The server ignores every other option when {@code viewOn} is given. */
    private static CommandStore.CollectionOptions options(
            final BsonDocument command, final CommandStore.CollectionOptions validation) {
        final boolean view = command.containsKey("viewOn");
        final BsonDocument storage = new BsonDocument();
        for (final String option : List.of("viewOn", "pipeline", "capped", "size", "max", "collation")) {
            final BsonValue value = command.get(option);
            if (value != null && (!view || VIEW_OPTIONS.contains(option)) && !isDefault(option, value)) {
                storage.append(option, value);
            }
        }
        if (view) {
            storage.putIfAbsent("pipeline", new BsonArray());
            return new CommandStore.CollectionOptions(null, null, null, storage);
        }
        return new CommandStore.CollectionOptions(
                validation.validator(), validation.validationLevel(), validation.validationAction(), storage);
    }

    private static boolean isDefault(final String option, final BsonValue value) {
        return switch (option) {
            case "capped" -> value.isBoolean() && !value.asBoolean().getValue();
            case "collation" -> value.asDocument().isEmpty()
                    || new BsonString("simple").equals(value.asDocument().get("locale"));
            default -> false;
        };
    }

    private BsonDocument storageError(final String database, final String collection, final BsonDocument command) {
        final BsonDocument collationError = CrudCommandOptionValidator.validateCollation(command, "collation");
        if (collationError != null) {
            return collationError;
        }
        if (command.containsKey("viewOn")) {
            if (!command.isString("viewOn")) {
                return CommandErrors.wrongFieldType("create.viewOn", command.get("viewOn"), "type 'string'");
            }
            if (command.containsKey("pipeline") && !command.isArray("pipeline")) {
                return CommandErrors.wrongFieldType("create.pipeline", command.get("pipeline"), "type 'array'");
            }
            return viewError(
                    store,
                    database,
                    collection,
                    command.getString("viewOn").getValue(),
                    command.getArray("pipeline", new BsonArray()));
        }
        if (command.containsKey("pipeline")) {
            return CommandErrors.invalidOptions("'pipeline' requires 'viewOn' to also be specified");
        }
        if (command.containsKey("capped") && !command.isBoolean("capped")) {
            return CommandErrors.wrongFieldType("create.capped", command.get("capped"), "type 'bool'");
        }
        for (final String limit : List.of("size", "max")) {
            final BsonValue value = command.get(limit);
            if (value != null && !value.isNumber()) {
                return CommandErrors.wrongFieldType(
                        "create." + limit, value, "types '[long, int, decimal, double']");
            }
        }
        final boolean capped = command.containsKey("capped") && command.getBoolean("capped").getValue();
        if (!capped && (command.containsKey("size") || command.containsKey("max"))) {
            return CommandErrors.invalidOptions("the 'capped' field needs to be true when either the 'size' or 'max'"
                    + " fields are present");
        }
        if (capped && !command.containsKey("size")) {
            return CommandErrors.invalidOptions("the 'size' field is required when 'capped' is true");
        }
        if (capped && command.getNumber("size").longValue() < 1) {
            return CommandErrors.location(51024, "BSON field 'size' value must be >= 1, actual value '"
                    + command.getNumber("size").longValue() + "'");
        }
        return null;
    }

    /** Checks a view definition for {@code create} and {@code collMod}. */
    static BsonDocument viewError(
            final CommandStore store,
            final String database,
            final String view,
            final String viewOn,
            final BsonArray pipeline) {
        if (viewOn.isEmpty()) {
            return CommandErrors.badValue("'viewOn' cannot be empty");
        }
        final List<Document> stages = new ArrayList<>();
        for (final BsonValue stage : pipeline) {
            if (!stage.isDocument() || stage.asDocument().isEmpty()) {
                return CommandErrors.typeMismatch("Each element of the 'pipeline' array must be an object");
            }
            final String name = stage.asDocument().getFirstKey();
            if (name.equals("$out") || name.equals("$merge")) {
                return CommandErrors.error(
                        "Invalid pipeline for view " + database + "." + view + " :: caused by :: The aggregation stage "
                                + name + " cannot be used in the view definition because it writes to disk",
                        167,
                        "OptionNotSupportedOnView");
            }
            stages.add(EngineBackedCommandStore.toDocument(stage.asDocument()));
        }
        String source = viewOn;
        while (source != null) {
            if (source.equals(view)) {
                return CommandErrors.error(
                        "View cycle detected: " + database + "." + view + " => " + database + "." + viewOn,
                        5,
                        "GraphContainsCycle");
            }
            final CommandStore.CollectionOptions options = store.collectionOptions(database, source);
            source = options == null || !options.isView() ? null : options.storage().getString("viewOn").getValue();
        }
        try {
            AggregationPipeline.execute(List.of(), stages, ignored -> List.of(), CollationSupport.Config.simple());
        } catch (final IllegalArgumentException exception) {
            return CommandExceptionMapper.fromIllegalArgument(exception);
        }
        return null;
    }
}
