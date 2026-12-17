package org.jongodb.command;

import java.util.HashMap;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.function.Supplier;
import org.bson.BsonDocument;
import org.bson.BsonValue;
import org.jongodb.engine.CommandVariables;
import org.jongodb.engine.CollationSupport;
import org.jongodb.engine.WriteConflictException;
import org.jongodb.txn.SessionTransactionPool;
import org.jongodb.txn.SessionTransactionPool.TerminalState;
import org.jongodb.txn.TransactionCommandValidator;
import org.jongodb.txn.TransactionCommandValidator.ValidationResult;

public final class CommandDispatcher {
    private final Map<String, CommandHandler> handlers;
    private final CommandStore globalStore;
    private final SessionTransactionPool sessionPool;
    private static final Set<String> COMMANDS_WITH_LET =
            Set.of("aggregate", "find", "update", "delete", "findandmodify", "bulkwrite");

    private final TransactionCommandValidator transactionValidator;
    private final TopologyProfile topologyProfile;
    private final ThreadLocal<CommandStore> dispatchStore = new ThreadLocal<>();

    public CommandDispatcher(final CommandStore store) {
        this(store, TopologyProfile.STANDALONE, "127.0.0.1:27017", "jongodb-rs0");
    }

    public CommandDispatcher(
            final CommandStore store,
            final TopologyProfile topologyProfile,
            final String helloPrimaryAddress,
            final String replicaSetName) {
        this.globalStore = Objects.requireNonNull(store, "store");
        this.sessionPool = new SessionTransactionPool();
        this.transactionValidator = new TransactionCommandValidator(sessionPool);
        this.topologyProfile = Objects.requireNonNull(topologyProfile, "topologyProfile");
        final CursorRegistry cursorRegistry = new CursorRegistry();
        final ChangeStreamCursors changeStreams = new ChangeStreamCursors(globalStore.changeEventLog());
        final CommandStore routedStore = new RoutingCommandStore(() -> {
            final CommandStore selectedStore = dispatchStore.get();
            return selectedStore == null ? globalStore : selectedStore;
        });

        final ServerInfoCommandHandlers serverInfo =
                new ServerInfoCommandHandlers(this.topologyProfile, helloPrimaryAddress, replicaSetName);

        final Map<String, CommandHandler> configuredHandlers = new HashMap<>();
        configuredHandlers.put("hello", new HelloCommandHandler(this.topologyProfile, helloPrimaryAddress, replicaSetName));
        configuredHandlers.put("ismaster", new HelloCommandHandler(this.topologyProfile, helloPrimaryAddress, replicaSetName));
        configuredHandlers.put("ping", new PingCommandHandler());
        configuredHandlers.put("buildinfo", new BuildInfoCommandHandler());
        configuredHandlers.put("getparameter", new GetParameterCommandHandler());
        configuredHandlers.put("insert", new InsertCommandHandler(routedStore));
        configuredHandlers.put("find", new FindCommandHandler(routedStore, cursorRegistry));
        configuredHandlers.put("distinct", new DistinctCommandHandler(routedStore));
        configuredHandlers.put("listcollections", new ListCollectionsCommandHandler(routedStore, cursorRegistry));
        configuredHandlers.put("aggregate", new AggregateCommandHandler(routedStore, cursorRegistry, changeStreams));
        configuredHandlers.put("getmore", new GetMoreCommandHandler(cursorRegistry, changeStreams));
        configuredHandlers.put("killcursors", new KillCursorsCommandHandler(cursorRegistry, changeStreams));
        configuredHandlers.put("createindexes", new CreateIndexesCommandHandler(routedStore));
        configuredHandlers.put("listindexes", new ListIndexesCommandHandler(routedStore, cursorRegistry));
        configuredHandlers.put("drop", new DropCommandHandler(routedStore));
        configuredHandlers.put("dropdatabase", new DropDatabaseCommandHandler(routedStore));
        configuredHandlers.put("update", new UpdateCommandHandler(routedStore));
        configuredHandlers.put("delete", new DeleteCommandHandler(routedStore));
        configuredHandlers.put("bulkwrite", new BulkWriteCommandHandler(routedStore));
        configuredHandlers.put("findandmodify", new FindAndModifyCommandHandler(routedStore));
        configuredHandlers.put("count", new CountDocumentsCommandHandler(routedStore));
        configuredHandlers.put("countdocuments", new CountDocumentsCommandHandler(routedStore));
        configuredHandlers.put("replaceone", new ReplaceOneCommandHandler(routedStore));
        configuredHandlers.put("findoneandupdate", new FindOneAndUpdateCommandHandler(routedStore));
        configuredHandlers.put("findoneandreplace", new FindOneAndReplaceCommandHandler(routedStore));
        configuredHandlers.put("jongodbstate", new JongodbStateCommandHandler(globalStore.liveEngine()));
        configuredHandlers.put("listdatabases", new ListDatabasesCommandHandler(routedStore));
        configuredHandlers.put("create", new CreateCollectionCommandHandler(routedStore));
        configuredHandlers.put("dropindexes", new DropIndexesCommandHandler(routedStore));
        configuredHandlers.put("renamecollection", new RenameCollectionCommandHandler(routedStore));
        configuredHandlers.put("collmod", new CollModCommandHandler(routedStore));
        configuredHandlers.put("dbstats", StatsCommandHandlers.dbStats(routedStore));
        configuredHandlers.put("collstats", StatsCommandHandlers.collStats(routedStore));
        configuredHandlers.put("explain", new ExplainCommandHandler(routedStore, helloPrimaryAddress));
        configuredHandlers.put("serverstatus", serverInfo.serverStatus());
        configuredHandlers.put("hostinfo", serverInfo.hostInfo());
        configuredHandlers.put("connectionstatus", serverInfo.connectionStatus());
        configuredHandlers.put("replsetgetstatus", serverInfo.replSetGetStatus());
        configuredHandlers.put("converttocapped", CollModCommandHandler.convertToCapped(routedStore));
        configuredHandlers.put("killop", ServerInfoCommandHandlers.killOp());
        configuredHandlers.put("endsessions", SessionCommandHandlers.endSessions(sessionPool));
        configuredHandlers.put("killsessions", SessionCommandHandlers.killSessions(sessionPool));
        configuredHandlers.put("killallsessions", SessionCommandHandlers.killAllSessions(sessionPool));
        configuredHandlers.put("refreshsessions", SessionCommandHandlers.refreshSessions());
        configuredHandlers.put("committransaction", new CommitTransactionCommandHandler());
        configuredHandlers.put("aborttransaction", new AbortTransactionCommandHandler());
        this.handlers = Map.copyOf(configuredHandlers);
    }

    public BsonDocument dispatch(final BsonDocument command) {
        if (command == null || command.isEmpty()) {
            return CommandErrors.badValue("command document must not be empty");
        }

        final String commandName = command.getFirstKey().toLowerCase(Locale.ROOT);
        final CommandHandler handler = handlers.get(commandName);
        if (handler == null) {
            return CommandErrors.commandNotFound(commandName);
        }

        final BsonDocument syntaxError = CommandSyntax.validate(commandName, command);
        if (syntaxError != null) {
            return syntaxError;
        }

        final ValidationResult validation = transactionValidator.validate(commandName, command);
        if (validation.error() != null) {
            return validation.error();
        }

        final BsonDocument topologyError = TopologyProfileValidator.validate(topologyProfile, commandName, command);
        if (topologyError != null) {
            return topologyError;
        }

        if (!validation.transactional()) {
            return dispatchWithStore(globalStore, handler, command);
        }

        if (validation.startTransaction()) {
            final CommandStore transactionStore = globalStore.snapshotForTransaction();
            final boolean started =
                    sessionPool.startTransaction(validation.sessionId(), validation.txnNumber(), transactionStore);
            if (!started) {
                return CommandErrors.badValue("transaction already in progress for this session");
            }
        }

        if (validation.commitTransaction()) {
            final SessionTransactionPool.ActiveTransaction activeTransaction =
                    sessionPool.activeTransaction(validation.sessionId(), validation.txnNumber());
            if (activeTransaction != null) {
                try {
                    globalStore.publishTransactionSnapshot(activeTransaction.store());
                } catch (final WriteConflictException conflict) {
                    sessionPool.completeTransaction(validation.sessionId(), validation.txnNumber(), TerminalState.ABORTED);
                    return CommandErrors.writeConflict(conflict.getMessage());
                }
                if (!sessionPool.completeTransaction(validation.sessionId(), validation.txnNumber(), TerminalState.COMMITTED)) {
                    return noSuchTransactionError(commandName);
                }
                return handler.handle(command);
            }
            final TerminalState terminalState = sessionPool.terminalState(validation.sessionId(), validation.txnNumber());
            if (terminalState == TerminalState.COMMITTED) {
                return handler.handle(command);
            }
            return noSuchTransactionError(commandName);
        }

        if (validation.abortTransaction()) {
            if (sessionPool.completeTransaction(validation.sessionId(), validation.txnNumber(), TerminalState.ABORTED)) {
                return handler.handle(command);
            }
            final TerminalState terminalState = sessionPool.terminalState(validation.sessionId(), validation.txnNumber());
            if (terminalState == TerminalState.COMMITTED) {
                return CommandErrors.transactionCommitted(
                        "Transaction with { txnNumber: " + validation.txnNumber() + " } has been committed.");
            }
            return noSuchTransactionError(commandName);
        }

        final CommandStore transactionStore = sessionPool.transactionStore(validation.sessionId(), validation.txnNumber());
        if (transactionStore == null) {
            return noSuchTransactionError(commandName);
        }
        return dispatchWithStore(transactionStore, handler, command);
    }

    private static BsonDocument noSuchTransactionError(final String commandName) {
        if ("committransaction".equals(commandName)) {
            return CommandErrors.noSuchTransactionWithUnknownCommitResultLabel(commandName);
        }
        if ("aborttransaction".equals(commandName)) {
            return CommandErrors.noSuchTransaction(commandName);
        }
        return CommandErrors.noSuchTransactionWithTransientLabel(commandName);
    }

    private BsonDocument dispatchWithStore(
            final CommandStore selectedStore, final CommandHandler handler, final BsonDocument request) {
        final BsonValue let = request.get("let");
        final String commandName = request.getFirstKey().toLowerCase(Locale.ROOT);
        final CollectionRules.Result rules = CollectionRules.apply(selectedStore, commandName, request);
        if (rules.error() != null) {
            return rules.error();
        }
        final BsonDocument command = rules.command();
        dispatchStore.set(selectedStore);
        try {
            if (let == null || !COMMANDS_WITH_LET.contains(commandName)) {
                return handler.handle(command);
            }
            if (!let.isDocument()) {
                return CommandErrors.typeMismatch("let must be a document");
            }
            return CommandVariables.withLet(
                    EngineBackedCommandStore.toDocument(let.asDocument()), () -> handler.handle(command));
        } catch (final IllegalArgumentException exception) {
            if (let == null) {
                throw exception;
            }
            return CommandExceptionMapper.fromIllegalArgument(exception);
        } finally {
            dispatchStore.remove();
        }
    }

    private static final class RoutingCommandStore implements CommandStore {
        private final Supplier<CommandStore> supplier;

        private RoutingCommandStore(final Supplier<CommandStore> supplier) {
            this.supplier = Objects.requireNonNull(supplier, "supplier");
        }

        @Override
        public int insert(final String database, final String collection, final java.util.List<BsonDocument> documents) {
            return delegate().insert(database, collection, documents);
        }

        @Override
        public java.util.List<CollectionMetadata> listCollections(final String database) {
            return delegate().listCollections(database);
        }

        @Override
        public java.util.List<String> listDatabaseNames() {
            return delegate().listDatabaseNames();
        }

        @Override
        public CommandStore withoutDocumentValidation() {
            return delegate().withoutDocumentValidation();
        }

        @Override
        public boolean createCollection(
                final String database, final String collection, final CollectionOptions validation) {
            return delegate().createCollection(database, collection, validation);
        }

        @Override
        public CollectionOptions collectionOptions(final String database, final String collection) {
            return delegate().collectionOptions(database, collection);
        }

        @Override
        public void modifyOptions(
                final String database, final String collection, final CollectionOptions changes) {
            delegate().modifyOptions(database, collection, changes);
        }

        @Override
        public void dropIndexes(final String database, final String collection, final java.util.List<String> names) {
            delegate().dropIndexes(database, collection, names);
        }

        @Override
        public Long modifyIndexTtl(
                final String database, final String collection, final String indexName, final Long expireAfterSeconds) {
            return delegate().modifyIndexTtl(database, collection, indexName, expireAfterSeconds);
        }

        @Override
        public void renameCollection(
                final String fromDatabase,
                final String fromCollection,
                final String toDatabase,
                final String toCollection,
                final boolean dropTarget) {
            delegate().renameCollection(fromDatabase, fromCollection, toDatabase, toCollection, dropTarget);
        }

        @Override
        public DropCollectionResult dropCollection(final String database, final String collection) {
            return delegate().dropCollection(database, collection);
        }

        @Override
        public int dropDatabase(final String database) {
            return delegate().dropDatabase(database);
        }

        @Override
        public java.util.List<BsonDocument> find(
                final String database, final String collection, final BsonDocument filter) {
            return delegate().find(database, collection, filter);
        }

        @Override
        public java.util.List<BsonDocument> find(
                final String database,
                final String collection,
                final BsonDocument filter,
                final CollationSupport.Config collation) {
            return delegate().find(database, collection, filter, collation);
        }

        @Override
        public java.util.List<BsonDocument> aggregate(
                final String database, final String collection, final java.util.List<BsonDocument> pipeline) {
            return delegate().aggregate(database, collection, pipeline);
        }

        @Override
        public java.util.List<BsonDocument> aggregate(
                final String database,
                final String collection,
                final java.util.List<BsonDocument> pipeline,
                final CollationSupport.Config collation) {
            return delegate().aggregate(database, collection, pipeline, collation);
        }

        @Override
        public CommandStore snapshotForTransaction() {
            return delegate().snapshotForTransaction();
        }

        @Override
        public void publishTransactionSnapshot(final CommandStore snapshot) {
            delegate().publishTransactionSnapshot(snapshot);
        }

        @Override
        public CreateIndexesResult createIndexes(
                final String database, final String collection, final java.util.List<IndexRequest> indexes) {
            return delegate().createIndexes(database, collection, indexes);
        }

        @Override
        public java.util.List<IndexMetadata> listIndexes(final String database, final String collection) {
            return delegate().listIndexes(database, collection);
        }

        @Override
        public UpdateResult update(final String database, final String collection, final java.util.List<UpdateRequest> updates) {
            return delegate().update(database, collection, updates);
        }

        @Override
        public int delete(final String database, final String collection, final java.util.List<DeleteRequest> deletes) {
            return delegate().delete(database, collection, deletes);
        }

        @Override
        public FindAndModifyOutcome findAndModify(
                final String database, final String collection, final FindAndModifyRequest request) {
            return delegate().findAndModify(database, collection, request);
        }

        private CommandStore delegate() {
            final CommandStore delegate = supplier.get();
            return Objects.requireNonNull(delegate, "resolved command store");
        }
    }
}
