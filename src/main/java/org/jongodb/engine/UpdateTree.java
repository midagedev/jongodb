package org.jongodb.engine;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.Date;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.UUID;
import java.util.function.Predicate;
import org.bson.Document;
import org.bson.types.ObjectId;

/**
 * The paths of one update document as a tree, like the server keeps them: conflicting paths are found while the tree
 * is built, and new fields are added in tree order (by name, numeric names by value) whatever operator writes them.
 */
final class UpdateTree {
    private static final String POSITIONAL = "$";
    private static final int MAX_ARRAY_PADDING = 1_500_000;
    private static final Object MISSING = new Object();
    private static final Comparator<String> FIELD_ORDER = UpdateTree::compareFieldNames;

    private final Branch root = new Branch(false);
    private boolean positional;

    /** What an operator does at one resolved path; returns whether the document changed. */
    interface Modifier {
        boolean apply(Target target, Context context);
    }

    /**
     * @param matchedIndex array index for {@code $}, or {@code null} when the query matched no array element
     * @param elementFilters condition per {@code $[identifier]}
     * @param insert whether the document is being created by an upsert
     */
    record Context(
            String matchedIndex,
            Map<String, Predicate<Object>> elementFilters,
            boolean insert,
            CollationSupport.Config collation) {}

    private sealed interface Node permits Branch, Leaf {}

    private record Leaf(Modifier modifier) implements Node {}

    /** {@code overArray} branches have {@code $[]} and {@code $[identifier]} children, the others field names. */
    private record Branch(boolean overArray, TreeMap<String, Node> children) implements Node {
        Branch(final boolean overArray) {
            this(overArray, new TreeMap<>(FIELD_ORDER));
        }
    }

    boolean hasPositional() {
        return positional;
    }

    boolean touches(final String topLevelField) {
        return root.children().containsKey(topLevelField);
    }

    void add(final String path, final String[] segments, final Modifier modifier) {
        Branch current = root;
        int prefixLength = 0;
        for (int i = 0; i < segments.length; i++) {
            final String segment = segments[i];
            positional |= POSITIONAL.equals(segment);
            prefixLength += segment.length() + (i == 0 ? 0 : 1);
            final Node existing = current.children().get(segment);
            if (i == segments.length - 1) {
                if (existing != null) {
                    throw conflict(path, prefixLength);
                }
                current.children().put(segment, new Leaf(modifier));
                return;
            }
            final boolean overArray = isArrayFilter(segments[i + 1]);
            if (existing == null) {
                final Branch created = new Branch(overArray);
                current.children().put(segment, created);
                current = created;
            } else if (existing instanceof Branch branch && branch.overArray() == overArray) {
                current = branch;
            } else {
                throw conflict(path, prefixLength);
            }
        }
    }

    private static UpdateException conflict(final String path, final int prefixLength) {
        return UpdateException.conflict("Updating the path '" + path + "' would create a conflict at '"
                + path.substring(0, prefixLength) + "'");
    }

    boolean apply(final Document document, final Context context) {
        return applyBranch(root, new Target(document), context);
    }

    private static boolean apply(final Node node, final Target target, final Context context) {
        if (node instanceof Leaf leaf) {
            return leaf.modifier().apply(target, context);
        }
        final Branch branch = (Branch) node;
        return branch.overArray()
                ? applyToElements(branch, target, context)
                : applyBranch(branch, target, context);
    }

    private static boolean applyBranch(final Branch branch, final Target target, final Context context) {
        TreeMap<String, Node> children = branch.children();
        final Node positionalChild = children.get(POSITIONAL);
        if (positionalChild != null) {
            final String index = context.matchedIndex();
            if (index == null) {
                throw UpdateException.badValue(
                        "The positional operator did not find the match needed from the query.");
            }
            children = new TreeMap<>(children);
            children.remove(POSITIONAL);
            final Node sameIndex = children.get(index);
            children.put(
                    index,
                    sameIndex == null ? positionalChild : merge(sameIndex, positionalChild, target.child(index)));
        }
        boolean modified = false;
        for (final Map.Entry<String, Node> child : children.entrySet()) {
            modified |= apply(child.getValue(), target.child(child.getKey()), context);
        }
        return modified;
    }

    private static boolean applyToElements(final Branch branch, final Target target, final Context context) {
        final Object value = target.value();
        if (value == MISSING) {
            throw UpdateException.badValue(
                    "The path '" + target.path() + "' must exist in the document in order to apply array updates.");
        }
        if (!(value instanceof List<?> elements)) {
            throw UpdateException.badValue("Cannot apply array updates to non-array element " + target.describe());
        }
        boolean modified = false;
        for (int i = 0; i < elements.size(); i++) {
            final Target element = target.child(Integer.toString(i));
            Node update = null;
            for (final Map.Entry<String, Node> child : branch.children().entrySet()) {
                final String identifier = arrayFilterIdentifier(child.getKey());
                if (!identifier.isEmpty() && !context.elementFilters().get(identifier).test(elements.get(i))) {
                    continue;
                }
                update = update == null ? child.getValue() : merge(update, child.getValue(), element);
            }
            if (update != null) {
                modified |= apply(update, element, context);
            }
        }
        return modified;
    }

    private static Node merge(final Node left, final Node right, final Target target) {
        if (!(left instanceof Branch leftBranch)
                || !(right instanceof Branch rightBranch)
                || leftBranch.overArray() != rightBranch.overArray()) {
            throw UpdateException.conflict("Update created a conflict at '" + target.path() + "'");
        }
        final Branch merged = new Branch(leftBranch.overArray(), new TreeMap<>(leftBranch.children()));
        for (final Map.Entry<String, Node> child : rightBranch.children().entrySet()) {
            final Node existing = merged.children().get(child.getKey());
            merged.children().put(
                    child.getKey(),
                    existing == null
                            ? child.getValue()
                            : merge(existing, child.getValue(), target.child(child.getKey())));
        }
        return merged;
    }

    /** Splits and checks an update path; {@code $} and {@code $[...]} are allowed after the first field. */
    static String[] parsePath(final String path) {
        if (path.isEmpty()) {
            throw UpdateException.emptyFieldName("An empty update path is not valid.");
        }
        final String[] segments = split(path);
        int positionals = 0;
        for (final String segment : segments) {
            if (segment.isEmpty()) {
                throw UpdateException.emptyFieldName(
                        "The update path '" + path + "' contains an empty field name, which is not allowed.");
            }
            if (POSITIONAL.equals(segment)) {
                positionals++;
            }
        }
        if (POSITIONAL.equals(segments[0])) {
            throw UpdateException.badValue(
                    "Cannot have positional (i.e. '$') element in the first position in path '" + path + "'");
        }
        if (positionals > 1) {
            throw UpdateException.badValue(
                    "Too many positional (i.e. '$') elements found in path '" + path + "'");
        }
        if (isArrayFilter(segments[0])) {
            throw UpdateException.badValue("Cannot have array filter identifier (i.e. '$[<id>]') element in the first"
                    + " position in path '" + path + "'");
        }
        if (segments[0].charAt(0) == '$') {
            throw UpdateException.dollarPrefixedFieldName("The dollar ($) prefixed field '" + segments[0] + "' in '"
                    + path + "' is not allowed in the context of an update's replacement document. Consider using an"
                    + " aggregation pipeline with $replaceWith.");
        }
        return segments;
    }

    static boolean isDynamic(final String[] segments) {
        for (final String segment : segments) {
            if (POSITIONAL.equals(segment) || isArrayFilter(segment)) {
                return true;
            }
        }
        return false;
    }

    static boolean isArrayFilter(final String segment) {
        return segment.startsWith("$[") && segment.endsWith("]");
    }

    /** Empty for {@code $[]}. */
    static String arrayFilterIdentifier(final String segment) {
        return segment.substring(2, segment.length() - 1);
    }

    private static String[] split(final String path) {
        int dot = path.indexOf('.');
        if (dot < 0) {
            return new String[] {path};
        }
        final List<String> segments = new ArrayList<>(4);
        int start = 0;
        while (dot >= 0) {
            segments.add(path.substring(start, dot));
            start = dot + 1;
            dot = path.indexOf('.', start);
        }
        segments.add(path.substring(start));
        return segments.toArray(new String[0]);
    }

    private static int compareFieldNames(final String left, final String right) {
        if (isPlainNumber(left) && isPlainNumber(right) && left.length() != right.length()) {
            return Integer.compare(left.length(), right.length());
        }
        return left.compareTo(right);
    }

    private static boolean isPlainNumber(final String name) {
        return isDigits(name) && (name.length() == 1 || name.charAt(0) != '0');
    }

    private static boolean isDigits(final String name) {
        for (int i = 0; i < name.length(); i++) {
            if (name.charAt(i) < '0' || name.charAt(i) > '9') {
                return false;
            }
        }
        return !name.isEmpty();
    }

    /** The array position a path segment names, or -1. Leading zeros are accepted, as on the server. */
    static int arrayIndex(final String segment) {
        return isDigits(segment) && segment.length() <= 9 ? Integer.parseInt(segment) : -1;
    }

    /** A value position in the document being updated; it may not exist yet. */
    static final class Target {
        private final Target parent;
        private final String name;
        private final Document document;

        Target(final Document document) {
            this(null, "", document);
        }

        private Target(final Target parent, final String name, final Document document) {
            this.parent = parent;
            this.name = name;
            this.document = document;
        }

        Target child(final String childName) {
            return new Target(this, childName, document);
        }

        /** The root document's target, for operators that read a second path. */
        Target root() {
            return new Target(document);
        }

        boolean exists() {
            return value() != MISSING;
        }

        Target parent() {
            return parent;
        }

        Object value() {
            if (parent == null) {
                return document;
            }
            final Object container = parent.value();
            if (container instanceof Map<?, ?> map) {
                final Object value = map.get(name);
                return value != null || map.containsKey(name) ? value : MISSING;
            }
            if (container instanceof List<?> list) {
                final int index = arrayIndex(name);
                return index >= 0 && index < list.size() ? list.get(index) : MISSING;
            }
            return MISSING;
        }

        /** Writes the value, creating missing parents as documents and padding arrays with null. */
        void set(final Object value) {
            final Object container = parent.value();
            if (container == MISSING) {
                requireViable(null);
                final Document created = new Document(name, value);
                parent.set(created);
                return;
            }
            if (container instanceof Map<?, ?> map) {
                asFields(map).put(name, value);
                return;
            }
            final int index = container instanceof List<?> ? arrayIndex(name) : -1;
            if (index < 0) {
                throw cannotCreate();
            }
            final List<Object> list = asValues((List<?>) container);
            if (index < list.size()) {
                list.set(index, value);
                return;
            }
            if (index - list.size() > MAX_ARRAY_PADDING) {
                throw UpdateException.cannotBackfillArray(
                        "can't backfill more than " + MAX_ARRAY_PADDING + " elements");
            }
            while (list.size() < index) {
                list.add(null);
            }
            list.add(value);
        }

        /** Removes a field; an array element becomes null so later elements keep their positions. */
        void remove() {
            final Object container = parent.value();
            if (container instanceof Map<?, ?> map) {
                map.remove(name);
            } else {
                asValues((List<?>) container).set(arrayIndex(name), null);
            }
        }

        /**
         * Fails when this missing path could not be created because it runs through a value that is neither a document
         * nor an array with this index. {@code path} selects the message of operators that only read the path.
         */
        void requireViable(final String path) {
            final Object container = parent.value();
            if (container == MISSING) {
                parent.requireViable(path);
            } else if (!(container instanceof Map<?, ?>)
                    && !(container instanceof List<?> && arrayIndex(name) >= 0)) {
                throw path == null
                        ? cannotCreate()
                        : UpdateException.pathNotViable("Cannot use the part (" + name + ") of (" + path
                                + ") to traverse the element ({" + parent.describe() + "})");
            }
        }

        private UpdateException cannotCreate() {
            return UpdateException.pathNotViable(
                    "Cannot create field '" + name + "' in element {" + parent.describe() + "}");
        }

        String path() {
            return parent == null || parent.parent == null ? name : parent.path() + "." + name;
        }

        String describe() {
            return name + ": " + UpdateTree.describe(value());
        }

        String describeDocumentId() {
            return document.containsKey("_id") ? "_id: " + UpdateTree.describe(document.get("_id")) : "no _id";
        }
    }

    static String describe(final Object value) {
        if (value instanceof Map<?, ?> map) {
            if (map.isEmpty()) {
                return "{}";
            }
            final List<String> fields = new ArrayList<>(map.size());
            map.forEach((key, item) -> fields.add(key + ": " + describe(item)));
            return "{ " + String.join(", ", fields) + " }";
        }
        if (value instanceof List<?> list) {
            return list.isEmpty() ? "[]" : "[ " + String.join(", ", list.stream().map(UpdateTree::describe).toList())
                    + " ]";
        }
        if (value instanceof ObjectId) {
            return "ObjectId('" + value + "')";
        }
        if (value instanceof Date date) {
            return "new Date(" + date.getTime() + ")";
        }
        if (value instanceof UUID) {
            return "UUID(\"" + value + "\")";
        }
        return value instanceof String text ? '"' + text + '"' : String.valueOf(value);
    }

    @SuppressWarnings("unchecked")
    static Map<String, Object> asFields(final Map<?, ?> map) {
        return (Map<String, Object>) map;
    }

    @SuppressWarnings("unchecked")
    static List<Object> asValues(final List<?> list) {
        return (List<Object>) list;
    }
}
