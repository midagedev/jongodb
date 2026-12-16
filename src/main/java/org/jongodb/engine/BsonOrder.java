package org.jongodb.engine;

import org.bson.BsonDocument;
import org.bson.BsonDocumentReader;
import org.bson.BsonType;
import org.bson.BsonUndefined;
import org.bson.BsonValue;
import org.bson.codecs.DecoderContext;
import org.bson.codecs.DocumentCodec;

/** The server's ordering of BSON values, for code that works on {@link BsonValue}. A missing value counts as null. */
public final class BsonOrder {
    private static final DocumentCodec DOCUMENT_CODEC = new DocumentCodec();

    private BsonOrder() {}

    public static int compare(
            final BsonValue left, final BsonValue right, final CollationSupport.Config collation) {
        if (left == right) {
            return 0;
        }
        final boolean leftUndefined = left instanceof BsonUndefined;
        final boolean rightUndefined = right instanceof BsonUndefined;
        if (leftUndefined || rightUndefined) {
            return compareUndefined(left, right, leftUndefined, rightUndefined);
        }
        if (left != null && right != null && left.getBsonType() == right.getBsonType()) {
            switch (left.getBsonType()) {
                case INT32 -> {
                    return Integer.compare(left.asInt32().getValue(), right.asInt32().getValue());
                }
                case INT64 -> {
                    return Long.compare(left.asInt64().getValue(), right.asInt64().getValue());
                }
                case STRING -> {
                    return collation.compareStrings(left.asString().getValue(), right.asString().getValue());
                }
                case DATE_TIME -> {
                    return Long.compare(left.asDateTime().getValue(), right.asDateTime().getValue());
                }
                case OBJECT_ID -> {
                    return left.asObjectId().getValue().compareTo(right.asObjectId().getValue());
                }
                case BOOLEAN -> {
                    return Boolean.compare(left.asBoolean().getValue(), right.asBoolean().getValue());
                }
                default -> {
                    // Compared below.
                }
            }
        }
        return MongoValueComparator.compare(toJava(left), toJava(right), collation);
    }

    // Undefined stands for an empty array in a sort key: above MinKey, below null.
    private static int compareUndefined(
            final BsonValue left, final BsonValue right, final boolean leftUndefined, final boolean rightUndefined) {
        if (leftUndefined && rightUndefined) {
            return 0;
        }
        final BsonValue other = leftUndefined ? right : left;
        final boolean otherIsLowest = other != null && other.getBsonType() == BsonType.MIN_KEY;
        return leftUndefined == otherIsLowest ? 1 : -1;
    }

    private static Object toJava(final BsonValue value) {
        if (value == null || value.isNull()) {
            return null;
        }
        return DOCUMENT_CODEC
                .decode(new BsonDocumentReader(new BsonDocument("v", value)), DecoderContext.builder().build())
                .get("v");
    }
}
