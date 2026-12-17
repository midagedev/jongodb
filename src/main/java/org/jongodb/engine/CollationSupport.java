package org.jongodb.engine;

import java.text.Collator;
import java.util.Locale;
import java.util.Set;
import org.bson.BsonBoolean;
import org.bson.BsonDocument;
import org.bson.BsonInt32;
import org.bson.BsonString;
import org.bson.BsonValue;
import org.bson.Document;

public final class CollationSupport {
    private static final Set<String> SUPPORTED_OPTIONS = Set.of("locale", "strength", "caseLevel");

    private static final Set<String> UNSUPPORTED_OPTIONS = Set.of(
            "caseFirst", "numericOrdering", "alternate", "maxVariable", "normalization", "backwards", "version");
    /** What MongoDB 7.0 accepts. It has no regional variants beyond these: {@code ko_KR} is an error there. */
    private static final Set<String> LOCALES = Set.of((
                    "af am ar as az be bg bn bo bs bs_Cyrl ca chr cs cy da de de_AT dsb dz ee el en en_US en_US_POSIX eo "
                    + "es et fa fa_AF fi fil fo fr fr_CA ga gl gu ha haw he hi hr hsb hu hy id ig is it ja ka kk kl km kn "
                    + "ko kok ky lb lkt ln lo lt lv mk ml mn mr ms mt my nb ne nl nn om or pa pl ps pt ro ru se si simple "
                    + "sk sl smn sq sr sr_Latn sv sw ta te th to tr ug uk ur vi wae yi yo zh zh_Hant zu")
            .split(" "));

    private CollationSupport() {}

    public static boolean isKnownOption(final String optionName) {
        return SUPPORTED_OPTIONS.contains(optionName) || UNSUPPORTED_OPTIONS.contains(optionName);
    }

    public static boolean isKnownLocale(final String locale) {
        return LOCALES.contains(locale);
    }

    /** A collation with the server's defaults filled in, as {@code listIndexes} reports it. */
    public static BsonDocument describe(final BsonDocument collation) {
        final BsonDocument described = new BsonDocument()
                .append("locale", collation.get("locale", new BsonString("simple")))
                .append("caseLevel", BsonBoolean.FALSE)
                .append("caseFirst", new BsonString("off"))
                .append("strength", new BsonInt32(3))
                .append("numericOrdering", BsonBoolean.FALSE)
                .append("alternate", new BsonString("non-ignorable"))
                .append("maxVariable", new BsonString("punct"))
                .append("normalization", BsonBoolean.FALSE)
                .append("backwards", BsonBoolean.FALSE)
                .append("version", new BsonString("57.1"));
        described.putAll(collation);
        return described;
    }

    /** The reverse of {@link #describe}: only what differs from the server's defaults. */
    static Document withoutDefaults(final Document collation) {
        final BsonDocument defaults = describe(new BsonDocument());
        final Document given = new Document("locale", collation.get("locale"));
        collation.forEach((option, value) -> {
            final BsonValue standard = defaults.get(option);
            final boolean same = "version".equals(option)
                    || standard != null && standard.isString() && standard.asString().getValue().equals(value)
                    || standard != null && standard.isBoolean() && Boolean.valueOf(standard.asBoolean().getValue()).equals(value)
                    || standard != null && standard.isInt32() && value instanceof Number number
                            && number.intValue() == standard.asInt32().getValue();
            if (!same) {
                given.append(option, value);
            }
        });
        return given;
    }

    public static boolean isSupportedOption(final String optionName) {
        return SUPPORTED_OPTIONS.contains(optionName);
    }

    public static final class Config {
        private static final Config SIMPLE = new Config("simple", 3, false, true, null);

        private final String localeTag;
        private final int strength;
        private final boolean caseLevel;
        private final boolean simpleBinary;
        private final Collator collator;

        private Config(
                final String localeTag,
                final int strength,
                final boolean caseLevel,
                final boolean simpleBinary,
                final Collator collator) {
            this.localeTag = localeTag;
            this.strength = strength;
            this.caseLevel = caseLevel;
            this.simpleBinary = simpleBinary;
            this.collator = collator;
        }

        public static Config simple() {
            return SIMPLE;
        }

        public static Config fromBsonDocument(final BsonDocument collation) {
            if (collation == null || collation.isEmpty()) {
                return SIMPLE;
            }

            final String locale = readLocale(collation.get("locale"));
            final int strength = readStrength(collation.get("strength"));
            final boolean caseLevel = readCaseLevel(collation.get("caseLevel"));
            return create(locale, strength, caseLevel);
        }

        public static Config fromDocument(final Document collation) {
            if (collation == null || collation.isEmpty()) {
                return SIMPLE;
            }

            final String locale = readLocale(collation.get("locale"));
            final int strength = readStrength(collation.get("strength"));
            final boolean caseLevel = readCaseLevel(collation.get("caseLevel"));
            return create(locale, strength, caseLevel);
        }

        public String localeTag() {
            return localeTag;
        }

        public int strength() {
            return strength;
        }

        public boolean caseLevel() {
            return caseLevel;
        }

        public int compareStrings(final String left, final String right) {
            if (simpleBinary) {
                return left.compareTo(right);
            }
            final int compared = collator.compare(left, right);
            if (compared != 0) {
                return compared;
            }
            if (caseLevel && !left.equals(right)) {
                return left.compareTo(right);
            }
            return 0;
        }

        /** Hash consistent with {@link #compareStrings}: strings that compare equal hash equally. */
        boolean isSimple() {
            return simpleBinary;
        }

        public int equalityHash(final String value) {
            return simpleBinary ? value.hashCode() : collator.getCollationKey(value).hashCode();
        }

        private static Config create(final String locale, final int strength, final boolean caseLevel) {
            if ("simple".equalsIgnoreCase(locale)) {
                return SIMPLE;
            }

            final Locale parsedLocale = Locale.forLanguageTag(locale);
            final Collator collator = Collator.getInstance(parsedLocale);
            collator.setStrength(toCollatorStrength(strength));
            collator.setDecomposition(Collator.CANONICAL_DECOMPOSITION);
            return new Config(parsedLocale.toLanguageTag(), strength, caseLevel, false, collator);
        }

        private static String readLocale(final Object localeValue) {
            if (localeValue == null) {
                return "simple";
            }
            if (localeValue instanceof BsonValue bsonValue) {
                if (!bsonValue.isString()) {
                    throw new IllegalArgumentException("collation.locale must be a string");
                }
                final String locale = bsonValue.asString().getValue();
                if (locale == null || locale.isBlank()) {
                    throw new IllegalArgumentException("collation.locale must not be blank");
                }
                return locale;
            }
            if (localeValue instanceof String locale) {
                if (locale.isBlank()) {
                    throw new IllegalArgumentException("collation.locale must not be blank");
                }
                return locale;
            }
            throw new IllegalArgumentException("collation.locale must be a string");
        }

        private static int readStrength(final Object strengthValue) {
            if (strengthValue == null) {
                return 3;
            }

            final Long parsed = parseIntegralLong(strengthValue);
            if (parsed == null) {
                throw new IllegalArgumentException("collation.strength must be an integer");
            }
            if (parsed < 1 || parsed > 5) {
                throw new IllegalArgumentException("collation.strength must be between 1 and 5");
            }
            return parsed.intValue();
        }

        private static boolean readCaseLevel(final Object caseLevelValue) {
            if (caseLevelValue == null) {
                return false;
            }
            if (caseLevelValue instanceof BsonValue bsonValue) {
                if (!bsonValue.isBoolean()) {
                    throw new IllegalArgumentException("collation.caseLevel must be a boolean");
                }
                return bsonValue.asBoolean().getValue();
            }
            if (caseLevelValue instanceof Boolean booleanValue) {
                return booleanValue;
            }
            throw new IllegalArgumentException("collation.caseLevel must be a boolean");
        }

        private static int toCollatorStrength(final int strength) {
            return switch (strength) {
                case 1 -> Collator.PRIMARY;
                case 2 -> Collator.SECONDARY;
                case 3 -> Collator.TERTIARY;
                case 4, 5 -> Collator.IDENTICAL;
                default -> throw new IllegalArgumentException("collation.strength must be between 1 and 5");
            };
        }

        private static Long parseIntegralLong(final Object value) {
            if (value instanceof BsonValue bsonValue) {
                if (bsonValue.isInt32()) {
                    return (long) bsonValue.asInt32().getValue();
                }
                if (bsonValue.isInt64()) {
                    return bsonValue.asInt64().getValue();
                }
                if (bsonValue.isDouble()) {
                    final double doubleValue = bsonValue.asDouble().getValue();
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

            if (value instanceof Number numberValue) {
                final double doubleValue = numberValue.doubleValue();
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
}
