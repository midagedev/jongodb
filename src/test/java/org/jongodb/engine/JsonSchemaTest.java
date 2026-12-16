package org.jongodb.engine;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.util.ArrayList;
import java.util.List;
import org.bson.Document;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

/** Expectations were taken from mongod 7.0. */
class JsonSchemaTest {
    @ParameterizedTest
    @CsvSource(delimiter = '|', value = {
        // schema of field a | accepted values | rejected values
        "{bsonType: ['string', 'null']}                                 | ['x', null]              | [1, [], {}]",
        "{type: 'boolean'}                                              | [true]                   | [1, 'true']",
        "{type: 'number'}                                               | [1, 2.5]                 | ['1']",
        "{minimum: 2, exclusiveMinimum: true}                           | [3, 'x']                 | [2, 1]",
        "{maximum: 5, exclusiveMaximum: true}                           | [4.9, null]              | [5, 6]",
        "{multipleOf: 0.1}                                              | [0.3, 2, 'x']            | [0.35]",
        "{minLength: 2, maxLength: 3}                                   | ['ab', '\uD83D\uDE00\uD83D\uDE00', 7] | ['a', 'abcd']",
        "{pattern: 'b+$'}                                               | ['abb', 7]               | ['ba']",
        "{items: {bsonType: 'int'}}                                     | [[], [1, 2], 'x']        | [[1, 'x']]",
        "{items: [{bsonType: 'int'}], additionalItems: false}           | [[], [1]]                | [['x'], [1, 2]]",
        "{items: [{bsonType: 'int'}], additionalItems: {minimum: 3}}    | [[1, 3]]                 | [[1, 2]]",
        "{additionalItems: false}                                       | [[1, 2]]                 | []",
        "{minItems: 1, maxItems: 2}                                     | [[1], [1, 2], 5]         | [[], [1, 2, 3]]",
        "{uniqueItems: true}                                            | [[1, 2], [{x: 1}, {x: 2}]] | [[1, 1.0], [{x: 1, y: 2}, {y: 2, x: 1}]]",
        "{enum: [1, 'x', {x: 1, y: 2}]}                                 | [1.0, 'x', {y: 2, x: 1}] | [2, [1], null]",
        "{required: ['x'], properties: {x: {bsonType: 'int'}}}          | [{x: 1}, 5]              | [{}, {x: 'y'}]",
        "{properties: {x: {}}, additionalProperties: false}             | [{x: 1}, {}]             | [{y: 1}]",
        "{patternProperties: {'^s_': {bsonType: 'string'}}, additionalProperties: {bsonType: 'int'}} | [{s_a: 'x', n: 1}] | [{s_a: 1}, {n: 'x'}]",
        "{minProperties: 1, maxProperties: 2}                           | [{x: 1}]                 | [{}, {x: 1, y: 1, z: 1}]",
        "{dependencies: {x: ['y']}}                                     | [{y: 1}, {x: 1, y: 1}]   | [{x: 1}]",
        "{dependencies: {x: {required: ['z']}}}                         | [{}, {x: 1, z: 1}]       | [{x: 1}]",
        "{allOf: [{minimum: 1}, {maximum: 3}]}                          | [2]                      | [0, 4]",
        "{anyOf: [{bsonType: 'string'}, {minimum: 3}]}                  | ['x', 3]                 | [2]",
        "{oneOf: [{minimum: 1}, {minimum: 5}]}                          | [2]                      | [0, 6]",
        "{not: {bsonType: 'int'}}                                       | ['x']                    | [1]",
        "{title: 'a', description: 'b'}                                 | [1, 'x']                 | []",
    })
    void evaluatesKeywords(final String schema, final String accepted, final String rejected) {
        final Document filter = Document.parse("{$jsonSchema: {properties: {a: " + schema + "}}}");
        assertEquals(List.of(), mismatches(filter, accepted, true));
        assertEquals(List.of(), mismatches(filter, rejected, false));
    }

    @ParameterizedTest
    @CsvSource(delimiter = '|', value = {
        "{foo: 1}                                   | 9     | Unknown $jsonSchema keyword: foo",
        "{properties: {a: {foo: 1}}}                | 9     | Unknown $jsonSchema keyword: foo",
        "{$ref: 'x'}                                | 9     | $jsonSchema keyword '$ref' is not currently supported",
        "{type: 'integer'}                          | 9     | $jsonSchema type 'integer' is not currently supported.",
        "{bsonType: 'boolean'}                      | 2     | Unknown type name alias: boolean",
        "{type: 'string', bsonType: 'string'}       | 9     | Cannot specify both $jsonSchema keywords 'type' and 'bsonType'",
        "{required: []}                             | 9     | $jsonSchema keyword 'required' cannot be an empty array",
        "{exclusiveMinimum: true}                   | 9     | $jsonSchema keyword 'minimum' must be a present if exclusiveMinimum is present",
        "{minimum: 1, exclusiveMinimum: 5}          | 14    | $jsonSchema keyword 'exclusiveMinimum' must be a boolean",
        "{minLength: -1}                            | 9     | Expected a non-negative number in: minLength: -1",
        "{multipleOf: 0}                            | 9     | $jsonSchema keyword 'multipleOf' must have a positive value",
        "{allOf: []}                                | 2     | $jsonSchema keyword 'allOf' must be a non-empty array",
        "{items: 1}                                 | 14    | $jsonSchema keyword 'items' must be an array or an object, not int",
        "{dependencies: {a: ['b', 'b']}}            | 9     | array 'a' in $jsonSchema keyword 'dependencies' contains duplicate element: b",
    })
    void rejectsMalformedSchemasWithServerCodes(final String schema, final int code, final String message) {
        final InvalidQueryException error = assertThrows(
                InvalidQueryException.class, () -> JsonSchema.parse(Document.parse(schema.replace("$ref", "'$ref'"))));
        assertEquals(message, error.getMessage());
        assertEquals(code, error.code());
    }

    @ParameterizedTest
    @ValueSource(strings = {"encrypt", "encryptMetadata"})
    void rejectsEncryptionKeywordsAsUnsupported(final String keyword) {
        assertThrows(
                UnsupportedFeatureException.class,
                () -> JsonSchema.parse(new Document(keyword, new Document())));
    }

    private static List<Object> mismatches(final Document filter, final String values, final boolean expected) {
        final List<Object> mismatches = new ArrayList<>();
        for (final Object value : Document.parse("{v: " + values + "}").getList("v", Object.class)) {
            if (QueryMatcher.matches(new Document("a", value), filter) != expected) {
                mismatches.add(value);
            }
        }
        return mismatches;
    }
}
