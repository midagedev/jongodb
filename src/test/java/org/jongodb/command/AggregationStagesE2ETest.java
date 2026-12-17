package org.jongodb.command;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.util.List;
import java.util.stream.Collectors;
import org.bson.BsonDocument;
import org.bson.BsonString;
import org.bson.json.JsonMode;
import org.bson.json.JsonWriterSettings;
import org.jongodb.engine.InMemoryEngineStore;
import org.junit.jupiter.api.Test;

/** Aggregation stages end to end. Expected values were recorded from MongoDB 7.0. */
class AggregationStagesE2ETest {
    private static final JsonWriterSettings SHELL =
            JsonWriterSettings.builder().outputMode(JsonMode.SHELL).build();

    private final CommandDispatcher dispatcher =
            new CommandDispatcher(new EngineBackedCommandStore(new InMemoryEngineStore()));

    @Test
    void projectsNestedFieldsThroughArrays() {
        insert("""
                {_id: 1, cust: 10, status: "paid", items: [{sku: "a", qty: 2}, {sku: "b", qty: 1}], ship: {city: "X", zip: 1}},
                {_id: 2, cust: 11, status: "new", items: [{sku: "b", qty: 3}], ship: {city: "Y"}},
                {_id: 3, cust: 10, status: "paid", items: [], ship: null},
                {_id: 4, status: "void", items: {sku: "c", qty: 5}, ship: [{city: "Z", zip: 2}, 7]}""");
        assertResult(
                """
                {aggregate: "c", pipeline: [{$project: {"items.sku": 1, "ship.city": 1}}], cursor: {}}""",
                """
                {"_id": 1, "items": [{"sku": "a"}, {"sku": "b"}], "ship": {"city": "X"}}
                {"_id": 2, "items": [{"sku": "b"}], "ship": {"city": "Y"}}
                {"_id": 3, "items": []}
                {"_id": 4, "items": {"sku": "c"}, "ship": [{"city": "Z"}]}""");
        assertResult(
                """
                {aggregate: "c", pipeline: [{$project: {_id: 0, items: {qty: 1}, ship: {city: 1, copy: "$status"}}}], cursor: {}}""",
                """
                {"items": [{"qty": 2}, {"qty": 1}], "ship": {"city": "X", "copy": "paid"}}
                {"items": [{"qty": 3}], "ship": {"city": "Y", "copy": "new"}}
                {"items": [], "ship": {"copy": "paid"}}
                {"items": {"qty": 5}, "ship": [{"city": "Z", "copy": "void"}, {"copy": "void"}]}""");
        assertResult(
                """
                {aggregate: "c", pipeline: [{$project: {"items.sku": 0, ship: {zip: 0}, cust: 0}}], cursor: {}}""",
                """
                {"_id": 1, "status": "paid", "items": [{"qty": 2}, {"qty": 1}], "ship": {"city": "X"}}
                {"_id": 2, "status": "new", "items": [{"qty": 3}], "ship": {"city": "Y"}}
                {"_id": 3, "status": "paid", "items": [], "ship": null}
                {"_id": 4, "status": "void", "items": {"qty": 5}, "ship": [{"city": "Z"}, 7]}""");
        assertResult(
                """
                {aggregate: "c", pipeline: [{$unset: ["items.qty", "ship.city", "cust"]}], cursor: {}}""",
                """
                {"_id": 1, "status": "paid", "items": [{"sku": "a"}, {"sku": "b"}], "ship": {"zip": 1}}
                {"_id": 2, "status": "new", "items": [{"sku": "b"}], "ship": {}}
                {"_id": 3, "status": "paid", "items": [], "ship": null}
                {"_id": 4, "status": "void", "items": {"sku": "c"}, "ship": [{"zip": 2}, 7]}""");
    }

    @Test
    void addFieldsMergesNestedDocumentsAndMapsArrays() {
        insert("""
                {_id: 1, cust: 10, status: "paid", items: [{sku: "a", qty: 2}, {sku: "b", qty: 1}], ship: {city: "X", zip: 1}},
                {_id: 2, cust: 11, status: "new", items: [{sku: "b", qty: 3}], ship: {city: "Y"}},
                {_id: 3, cust: 10, status: "paid", items: [], ship: null},
                {_id: 4, status: "void", items: {sku: "c", qty: 5}, ship: [{city: "Z", zip: 2}, 7]}""");
        assertResult(
                """
                {aggregate: "c", pipeline: [{$match: {_id: {$in: [1, 4]}}}, {$set: {ship: {zip: 9, country: "$status"}}}, {$project: {ship: 1}}], cursor: {}}""",
                """
                {"_id": 1, "ship": {"city": "X", "zip": 9, "country": "paid"}}
                {"_id": 4, "ship": [{"city": "Z", "zip": 9, "country": "void"}, {"zip": 9, "country": "void"}]}""");
        assertResult(
                """
                {aggregate: "c", pipeline: [{$match: {_id: {$in: [1, 3, 4]}}}, {$addFields: {"items.seen": true, "ship.n": "$cust"}}, {$project: {items: 1, ship: 1}}], cursor: {}}""",
                """
                {"_id": 1, "items": [{"sku": "a", "qty": 2, "seen": true}, {"sku": "b", "qty": 1, "seen": true}], "ship": {"city": "X", "zip": 1, "n": 10}}
                {"_id": 3, "items": [], "ship": {"n": 10}}
                {"_id": 4, "items": {"sku": "c", "qty": 5, "seen": true}, "ship": [{"city": "Z", "zip": 2}, {}]}""");
        assertResult(
                """
                {aggregate: "c", pipeline: [{$match: {_id: 1}}, {$set: {status: {a: {b: "$missing", c: 1}}, "items.sku": "$$REMOVE"}}], cursor: {}}""",
                """
                {"_id": 1, "cust": 10, "status": {"a": {"c": 1}}, "items": [{"qty": 2}, {"qty": 1}], "ship": {"city": "X", "zip": 1}}""");
    }

    @Test
    void keepsFieldOrderOfComputedOutput() {
        insert("""
                {_id: 1, cust: 10, status: "paid", items: [{sku: "a", qty: 2}, {sku: "b", qty: 1}], ship: {city: "X", zip: 1}},
                {_id: 2, cust: 11, status: "new", items: [{sku: "b", qty: 3}], ship: {city: "Y"}},
                {_id: 3, cust: 10, status: "paid", items: [], ship: null},
                {_id: 4, status: "void", items: {sku: "c", qty: 5}, ship: [{city: "Z", zip: 2}, 7]}""");
        assertResult(
                """
                {aggregate: "c", pipeline: [{$match: {_id: 2}}, {$project: {total: "$cust", ship: 1, status: 1, _id: 1}}], cursor: {}}""",
                """
                {"_id": 2, "status": "new", "ship": {"city": "Y"}, "total": 11}""");
        assertResult(
                """
                {aggregate: "c", pipeline: [{$match: {_id: 2}}, {$set: {cust: "x", extra: 1}}], cursor: {}}""",
                """
                {"_id": 2, "cust": "x", "status": "new", "items": [{"sku": "b", "qty": 3}], "ship": {"city": "Y"}, "extra": 1}""");
    }

    @Test
    void pushAndAddToSetSkipMissingFields() {
        insert("""
                {_id: 1, cust: 10, status: "paid", items: [{sku: "a", qty: 2}, {sku: "b", qty: 1}], ship: {city: "X", zip: 1}},
                {_id: 2, cust: 11, status: "new", items: [{sku: "b", qty: 3}], ship: {city: "Y"}},
                {_id: 3, cust: 10, status: "paid", items: [], ship: null},
                {_id: 4, status: "void", items: {sku: "c", qty: 5}, ship: [{city: "Z", zip: 2}, 7]}""");
        assertResult(
                """
                {aggregate: "c", pipeline: [{$sort: {_id: 1}}, {$group: {_id: null, all: {$push: "$cust"}, docs: {$push: {c: "$cust"}}, last: {$last: "$cust"}}}], cursor: {}}""",
                """
                {"_id": null, "all": [10, 11, 10], "docs": [{"c": 10}, {"c": 11}, {"c": 10}, {}], "last": null}""");
        assertResult(
                """
                {aggregate: "c", pipeline: [{$match: {_id: {$gte: 3}}}, {$group: {_id: null, set: {$addToSet: "$cust"}, none: {$addToSet: "$nope"}}}], cursor: {}}""",
                """
                {"_id": null, "set": [10], "none": []}""");
    }

    @Test
    void sortByCountAndCountReturnInts() {
        insert("""
                {_id: 1, cust: 10, status: "paid", items: [{sku: "a", qty: 2}, {sku: "b", qty: 1}], ship: {city: "X", zip: 1}},
                {_id: 2, cust: 11, status: "new", items: [{sku: "b", qty: 3}], ship: {city: "Y"}},
                {_id: 3, cust: 10, status: "paid", items: [], ship: null},
                {_id: 4, status: "void", items: {sku: "c", qty: 5}, ship: [{city: "Z", zip: 2}, 7]}""");
        assertResult(
                """
                {aggregate: "c", pipeline: [{$sortByCount: "$status"}, {$limit: 1}], cursor: {}}""",
                """
                {"_id": "paid", "count": 2}""");
        assertResult(
                """
                {aggregate: "c", pipeline: [{$group: {_id: "$cust", n: {$count: {}}}}, {$sort: {_id: 1}}], cursor: {}}""",
                """
                {"_id": null, "n": 1}
                {"_id": 10, "n": 2}
                {"_id": 11, "n": 1}""");
    }

    @Test
    void sortUsesArrayElementsAndCompoundKeys() {
        insert("""
                {_id: 1, cust: 10, status: "paid", items: [{sku: "a", qty: 2}, {sku: "b", qty: 1}], ship: {city: "X", zip: 1}},
                {_id: 2, cust: 11, status: "new", items: [{sku: "b", qty: 3}], ship: {city: "Y"}},
                {_id: 3, cust: 10, status: "paid", items: [], ship: null},
                {_id: 4, status: "void", items: {sku: "c", qty: 5}, ship: [{city: "Z", zip: 2}, 7]}""");
        assertResult(
                """
                {aggregate: "c", pipeline: [{$sort: {"items.qty": -1}}, {$project: {_id: 1}}], cursor: {}}""",
                """
                {"_id": 4}
                {"_id": 2}
                {"_id": 1}
                {"_id": 3}""");
        assertResult(
                """
                {aggregate: "c", pipeline: [{$sort: {"items.sku": 1, _id: -1}}, {$project: {_id: 1}}], cursor: {}}""",
                """
                {"_id": 3}
                {"_id": 1}
                {"_id": 2}
                {"_id": 4}""");
    }

    @Test
    void groupTopAndBottom() {
        insert("""
                {_id: 1, g: "a", v: 1, d: ISODate("2026-01-01T00:00:00Z")},
                {_id: 2, g: "a", v: 2, d: ISODate("2026-01-02T00:00:00Z"), q: 10},
                {_id: 3, g: "a", v: 2, d: ISODate("2026-01-05T00:00:00Z")},
                {_id: 4, g: "b", v: 4, d: ISODate("2026-02-01T00:00:00Z"), q: 20},
                {_id: 5, g: "b", v: 7, d: ISODate("2026-02-03T00:00:00Z"), q: null}""");
        assertResult(
                """
                {aggregate: "c", pipeline: [{$group: {_id: "$g", top: {$top: {sortBy: {v: -1, _id: 1}, output: ["$_id", "$q"]}}, bottom: {$bottom: {sortBy: {v: -1, _id: 1}, output: "$_id"}}}}, {$sort: {_id: 1}}], cursor: {}}""",
                """
                {"_id": "a", "top": [2, 10], "bottom": 1}
                {"_id": "b", "top": [5, null], "bottom": 4}""");
    }

    @Test
    void bucketGroupsByBoundaries() {
        insert("""
                {_id: 1, g: "a", v: 1, d: ISODate("2026-01-01T00:00:00Z")},
                {_id: 2, g: "a", v: 2, d: ISODate("2026-01-02T00:00:00Z"), q: 10},
                {_id: 3, g: "a", v: 2, d: ISODate("2026-01-05T00:00:00Z")},
                {_id: 4, g: "b", v: 4, d: ISODate("2026-02-01T00:00:00Z"), q: 20},
                {_id: 5, g: "b", v: 7, d: ISODate("2026-02-03T00:00:00Z"), q: null}""");
        assertResult(
                """
                {aggregate: "c", pipeline: [{$bucket: {groupBy: "$v", boundaries: [0, 2, 5]}}], cursor: {}}""",
                """
                rejected""");
        assertResult(
                """
                {aggregate: "c", pipeline: [{$bucket: {groupBy: "$v", boundaries: [0, 2, 5], default: "other"}}], cursor: {}}""",
                """
                {"_id": 0, "count": 1}
                {"_id": 2, "count": 3}
                {"_id": "other", "count": 1}""");
        assertResult(
                """
                {aggregate: "c", pipeline: [{$bucket: {groupBy: "$v", boundaries: [2, 5], default: 0, output: {ids: {$push: "$_id"}, sum: {$sum: "$v"}}}}], cursor: {}}""",
                """
                {"_id": 0, "ids": [1, 5], "sum": 8}
                {"_id": 2, "ids": [2, 3, 4], "sum": 8}""");
        assertResult(
                """
                {aggregate: "c", pipeline: [{$bucket: {groupBy: "$v", boundaries: [5, 2], default: "x"}}], cursor: {}}""",
                """
                rejected""");
    }

    @Test
    void bucketAutoBalancesBucketsAndRoundsBoundaries() {
        insert("""
                {_id: 1, g: "a", v: 1, d: ISODate("2026-01-01T00:00:00Z")},
                {_id: 2, g: "a", v: 2, d: ISODate("2026-01-02T00:00:00Z"), q: 10},
                {_id: 3, g: "a", v: 2, d: ISODate("2026-01-05T00:00:00Z")},
                {_id: 4, g: "b", v: 4, d: ISODate("2026-02-01T00:00:00Z"), q: 20},
                {_id: 5, g: "b", v: 7, d: ISODate("2026-02-03T00:00:00Z"), q: null}""");
        assertResult(
                """
                {aggregate: "c", pipeline: [{$bucketAuto: {groupBy: "$v", buckets: 2}}], cursor: {}}""",
                """
                {"_id": {"min": 1, "max": 4}, "count": 3}
                {"_id": {"min": 4, "max": 7}, "count": 2}""");
        assertResult(
                """
                {aggregate: "c", pipeline: [{$bucketAuto: {groupBy: "$v", buckets: 3, output: {ids: {$push: "$_id"}}}}], cursor: {}}""",
                """
                {"_id": {"min": 1, "max": 4}, "ids": [1, 2, 3]}
                {"_id": {"min": 4, "max": 7}, "ids": [4, 5]}""");
        assertResult(
                """
                {aggregate: "c", pipeline: [{$bucketAuto: {groupBy: "$v", buckets: 2, granularity: "R5"}}], cursor: {}}""",
                """
                {"_id": {"min": 0.63, "max": 2.5}, "count": 3}
                {"_id": {"min": 2.5, "max": 10.0}, "count": 2}""");
        assertResult(
                """
                {aggregate: "c", pipeline: [{$bucketAuto: {groupBy: "$v", buckets: 2, granularity: "POWERSOF2"}}], cursor: {}}""",
                """
                {"_id": {"min": 0.5, "max": 4}, "count": 3}
                {"_id": {"min": 4, "max": 8}, "count": 2}""");
        assertResult(
                """
                {aggregate: "c", pipeline: [{$bucketAuto: {groupBy: "$v", buckets: 2, granularity: "1-2-5"}}], cursor: {}}""",
                """
                {"_id": {"min": 0.5, "max": 5.0}, "count": 4}
                {"_id": {"min": 5.0, "max": 10.0}, "count": 1}""");
    }

    @Test
    void sampleReturnsDistinctDocuments() {
        insert("""
                {_id: 1, g: "a", v: 1, d: ISODate("2026-01-01T00:00:00Z")},
                {_id: 2, g: "a", v: 2, d: ISODate("2026-01-02T00:00:00Z"), q: 10},
                {_id: 3, g: "a", v: 2, d: ISODate("2026-01-05T00:00:00Z")},
                {_id: 4, g: "b", v: 4, d: ISODate("2026-02-01T00:00:00Z"), q: 20},
                {_id: 5, g: "b", v: 7, d: ISODate("2026-02-03T00:00:00Z"), q: null}""");
        assertResult(
                """
                {aggregate: "c", pipeline: [{$sample: {size: 3}}, {$group: {_id: "$_id"}}, {$count: "n"}], cursor: {}}""",
                """
                {"n": 3}""");
        assertResult(
                """
                {aggregate: "c", pipeline: [{$sample: {size: 50}}, {$sort: {_id: 1}}, {$project: {_id: 1}}], cursor: {}}""",
                """
                {"_id": 1}
                {"_id": 2}
                {"_id": 3}
                {"_id": 4}
                {"_id": 5}""");
    }

    @Test
    void redactPrunesAndDescends() {
        insert("""
                {_id: 1, cust: 10, status: "paid", items: [{sku: "a", qty: 2}, {sku: "b", qty: 1}], ship: {city: "X", zip: 1}},
                {_id: 2, cust: 11, status: "new", items: [{sku: "b", qty: 3}], ship: {city: "Y"}},
                {_id: 3, cust: 10, status: "paid", items: [], ship: null},
                {_id: 4, status: "void", items: {sku: "c", qty: 5}, ship: [{city: "Z", zip: 2}, 7]}""");
        assertResult(
                """
                {aggregate: "c", pipeline: [{$redact: {$cond: [{$eq: ["$status", "paid"]}, "$$KEEP", "$$PRUNE"]}}, {$project: {_id: 1}}], cursor: {}}""",
                """
                {"_id": 1}
                {"_id": 3}""");
        assertResult(
                """
                {aggregate: "c", pipeline: [{$match: {_id: 1}}, {$redact: {$cond: [{$eq: ["$sku", "b"]}, "$$PRUNE", "$$DESCEND"]}}], cursor: {}}""",
                """
                {"_id": 1, "cust": 10, "status": "paid", "items": [{"sku": "a", "qty": 2}], "ship": {"city": "X", "zip": 1}}""");
    }

    @Test
    void densifyFillsNumberAndDateGaps() {
        insert("""
                {_id: 1, g: "a", v: 1, d: ISODate("2026-01-01T00:00:00Z")},
                {_id: 2, g: "a", v: 2, d: ISODate("2026-01-02T00:00:00Z"), q: 10},
                {_id: 3, g: "a", v: 2, d: ISODate("2026-01-05T00:00:00Z")},
                {_id: 4, g: "b", v: 4, d: ISODate("2026-02-01T00:00:00Z"), q: 20},
                {_id: 5, g: "b", v: 7, d: ISODate("2026-02-03T00:00:00Z"), q: null}""");
        assertResult(
                """
                {aggregate: "c", pipeline: [{$project: {g: 1, v: 1}}, {$densify: {field: "v", range: {step: 2, bounds: "full"}}}], cursor: {}}""",
                """
                {"_id": 1, "g": "a", "v": 1}
                {"_id": 2, "g": "a", "v": 2}
                {"_id": 3, "g": "a", "v": 2}
                {"v": 3}
                {"_id": 4, "g": "b", "v": 4}
                {"v": 5}
                {"_id": 5, "g": "b", "v": 7}""");
        assertResult(
                """
                {aggregate: "c", pipeline: [{$project: {g: 1, v: 1}}, {$densify: {field: "v", partitionByFields: ["g"], range: {step: 2, bounds: "partition"}}}], cursor: {}}""",
                """
                {"_id": 1, "g": "a", "v": 1}
                {"_id": 2, "g": "a", "v": 2}
                {"_id": 3, "g": "a", "v": 2}
                {"_id": 4, "g": "b", "v": 4}
                {"g": "b", "v": 6}
                {"_id": 5, "g": "b", "v": 7}""");
        assertResult(
                """
                {aggregate: "c", pipeline: [{$project: {g: 1, v: 1}}, {$densify: {field: "v", partitionByFields: ["g"], range: {step: 2, bounds: [1, 7]}}}, {$sort: {g: 1, v: 1, _id: 1}}], cursor: {}}""",
                """
                {"_id": 1, "g": "a", "v": 1}
                {"_id": 2, "g": "a", "v": 2}
                {"_id": 3, "g": "a", "v": 2}
                {"g": "a", "v": 3}
                {"g": "a", "v": 5}
                {"g": "b", "v": 1}
                {"g": "b", "v": 3}
                {"_id": 4, "g": "b", "v": 4}
                {"g": "b", "v": 5}
                {"_id": 5, "g": "b", "v": 7}""");
        assertResult(
                """
                {aggregate: "c", pipeline: [{$match: {g: "a"}}, {$project: {d: 1}}, {$densify: {field: "d", range: {step: 1, unit: "day", bounds: "full"}}}], cursor: {}}""",
                """
                {"_id": 1, "d": ISODate("2026-01-01T00:00:00.000Z")}
                {"_id": 2, "d": ISODate("2026-01-02T00:00:00.000Z")}
                {"d": ISODate("2026-01-03T00:00:00.000Z")}
                {"d": ISODate("2026-01-04T00:00:00.000Z")}
                {"_id": 3, "d": ISODate("2026-01-05T00:00:00.000Z")}""");
        assertResult(
                """
                {aggregate: "c", pipeline: [{$densify: {field: "d", range: {step: 1, bounds: [ISODate("2026-01-01T00:00:00Z"), ISODate("2026-01-03T00:00:00Z")]}}}], cursor: {}}""",
                """
                rejected""");
    }

    @Test
    void densifyStartsPartitionsLikeTheServer() {
        insert("""
                {_id: 1, g: 1, n: 1, d: ISODate("2026-03-31T00:00:00Z")},
                {_id: 2, g: 2, n: 2, d: ISODate("2026-06-30T00:00:00Z")},
                {_id: 3, g: 3, n: 5, d: ISODate("2026-03-31T00:00:00Z")}""");
        assertResult(
                """
                {aggregate: "c", pipeline: [{$densify: {field: "n", partitionByFields: ["g"], range: {step: 2, bounds: [3, 7]}}}, {$sort: {g: 1, n: 1, _id: 1}}, {$project: {g: 1, n: 1}}], cursor: {}}""",
                """
                {"_id": 1, "g": 1, "n": 1}
                {"g": 1, "n": 3}
                {"g": 1, "n": 5}
                {"_id": 2, "g": 2, "n": 2}
                {"g": 3, "n": 3}
                {"_id": 3, "g": 3, "n": 5}""");
        assertResult(
                """
                {aggregate: "c", pipeline: [{$densify: {field: "d", partitionByFields: ["g"], range: {step: 1, unit: "month", bounds: "full"}}}, {$sort: {g: 1, d: 1, _id: 1}}, {$project: {g: 1, d: 1}}], cursor: {}}""",
                """
                {"_id": 1, "g": 1, "d": ISODate("2026-03-31T00:00:00.000Z")}
                {"g": 1, "d": ISODate("2026-04-30T00:00:00.000Z")}
                {"g": 1, "d": ISODate("2026-05-30T00:00:00.000Z")}
                {"g": 2, "d": ISODate("2026-03-28T00:00:00.000Z")}
                {"g": 2, "d": ISODate("2026-04-28T00:00:00.000Z")}
                {"g": 2, "d": ISODate("2026-05-28T00:00:00.000Z")}
                {"g": 2, "d": ISODate("2026-06-28T00:00:00.000Z")}
                {"_id": 2, "g": 2, "d": ISODate("2026-06-30T00:00:00.000Z")}
                {"g": 3, "d": ISODate("2026-03-28T00:00:00.000Z")}
                {"_id": 3, "g": 3, "d": ISODate("2026-03-31T00:00:00.000Z")}
                {"g": 3, "d": ISODate("2026-04-28T00:00:00.000Z")}
                {"g": 3, "d": ISODate("2026-05-28T00:00:00.000Z")}
                {"g": 3, "d": ISODate("2026-06-28T00:00:00.000Z")}""");
    }

    @Test
    void fillUsesValuesAndMethods() {
        insert("""
                {_id: 1, g: "a", v: 1, d: ISODate("2026-01-01T00:00:00Z")},
                {_id: 2, g: "a", v: 2, d: ISODate("2026-01-02T00:00:00Z"), q: 10},
                {_id: 3, g: "a", v: 2, d: ISODate("2026-01-05T00:00:00Z")},
                {_id: 4, g: "b", v: 4, d: ISODate("2026-02-01T00:00:00Z"), q: 20},
                {_id: 5, g: "b", v: 7, d: ISODate("2026-02-03T00:00:00Z"), q: null}""");
        assertResult(
                """
                {aggregate: "c", pipeline: [{$fill: {output: {q: {value: {$multiply: ["$v", 100]}}}}}, {$project: {q: 1}}], cursor: {}}""",
                """
                {"_id": 1, "q": 100}
                {"_id": 2, "q": 10}
                {"_id": 3, "q": 200}
                {"_id": 4, "q": 20}
                {"_id": 5, "q": 700}""");
        assertResult(
                """
                {aggregate: "c", pipeline: [{$fill: {sortBy: {_id: 1}, output: {q: {method: "locf"}}}}, {$project: {q: 1}}], cursor: {}}""",
                """
                {"_id": 1, "q": null}
                {"_id": 2, "q": 10}
                {"_id": 3, "q": 10}
                {"_id": 4, "q": 20}
                {"_id": 5, "q": 20}""");
        assertResult(
                """
                {aggregate: "c", pipeline: [{$fill: {partitionByFields: ["g"], sortBy: {_id: 1}, output: {q: {method: "locf"}}}}, {$project: {q: 1}}], cursor: {}}""",
                """
                {"_id": 1, "q": null}
                {"_id": 2, "q": 10}
                {"_id": 3, "q": 10}
                {"_id": 4, "q": 20}
                {"_id": 5, "q": 20}""");
        assertResult(
                """
                {aggregate: "c", pipeline: [{$fill: {sortBy: {_id: 1}, output: {q: {method: "linear"}}}}, {$project: {q: 1}}], cursor: {}}""",
                """
                {"_id": 1, "q": null}
                {"_id": 2, "q": 10}
                {"_id": 3, "q": 15.0}
                {"_id": 4, "q": 20}
                {"_id": 5, "q": null}""");
    }

    @Test
    void windowsOverDocuments() {
        insert("""
                {_id: 1, g: "a", v: 1, d: ISODate("2026-01-01T00:00:00Z")},
                {_id: 2, g: "a", v: 2, d: ISODate("2026-01-02T00:00:00Z"), q: 10},
                {_id: 3, g: "a", v: 2, d: ISODate("2026-01-05T00:00:00Z")},
                {_id: 4, g: "b", v: 4, d: ISODate("2026-02-01T00:00:00Z"), q: 20},
                {_id: 5, g: "b", v: 7, d: ISODate("2026-02-03T00:00:00Z"), q: null}""");
        assertResult(
                """
                {aggregate: "c", pipeline: [{$setWindowFields: {partitionBy: "$g", sortBy: {_id: 1}, output: {sum: {$sum: "$v", window: {documents: ["unbounded", "current"]}}, avg: {$avg: "$v", window: {documents: [-1, 1]}}, all: {$push: "$v"}}}}, {$project: {sum: 1, avg: 1, all: 1}}], cursor: {}}""",
                """
                {"_id": 1, "sum": 1, "avg": 1.5, "all": [1, 2, 2]}
                {"_id": 2, "sum": 3, "avg": 1.6666666666666667, "all": [1, 2, 2]}
                {"_id": 3, "sum": 5, "avg": 2.0, "all": [1, 2, 2]}
                {"_id": 4, "sum": 4, "avg": 5.5, "all": [4, 7]}
                {"_id": 5, "sum": 11, "avg": 5.5, "all": [4, 7]}""");
        assertResult(
                """
                {aggregate: "c", pipeline: [{$setWindowFields: {sortBy: {_id: 1}, output: {next: {$first: "$v", window: {documents: [1, 1]}}, "w.n": {$count: {}, window: {documents: ["current", "unbounded"]}}}}}, {$project: {next: 1, w: 1}}], cursor: {}}""",
                """
                {"_id": 1, "next": 2, "w": {"n": 5}}
                {"_id": 2, "next": 2, "w": {"n": 4}}
                {"_id": 3, "next": 4, "w": {"n": 3}}
                {"_id": 4, "next": 7, "w": {"n": 2}}
                {"_id": 5, "next": null, "w": {"n": 1}}""");
    }

    @Test
    void windowsOverRanges() {
        insert("""
                {_id: 1, g: "a", v: 1, d: ISODate("2026-01-01T00:00:00Z")},
                {_id: 2, g: "a", v: 2, d: ISODate("2026-01-02T00:00:00Z"), q: 10},
                {_id: 3, g: "a", v: 2, d: ISODate("2026-01-05T00:00:00Z")},
                {_id: 4, g: "b", v: 4, d: ISODate("2026-02-01T00:00:00Z"), q: 20},
                {_id: 5, g: "b", v: 7, d: ISODate("2026-02-03T00:00:00Z"), q: null}""");
        assertResult(
                """
                {aggregate: "c", pipeline: [{$setWindowFields: {sortBy: {v: 1}, output: {near: {$push: "$_id", window: {range: [-1, 0]}}, sum: {$sum: "$v", window: {range: ["unbounded", "current"]}}}}}, {$project: {near: 1, sum: 1}}], cursor: {}}""",
                """
                {"_id": 1, "near": [1], "sum": 1}
                {"_id": 2, "near": [1, 2, 3], "sum": 3}
                {"_id": 3, "near": [1, 2, 3], "sum": 5}
                {"_id": 4, "near": [4], "sum": 9}
                {"_id": 5, "near": [5], "sum": 16}""");
        assertResult(
                """
                {aggregate: "c", pipeline: [{$setWindowFields: {sortBy: {d: 1}, output: {week: {$push: "$_id", window: {range: [-7, 0], unit: "day"}}, month: {$sum: 1, window: {range: [-1, 0], unit: "month"}}}}}, {$project: {week: 1, month: 1}}], cursor: {}}""",
                """
                {"_id": 1, "week": [1], "month": 1}
                {"_id": 2, "week": [1, 2], "month": 2}
                {"_id": 3, "week": [1, 2, 3], "month": 3}
                {"_id": 4, "week": [4], "month": 4}
                {"_id": 5, "week": [4, 5], "month": 3}""");
        assertResult(
                """
                {aggregate: "c", pipeline: [{$setWindowFields: {sortBy: {d: 1}, output: {x: {$sum: 1, window: {range: [-7, 0]}}}}}], cursor: {}}""",
                """
                rejected""");
    }

    @Test
    void windowRanksShiftAndNumbersReturnInts() {
        insert("""
                {_id: 1, g: "a", v: 1, d: ISODate("2026-01-01T00:00:00Z")},
                {_id: 2, g: "a", v: 2, d: ISODate("2026-01-02T00:00:00Z"), q: 10},
                {_id: 3, g: "a", v: 2, d: ISODate("2026-01-05T00:00:00Z")},
                {_id: 4, g: "b", v: 4, d: ISODate("2026-02-01T00:00:00Z"), q: 20},
                {_id: 5, g: "b", v: 7, d: ISODate("2026-02-03T00:00:00Z"), q: null}""");
        assertResult(
                """
                {aggregate: "c", pipeline: [{$setWindowFields: {sortBy: {v: 1}, output: {r: {$rank: {}}, dr: {$denseRank: {}}, n: {$documentNumber: {}}, prev: {$shift: {output: "$q", by: -1, default: "none"}}}}}, {$project: {r: 1, dr: 1, n: 1, prev: 1}}], cursor: {}}""",
                """
                {"_id": 1, "r": 1, "dr": 1, "n": 1, "prev": "none"}
                {"_id": 2, "r": 2, "dr": 2, "n": 2, "prev": "none"}
                {"_id": 3, "r": 2, "dr": 2, "n": 3, "prev": 10}
                {"_id": 4, "r": 4, "dr": 3, "n": 4, "prev": "none"}
                {"_id": 5, "r": 5, "dr": 4, "n": 5, "prev": 20}""");
    }

    @Test
    void graphLookupDepthAndRestriction() {
        insert("""
                {_id: "ceo", level: 3}, {_id: "cto", boss: "ceo", level: 2}, {_id: "dev", boss: "cto", level: 1}, {_id: "ops", boss: "cto", level: 1}""");
        assertResult(
                """
                {aggregate: "c", pipeline: [{$match: {_id: "dev"}}, {$graphLookup: {from: "c", startWith: "$boss", connectFromField: "boss", connectToField: "_id", as: "up", depthField: "depth"}}, {$unwind: "$up"}, {$sort: {"up.depth": 1}}], cursor: {}}""",
                """
                {"_id": "dev", "boss": "cto", "level": 1, "up": {"_id": "cto", "boss": "ceo", "level": 2, "depth": NumberLong(0)}}
                {"_id": "dev", "boss": "cto", "level": 1, "up": {"_id": "ceo", "level": 3, "depth": NumberLong(1)}}""");
        assertResult(
                """
                {aggregate: "c", pipeline: [{$match: {_id: "dev"}}, {$graphLookup: {from: "c", startWith: "$boss", connectFromField: "boss", connectToField: "_id", as: "up", maxDepth: 0, depthField: "info.depth"}}], cursor: {}}""",
                """
                {"_id": "dev", "boss": "cto", "level": 1, "up": [{"_id": "cto", "boss": "ceo", "level": 2, "info": {"depth": NumberLong(0)}}]}""");
        assertResult(
                """
                {aggregate: "c", pipeline: [{$match: {_id: "dev"}}, {$graphLookup: {from: "c", startWith: "$boss", connectFromField: "boss", connectToField: "_id", as: "up", restrictSearchWithMatch: {level: {$lt: 3}}}}], cursor: {}}""",
                """
                {"_id": "dev", "boss": "cto", "level": 1, "up": [{"_id": "cto", "boss": "ceo", "level": 2}]}""");
    }

    @Test
    void lookupMatchesArraysAndMissingFields() {
        insert("""
                {_id: 1, cust: 10, status: "paid", items: [{sku: "a", qty: 2}, {sku: "b", qty: 1}], ship: {city: "X", zip: 1}},
                {_id: 2, cust: 11, status: "new", items: [{sku: "b", qty: 3}], ship: {city: "Y"}},
                {_id: 3, cust: 10, status: "paid", items: [], ship: null},
                {_id: 4, status: "void", items: {sku: "c", qty: 5}, ship: [{city: "Z", zip: 2}, 7]}""");
        assertResult(
                """
                {aggregate: "c", pipeline: [{$match: {_id: {$gte: 3}}}, {$lookup: {from: "c", localField: "cust", foreignField: "cust", as: "same"}}, {$project: {"same._id": 1}}], cursor: {}}""",
                """
                {"_id": 3, "same": [{"_id": 1}, {"_id": 3}]}
                {"_id": 4, "same": [{"_id": 4}]}""");
        assertResult(
                """
                {aggregate: "c", pipeline: [{$match: {_id: 2}}, {$lookup: {from: "c", localField: "items.sku", foreignField: "items.sku", as: "ship.same"}}, {$project: {"ship.same._id": 1, "ship.city": 1}}], cursor: {}}""",
                """
                {"_id": 2, "ship": {"city": "Y", "same": [{"_id": 1}, {"_id": 2}]}}""");
        assertResult(
                """
                {aggregate: "c", pipeline: [{$match: {_id: 1}}, {$lookup: {from: "c", localField: "cust", foreignField: "cust", let: {s: "$status"}, pipeline: [{$match: {$expr: {$eq: ["$status", "$$s"]}}}, {$project: {_id: 1}}], as: "same"}}, {$project: {same: 1}}], cursor: {}}""",
                """
                {"_id": 1, "same": [{"_id": 1}, {"_id": 3}]}""");
    }

    @Test
    void documentsStageNeedsNoCollection() {
        insert("""
                {_id: 1, cust: 10, status: "paid", items: [{sku: "a", qty: 2}, {sku: "b", qty: 1}], ship: {city: "X", zip: 1}},
                {_id: 2, cust: 11, status: "new", items: [{sku: "b", qty: 3}], ship: {city: "Y"}},
                {_id: 3, cust: 10, status: "paid", items: [], ship: null},
                {_id: 4, status: "void", items: {sku: "c", qty: 5}, ship: [{city: "Z", zip: 2}, 7]}""");
        assertResult(
                """
                {aggregate: 1, pipeline: [{$documents: [{a: 1}, {a: {$add: [1, 2]}}]}, {$match: {a: {$gt: 1}}}], cursor: {}}""",
                """
                {"a": 3}""");
        assertResult(
                """
                {aggregate: 1, pipeline: [{$match: {}}], cursor: {}}""",
                """
                error 73""");
        assertResult(
                """
                {aggregate: "c", pipeline: [{$limit: 1}, {$project: {_id: 1}}, {$unionWith: {pipeline: [{$documents: [{b: 2}]}]}}], cursor: {}}""",
                """
                {"_id": 1}
                {"b": 2}""");
    }

    @Test
    void statsStagesFeedTheRestOfThePipeline() {
        insert("""
                {_id: 1, cust: 10, status: "paid", items: [{sku: "a", qty: 2}, {sku: "b", qty: 1}], ship: {city: "X", zip: 1}},
                {_id: 2, cust: 11, status: "new", items: [{sku: "b", qty: 3}], ship: {city: "Y"}},
                {_id: 3, cust: 10, status: "paid", items: [], ship: null},
                {_id: 4, status: "void", items: {sku: "c", qty: 5}, ship: [{city: "Z", zip: 2}, 7]}""");
        assertResult(
                """
                {aggregate: "c", pipeline: [{$collStats: {count: {}}}, {$project: {_id: 0, n: "$count"}}], cursor: {}}""",
                """
                {"n": 4}""");
        assertResult(
                """
                {aggregate: "c", pipeline: [{$indexStats: {}}, {$project: {name: 1, key: 1}}], cursor: {}}""",
                """
                {"name": "_id_", "key": {"_id": 1}}""");
        assertResult(
                """
                {aggregate: "c", pipeline: [{$match: {}}, {$indexStats: {}}], cursor: {}}""",
                """
                rejected""");
    }

    @Test
    void rejectsInvalidStageArguments() {
        insert("""
                {_id: 1, cust: 10, status: "paid", items: [{sku: "a", qty: 2}, {sku: "b", qty: 1}], ship: {city: "X", zip: 1}},
                {_id: 2, cust: 11, status: "new", items: [{sku: "b", qty: 3}], ship: {city: "Y"}},
                {_id: 3, cust: 10, status: "paid", items: [], ship: null},
                {_id: 4, status: "void", items: {sku: "c", qty: 5}, ship: [{city: "Z", zip: 2}, 7]}""");
        assertResult(
                """
                {aggregate: "c", pipeline: [{$limit: 0}], cursor: {}}""",
                """
                rejected""");
        assertResult(
                """
                {aggregate: "c", pipeline: [{$unset: {cust: 1}}], cursor: {}}""",
                """
                rejected""");
        assertResult(
                """
                {aggregate: "c", pipeline: [{$facet: {}}], cursor: {}}""",
                """
                rejected""");
        assertResult(
                """
                {aggregate: "c", pipeline: [{$project: {"a.b": 1, a: 1}}], cursor: {}}""",
                """
                rejected""");
    }

    private void insert(final String documents) {
        run("{insert: \"c\", documents: [" + documents + "]}");
    }

    private BsonDocument run(final String command) {
        return dispatcher.dispatch(BsonDocument.parse(command).append("$db", new BsonString("cmd_agg_t")));
    }

    /** One line per returned document, so field order and number types count. */
    private void assertResult(final String command, final String expected) {
        assertEquals(expected, render(run(command)), command);
    }

    /** The server has a separate code for most invalid arguments; here they all are {@code BadValue}. */
    private static String render(final BsonDocument response) {
        if (response.get("ok").asNumber().intValue() == 0) {
            final int code = response.getInt32("code").getValue();
            return code == 2 ? "rejected" : "error " + code;
        }
        if (response.containsKey("cursor")) {
            return response.getDocument("cursor").getArray("firstBatch").stream()
                    .map(document -> document.asDocument().toJson(SHELL))
                    .collect(Collectors.joining("\n"));
        }
        final BsonDocument counts = new BsonDocument();
        for (final String field : List.of("n", "nModified", "value")) {
            if (response.containsKey(field)) {
                counts.put(field, response.get(field));
            }
        }
        return counts.toJson(SHELL);
    }
}
