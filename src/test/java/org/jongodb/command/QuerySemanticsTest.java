package org.jongodb.command;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.util.List;
import java.util.stream.Collectors;
import org.bson.BsonDocument;
import org.bson.BsonValue;
import org.jongodb.engine.InMemoryEngineStore;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

/** Expected values were read from mongod 7.0 running the same commands on the same documents. */
class QuerySemanticsTest {
    private CommandDispatcher dispatcher;

    @BeforeEach
    void seed() {
        dispatcher = new CommandDispatcher(new EngineBackedCommandStore(new InMemoryEngineStore()));
        run(
                """
                {"insert":"c","documents":[
                  {"_id":1,"items":[{"sku":"a","q":1},{"sku":"b"}],"m":[[1,2],[3]],"r":{"$ref":"x","$id":5},
                   "a":[1,2,3],"n":6,"k":{"$minKey":1},"e":[],"nn":[[{"b":1}]],"z":[{"0":"f"},"g"]},
                  {"_id":2,"items":[{"q":1,"sku":"a"}],"m":[3],"a":2,"n":6.5,
                   "bin":{"$binary":{"base64":"Bw==","subType":"00"}},"e":null,"k":{"$maxKey":1},"nn":[{"b":1}]},
                  {"_id":3,"items":[],"a":[[1,2],5],"n":-6,"e":[null],"ts":{"$timestamp":{"t":5,"i":1}},
                   "r":{"$ref":"x","$id":6},"items2":[1,2]},
                  {"_id":4,"items":{"sku":"a"},"a":[{"x":[1,2]},{"x":3}],"n":{"$numberLong":"9007199254740993"},
                   "e":[1,null],"js":{"$code":"x"}}]}
                """);
    }

    @ParameterizedTest
    @CsvSource(
            delimiter = '|',
            value = {
                // Documents and arrays compare as whole values; field order matters.
                "{items:{sku:'a',q:1}} | 1",
                "{items:{$eq:{q:1,sku:'a'}}} | 2",
                "{items:{$ne:{sku:'b'}}} | 2 3 4",
                "{m:[3]} | 1 2",
                "{m:[1,2]} | 1",
                "{m:{$in:[[3]]}} | 1 2",
                "{a:{$lt:[1,3]}} | 1 3",
                "{a:{$gte:[1,2]}} | 1 3 4",
                "{items:{$gt:{q:0}}} | 1 2 4",
                "{r:{$ref:'x',$id:5}} | 1",
                // null matches a missing field, but not array elements that cannot have the field.
                "{'items.q':null} | 1 4",
                "{'items.q':{$ne:null}} | 2 3",
                "{'items2.q':null} | 1 2 4",
                "{e:{$gte:null}} | 2 3 4",
                "{e:{$gt:null}} | ''",
                "{zzz:{$all:[null]}} | 1 2 3 4",
                // $all is a conjunction of equalities, so a scalar or a path through documents can satisfy it.
                "{a:{$all:[2]}} | 1 2",
                "{'items.sku':{$all:['a','b']}} | 1",
                "{a:{$all:[]}} | ''",
                // A numeric segment is a position and also a field name; only one array level is searched.
                "{'z.0':'f'} | 1",
                "{'z.0.0':'f'} | 1",
                "{'nn.b':1} | 2",
                "{'nn.0.b':1} | 1 2",
                "{'a.0':[1,2]} | 3",
                "{'a.0':1} | 1",
                "{a:{$elemMatch:{$in:[2]}}} | 1",
                "{items:{$elemMatch:{$comment:'x',sku:'b'}}} | 1",
                "{a:{$elemMatch:{$jsonSchema:{required:['x']}}}} | 4",
                "{a:{$elemMatch:{'0':1}}} | 3",
                "{a:{$elemMatch:{$not:{$gt:1}}}} | 1 3 4",
                // Operators.
                "{n:{$exists:1}} | 1 2 3 4",
                "{bin:{$exists:0}} | 1 3 4",
                "{n:{$mod:[3,0]}} | 1 2 3 4",
                "{n:{$mod:[4,-2]}} | 3",
                "{n:{$bitsAllSet:6}} | 1",
                "{n:{$bitsAnySet:[0,1]}} | 1 3 4",
                "{n:{$bitsAllClear:[0]}} | 1 3",
                "{n:{$bitsAnyClear:[1,2]}} | 3 4",
                "{bin:{$bitsAllSet:[0,1]}} | 2",
                "{n:{$bitsAllSet:[70]}} | 3",
                "{k:{$type:'minKey'}} | 1",
                "{k:{$type:127}} | 2",
                "{ts:{$type:'timestamp'}} | 3",
                "{n:{$type:['double','long']}} | 2 4",
                "{_id:{$gt:{$minKey:1}}} | 1 2 3 4",
                "{$comment:'audit',_id:1} | 1",
                "{$alwaysFalse:1} | ''",
            })
    void filterMatches(final String filter, final String expected) {
        assertEquals(expected, ids(run("{find:'c',filter:" + filter + ",projection:{_id:1}}")));
    }

    @ParameterizedTest
    @ValueSource(
            strings = {
                "{$bad:1}", "{$not:{_id:1}}", "{$or:[]}", "{a:{$bad:1}}", "{a:{$gt:1,x:2}}", "{a:{$in:5}}",
                "{a:{$in:[{$gt:1}]}}", "{a:{$mod:[0,1]}}", "{a:{$not:{}}}", "{a:{$type:'bogus'}}",
                "{a:{$elemMatch:{$bad:1}}}", "{$and:[{b:{$size:-1}}]}"
            })
    void malformedFilterFailsEvenWithoutDocuments(final String filter) {
        assertEquals("BadValue", run("{find:'nope',filter:" + filter + "}").getString("codeName").getValue());
        assertEquals("BadValue", run("{count:'nope',query:" + filter + "}").getString("codeName").getValue());
    }

    @Test
    void unsupportedOperatorsAreRejectedInsteadOfMatchingNothing() {
        assertEquals(238, run("{find:'c',filter:{$where:'this.n == 5'}}").getInt32("code").getValue());
        assertEquals(238, run("{find:'c',filter:{g:{$near:[0,0]}}}").getInt32("code").getValue());
    }

    @ParameterizedTest
    @CsvSource(
            delimiter = '|',
            value = {
                "{x:'$n',_id:0} | {\"x\": 6}",
                "{x:{$size:'$a'}} | {\"_id\": 1, \"x\": 3}",
                "{x:{$cond:[true,'$n','$$REMOVE']},n:1} | {\"_id\": 1, \"n\": 6, \"x\": 6}",
                "{x:'lit',y:{k:'$n'},_id:0} | {\"x\": \"lit\", \"y\": {\"k\": 6}}",
                "{'items.sku':1,'items.z':'$n',_id:0} | {\"items\": [{\"sku\": \"a\", \"z\": 6}, {\"sku\": \"b\", \"z\": 6}]}",
                "{n:1,'items.sku':1,_id:0} | {\"items\": [{\"sku\": \"a\"}, {\"sku\": \"b\"}], \"n\": 6}",
                "{items:{$elemMatch:{sku:'b'}},n:1} | {\"_id\": 1, \"n\": 6, \"items\": [{\"sku\": \"b\"}]}",
                "{'a.x':1} | {\"_id\": 1, \"a\": []}",
            })
    void projection(final String projection, final String expected) {
        final BsonDocument found = run("{find:'c',filter:{_id:1},projection:" + projection + "}");
        assertEquals(expected, batch(found).get(0).asDocument().toJson());
        final BsonDocument modified = run(
                "{findAndModify:'c',query:{_id:1},update:{$set:{w:1}},fields:" + projection + "}");
        assertEquals(expected, modified.getDocument("value").toJson());
    }

    @ParameterizedTest
    @CsvSource(
            delimiter = '|',
            value = {
                "{'items.q':1,_id:1} | 1 3 4 2",
                "{k:1} | 1 3 4 2",
                "{ts:-1,_id:1} | 3 1 2 4",
                "{'a.0':1,_id:1} | 2 1 4 3",
                "{$natural:-1} | 4 3 2 1",
            })
    void sort(final String sort, final String expected) {
        assertEquals(expected, ids(run("{find:'c',sort:" + sort + ",projection:{_id:1}}")));
    }

    @Test
    void hintSelectsOrderAndBoundsAndMustNameAnIndex() {
        run("{createIndexes:'c',indexes:[{key:{n:-1},name:'byN'}]}");

        assertEquals("4 2 1 3", ids(run("{find:'c',hint:'byN',projection:{_id:1}}")));
        assertEquals("4 2 1 3", ids(run("{find:'c',hint:{n:-1},projection:{_id:1}}")));
        assertEquals("2 1", ids(run("{find:'c',hint:'byN',min:{n:7},max:{n:0},projection:{_id:1}}")));
        assertEquals("4 3 2 1", ids(run("{find:'c',hint:{$natural:-1},projection:{_id:1}}")));
        assertEquals(51173, run("{find:'c',min:{n:7}}").getInt32("code").getValue());
        for (final String command : List.of(
                "{find:'c',hint:'nope'}",
                "{count:'c',hint:{zz:1}}",
                "{distinct:'c',key:'n',hint:'nope'}",
                "{aggregate:'c',pipeline:[],cursor:{},hint:'nope'}")) {
            assertEquals("BadValue", run(command).getString("codeName").getValue(), command);
        }
        assertEquals("", ids(run("{find:'missing',hint:'nope'}")));
    }

    @Test
    void findRejectsNegativeLimitsAndUnknownFields() {
        assertEquals(51024, run("{find:'c',limit:-1}").getInt32("code").getValue());
        assertEquals(51024, run("{find:'c',skip:-1}").getInt32("code").getValue());
        assertEquals(40415, run("{find:'c',sorted:{_id:1}}").getInt32("code").getValue());
    }

    @Test
    void distinctUnwindsOneArrayLevelAndSortsValues() {
        assertEquals("{\"values\": [3, [1, 2], [3]], \"ok\": 1.0}", run("{distinct:'c',key:'m'}").toJson());
    }

    @Test
    void documentIdsDifferingInFieldOrderAreDistinct() {
        run("{insert:'d',documents:[{_id:{a:1,b:2}},{_id:{b:2,a:1}},{_id:{a:{$numberLong:'1'},b:2.0}}]}");
        assertEquals(2, run("{count:'d'}").getInt32("n").getValue());
    }

    private BsonDocument run(final String command) {
        return dispatcher.dispatch(BsonDocument.parse(command).append("$db", new org.bson.BsonString("app")));
    }

    private static List<BsonValue> batch(final BsonDocument response) {
        return response.getDocument("cursor").getArray("firstBatch");
    }

    private static String ids(final BsonDocument response) {
        return batch(response).stream()
                .map(document -> String.valueOf(document.asDocument().getInt32("_id").getValue()))
                .collect(Collectors.joining(" "));
    }
}
