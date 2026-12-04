package io.cengyan.query;

import com.google.protobuf.ByteString;
import io.cengyan.distributed.ClusterException;
import io.cengyan.distributed.EntityCodec;
import io.cengyan.distributed.StorageGateway;
import io.cengyan.distributed.TransactionEngine;
import io.cengyan.protocol.proto.ClusterProtocol.*;
import io.cengyan.rpc.RpcServer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.file.Path;
import java.util.*;
import java.util.concurrent.CompletableFuture;

import static org.junit.jupiter.api.Assertions.*;

@Timeout(30)
class ScopedRelationshipQueryTest {
    private static final String INSERT = "INSERT (a {id: $src})-[:inv_skr {id: $edge, name: $name}]->(b {id: $dst})";
    private static final String MATCH = "MATCH (a:org {id: $src})-[e:inv_skr]->(b) RETURN e, b.id AS dst";
    private static final String SET = "MATCH (a:org {id: $src})-[e:inv_skr {id: $edge}]->(b) SET e.name = $name";
    private static final String DELETE = "MATCH (a:org {id: $src})-[e:inv_skr {id: $edge}]->(b) DELETE e";
    private static final String TRAIL = """
            MATCH p = TRAIL (start:org)<-[e:inv_skr]-{0,7}(shareholder:org)
            WHERE id(start) = $id AND e[0].conprop > 0.1
            AND (e[1] IS NULL OR e[1].conprop > 0.2)
            AND (e[2] IS NULL OR e[2].conprop > 0.5)
            AND (e[3] IS NULL OR e[3].conprop > 0.5)
            LET path_conprop = REDUCE(acc = 1, rel IN relationships(p) | acc * rel.conprop)
            RETURN properties(start) AS start_node, properties(shareholder) AS end_node,
            collect_list(nodes(p)) AS node_list, collect_list(relationships(p)) AS path_list,
            sum(path_conprop) AS total_conprop GROUP BY start_node, end_node FILTER total_conprop >= 0.5 SKIP 0 LIMIT 10
            """;
    private static final Map<String, Object> PARAMS = Map.of("src", "a", "dst", "b", "edge", "ab", "name", "one");
    @TempDir Path temporary;

    @Test void businessStatementsOnlyAccessTheRelevantData() throws Exception {
        try (var fixture = new Fixture()) {
            assertEquals(1, execute(fixture, "insert", INSERT, PARAMS).rowsAffected());
            assertEquals(1, execute(fixture, "insert", INSERT, PARAMS).rowsAffected());
            assertRelation(fixture, "read", "one");
            assertEquals(1, execute(fixture, "set", SET, Map.of("src", "a", "edge", "ab", "name", "two")).rowsAffected());
            assertRelation(fixture, "read-updated", "two");
            assertEquals(1, execute(fixture, "delete", DELETE, PARAMS).rowsAffected());
            assertEquals(1, execute(fixture, "delete", DELETE, PARAMS).rowsAffected());
            assertTrue(execute(fixture, "read-after-delete", MATCH, PARAMS).rows().isEmpty());
            var missing = assertThrows(ClusterException.class, () -> execute(fixture, "missing", INSERT,
                    Map.of("src", "a", "dst", "unknown", "edge", "missing", "name", "one")));
            assertEquals("ENDPOINT_NOT_FOUND", missing.code());
            assertEquals(0, fixture.transactionScans);
        }
    }

    @Test void fixedEndpointScalarsAndListsUseTheSameScopedMatchAcrossEdgeTypes() throws Exception {
        try (var fixture = new Fixture()) {
            var c = EntityCodec.value("c");
            var d = EntityCodec.value("d");
            fixture.addNode(c);
            fixture.addNode(d);
            fixture.addRelationship("fr", "ab", fixture.source, fixture.target);
            fixture.addRelationship("fr", "ad", fixture.source, d);
            fixture.addRelationship("fr", "cb", c, fixture.target);
            fixture.addRelationship("fr", "cd", c, d);
            fixture.addRelationship("inv_skr", "other-ab", fixture.source, fixture.target);

            String pattern = "MATCH (a)-[e:fr]->(b) ";
            String projection = " RETURN e.id AS edge, id(b) AS dst";
            var params = Map.<String, Object>of("id", "a", "srcs", List.of("a", "c", "c", "missing"),
                    "dsts", Arrays.asList("b", "d", "d", null), "dst", "b");
            assertEquals(List.of(List.of("b"), List.of("d")), execute(fixture, "inline",
                    "MATCH (a {id: $id})-[e:fr]->(b) RETURN b.id AS dst", params).rows());
            assertEquals(List.of(List.of("ab", "b"), List.of("ad", "d")),
                    execute(fixture, "source-equality", pattern + "WHERE id(a) = $id" + projection, params).rows());
            assertEquals(List.of(List.of("ab", "b"), List.of("cb", "b")), execute(fixture, "many-one",
                    "MATCH (a:org)-[e:fr]->(b {id: $dst}) WHERE id(a) IN $srcs" + projection, params).rows());
            assertEquals(List.of(List.of("ab", "b"), List.of("ad", "d")), execute(fixture, "one-many",
                    pattern + "WHERE $id = id(a) AND b.id IN ['b', 'd', NULL]" + projection, params).rows());
            String many = pattern + "WHERE a.id IN $srcs AND id(b) IN $dsts" + projection;
            QueryResult scoped = execute(fixture, "many-many", many, params);
            assertEquals(List.of(List.of("ab", "b"), List.of("ad", "d"), List.of("cb", "b"), List.of("cd", "d")), scoped.rows());
            assertTrue(execute(fixture, "empty-list", pattern + "WHERE a.id IN $srcs AND id(b) IN []" + projection, params).rows().isEmpty());
            assertTrue(execute(fixture, "disjoint", pattern + "WHERE id(a) = $id AND a.id IN ['c']" + projection, params).rows().isEmpty());
            assertEquals(List.of(List.of("b")), execute(fixture, "different-type",
                    "MATCH (a)-[:inv_skr]->(b) WHERE a.id IN $srcs AND id(b) IN $dsts RETURN b.id", params).rows());
            assertEquals(0, fixture.transactionScans);
            assertEquals(scoped, execute(fixture, "regular-view", many + " ORDER BY edge", params));
            assertEquals(fixture.graph.getPartitions(), fixture.transactionScans);
        }
    }

    @Test void endpointDeleteRemovesParallelEdgesAndLeavesOtherEndpointsAndTypes() throws Exception {
        try (var fixture = new Fixture()) {
            var c = EntityCodec.value("c");
            var d = EntityCodec.value("d");
            fixture.addNode(c);
            fixture.addNode(d);
            fixture.addRelationship("fr", "ab-1", fixture.source, fixture.target);
            fixture.addRelationship("fr", "ab-2", fixture.source, fixture.target);
            fixture.addRelationship("fr", "ad", fixture.source, d);
            fixture.addRelationship("fr", "cb", c, fixture.target);
            fixture.addRelationship("fr", "cd", c, d);
            fixture.addRelationship("inv_skr", "other-ab", fixture.source, fixture.target);

            String pair = "MATCH (a {id: $src})-[e:fr]->(b {id: $dst}) DELETE e";
            assertEquals(2, execute(fixture, "delete-pair", pair, PARAMS).rowsAffected());
            assertEquals(2, execute(fixture, "delete-pair", pair, PARAMS).rowsAffected());
            var endpoints = Map.<String, Object>of("srcs", List.of("a", "c"), "dsts", List.of("d", "missing"));
            assertEquals(2, execute(fixture, "delete-many", "MATCH (a)-[e:fr]->(b) "
                    + "WHERE id(a) IN $srcs AND b.id IN $dsts DELETE e", endpoints).rowsAffected());
            assertEquals(List.of(List.of("cb")), execute(fixture, "remaining-fr",
                    "MATCH (a)-[e:fr]->(b) WHERE a.id IN $srcs RETURN e.id", endpoints).rows());
            assertEquals(List.of(List.of("other-ab")), execute(fixture, "remaining-other",
                    "MATCH (a)-[e:inv_skr]->(b) WHERE a.id IN $srcs RETURN e.id", endpoints).rows());
            assertEquals(0, fixture.transactionScans);
        }
    }

    @Test void aNewTransactionBetweenPassesRebuildsTheReadView() throws Exception {
        try (var fixture = new Fixture()) {
            fixture.beforeSecondAdjacencyRead = () -> fixture.addVersionedEdge("new-transaction", TransactionState.COMMITTED, false);
            assertRelation(fixture, "race", "one");
            assertEquals(fixture.graph.getPartitions(), fixture.transactionScans);
        }
    }

    @Test void preparingCompensationUsesTheExistingVisibilityRules() throws Exception {
        try (var fixture = new Fixture()) {
            fixture.addVersionedEdge("compensation", TransactionState.PREPARING, true);
            assertRelation(fixture, "preparing", "one");
            assertEquals(fixture.graph.getPartitions(), fixture.transactionScans);
        }
    }

    @Test void aKnownPreparingTransactionDoesNotBecomeVisibleDuringTheSecondPass() throws Exception {
        try (var fixture = new Fixture()) {
            fixture.addVersionedEdge("in-flight", TransactionState.PREPARING, false);
            fixture.beforeSecondAdjacencyRead = () -> fixture.addVersionedEdge("in-flight", TransactionState.COMMITTED, false);
            assertTrue(execute(fixture, "during", MATCH, PARAMS).rows().isEmpty());
            assertRelation(fixture, "after-commit", "one");
            assertEquals(0, fixture.transactionScans);
        }
    }

    @Test void targetedDeleteCannotDeleteAChangedEdgeAfterPersistingItsPlan() throws Exception {
        try (var fixture = new Fixture()) {
            execute(fixture, "insert", INSERT, PARAMS);
            fixture.afterWritePlan = () -> fixture.replaceEdgeName("concurrent");
            var failure = assertThrows(ClusterException.class, () -> execute(fixture, "delete", DELETE, PARAMS));
            assertEquals("WRITE_CONFLICT", failure.code());
            assertRelation(fixture, "read-concurrent", "concurrent");
            assertEquals(0, fixture.transactionScans);
        }
    }

    @Test void endpointDeleteAlsoChecksAnEdgeThatChangedAfterPlanning() throws Exception {
        try (var fixture = new Fixture()) {
            execute(fixture, "insert", INSERT, PARAMS);
            fixture.afterWritePlan = () -> fixture.replaceEdgeName("concurrent");
            var failure = assertThrows(ClusterException.class, () -> execute(fixture, "delete",
                    "MATCH (a)-[e:inv_skr]->(b) WHERE a.id = $src AND b.id IN [$dst] DELETE e", PARAMS));
            assertEquals("WRITE_CONFLICT", failure.code());
            assertRelation(fixture, "read-concurrent", "concurrent");
            assertEquals(0, fixture.transactionScans);
        }
    }

    @Test void targetedSetCannotOverwriteAChangedEdgeAfterPersistingItsPlan() throws Exception {
        try (var fixture = new Fixture()) {
            execute(fixture, "insert", INSERT, PARAMS);
            fixture.afterWritePlan = () -> fixture.replaceEdgeName("concurrent");
            var failure = assertThrows(ClusterException.class, () -> execute(fixture, "set", SET, PARAMS));
            assertEquals("WRITE_CONFLICT", failure.code());
            assertRelation(fixture, "read-concurrent", "concurrent");
            assertEquals(0, fixture.transactionScans);
        }
    }

    @Test void fixedStartTrailIgnoresUnrelatedTransactionHistoryAndPreservesResults() throws Exception {
        try (var fixture = new Fixture()) {
            fixture.addNode(EntityCodec.value("c"));
            fixture.addVersionedEdge("known-ab", TransactionState.COMMITTED, false);
            fixture.putVersionedEdge(fixture.edge("two").toBuilder().setId(EntityCodec.value("ca"))
                    .setSource(EntityCodec.value("c")).setTarget(fixture.source).build(), "known-ca", TransactionState.COMMITTED, false);
            for (int i = 0; i < 2048; i++) fixture.putDecision(i % 64, "unrelated-" + i, TransactionState.COMMITTED);
            var params = Map.<String, Object>of("id", "b");
            var optimized = execute(fixture, "trail-scoped", TRAIL, params);
            assertEquals(2, optimized.rows().size());
            assertEquals(0, fixture.transactionScans);
            assertEquals(2, fixture.transactionPointReads);
            var legacy = execute(fixture, "trail-global", "FOR unused IN [1]\n" + TRAIL, params);
            assertEquals(legacy.columns(), optimized.columns());
            assertEquals(legacy.rows(), optimized.rows());
            assertEquals(fixture.graph.getPartitions(), fixture.transactionScans);
        }
    }

    @Test void boundedWalkCountsPathBindingsWithoutScanningUnrelatedTransactions() throws Exception {
        try (var fixture = new Fixture()) {
            var person = EntityCodec.value("person");
            fixture.addNode(person, "person");
            fixture.addRelationship("inv_skr", "ab1", fixture.source, fixture.target);
            fixture.addRelationship("inv_skr", "ab2", fixture.source, fixture.target);
            fixture.addRelationship("inv_skr", "ap", fixture.source, person);
            fixture.addRelationship("inv_skr", "ba", fixture.target, fixture.source);
            fixture.addRelationship("inv_skr", "bp", fixture.target, person);
            for (int i = 0; i < 2048; i++) fixture.putDecision(i % 64, "walk-unrelated-" + i, TransactionState.COMMITTED);
            String match = "MATCH p = (v1 {id: $id})-[e:inv_skr]->{1,5}(v2:person)";
            var params = Map.<String, Object>of("id", "a");
            var result = execute(fixture, "walk-count", match + " RETURN count(p) AS total", params);
            assertEquals(new QueryResult(List.of("total"), List.of(List.of(13L)), 0), result);
            assertEquals(result, execute(fixture, "walk-star", match + " RETURN count(*) AS total", params));
            assertEquals(result, execute(fixture, "walk-where", match.replace(" {id: $id}", "")
                    + " WHERE id(v1) = $id RETURN count(p) AS total", params));
            assertEquals(List.of(List.of(0L)), execute(fixture, "walk-missing", match + " RETURN count(p) AS total",
                    Map.of("id", "missing")).rows());
            assertEquals(0, fixture.transactionScans);
            assertEquals(result, execute(fixture, "walk-general", "FOR unused IN [1] " + match + " RETURN count(p) AS total", params));
            assertEquals(fixture.graph.getPartitions(), fixture.transactionScans);
        }
    }

    @Test void boundedWalkRestartsIfAConcurrentEdgeIntroducesAnUnseenTransaction() throws Exception {
        try (var fixture = new Fixture()) {
            fixture.beforeSecondAdjacencyRead = () -> fixture.addVersionedEdge("walk-race", TransactionState.COMMITTED, false);
            var gql = "MATCH p = (a {id:'a'})-[e:inv_skr]->{1,3}(b:org) RETURN count(p)";
            assertEquals(List.of(List.of(1L)), execute(fixture, "walk-race", gql, Map.of()).rows());
            assertEquals(fixture.graph.getPartitions(), fixture.transactionScans);
        }
    }

    @Test void fixedEndpointRegressionQueriesAgreeWithTheGeneralView() throws Exception {
        try (var fixture = new Fixture()) {
            var person = EntityCodec.value("p");
            fixture.addNode(person, "person");
            fixture.addVersionedEdge("regression-ab", TransactionState.COMMITTED, false);
            var base = fixture.edge("weight");
            fixture.putVersionedEdge(base.toBuilder().setId(EntityCodec.value("bp"))
                    .setSource(fixture.target).setTarget(person).build(), "regression-bp", TransactionState.COMMITTED, false);
            fixture.putVersionedEdge(base.toBuilder().setId(EntityCodec.value("ap"))
                    .setTarget(person).build(), "regression-ap", TransactionState.COMMITTED, false);
            fixture.putVersionedEdge(base.toBuilder().setId(EntityCodec.value("ap-parallel"))
                    .setTarget(person).build(), "regression-ap-parallel", TransactionState.COMMITTED, false);
            for (int i = 0; i < 2048; i++) fixture.putDecision(i % 64, "regression-unrelated-" + i, TransactionState.COMMITTED);

            String weight = " LET w = REDUCE(acc = 1.0, rel IN relationships(p) | acc * rel.conprop) ";
            String details = "collect_list(nodes(p)) AS nodes, collect_list(relationships(p)) AS edges";
            List<String> queries = List.of(
                    "MATCH p = (s:org {id:'a'})-[:inv_skr]->{1,10}(t) RETURN p",
                    "MATCH p = (s:org {id:'b'})<-[e:inv_skr]-{1,10}(t:org)" + weight
                            + "RETURN t AS end_node, sum(w) AS total FILTER total > 0.5",
                    TRAIL,
                    "MATCH p = (s {id:'p'})-[:inv_skr]-{1,3}(t {id:'a'}) RETURN p LIMIT 50",
                    "MATCH p = (s:org {id:'a'})-[:inv_skr]->{1,6}(t)" + weight
                            + "RETURN id(t) AS end_id, " + details + ", sum(w) AS total GROUP BY id(t) FILTER total >= 0.25 LIMIT 10000",
                    "MATCH p = (s:org {id:'a'})-[e:inv_skr]->{1,10}(t:person)" + weight
                            + "RETURN s AS start_node, t AS end_node, " + details + ", sum(w) AS total GROUP BY t FILTER total >= 0.25 ORDER BY total DESC",
                    "MATCH p = (s:person)<-[e:inv_skr]-{1,5}(t:org) WHERE id(s) IN ('p')" + weight
                            + "RETURN t AS end_node, id(t) AS end_id, " + details + ", sum(w) AS total FILTER total >= 0.5 ORDER BY total DESC, end_id ASC",
                    "MATCH p = ALL SHORTEST TRAIL (s)-[:inv_skr]-{1,5}(t) WHERE s.id IN ['p'] AND t.id IN ['a', 'b'] RETURN p",
                    "MATCH p = (s:org)<-[e:inv_skr]-{1,7}(t:org) WHERE id(s) = 'b'"
                            + weight.replace("rel.conprop)", "coalesce(rel.conprop, 0.0))")
                            + "RETURN s AS start_node, t AS end_node, " + details + ", sum(w) AS total GROUP BY start_node, end_node FILTER total >= 0.5 ORDER BY total DESC SKIP 0 LIMIT 1000",
                    "MATCH p = TRAIL (v)-[e:inv_skr]->{1,5}(t:person) WHERE id(v) = 'a' RETURN count(p) AS total");
            for (int i = 0; i < queries.size(); i++) {
                int before = fixture.transactionScans;
                var scoped = execute(fixture, "sample-" + i, queries.get(i), Map.of("id", "b"));
                assertFalse(scoped.rows().isEmpty(), queries.get(i));
                if (queries.get(i).contains("ALL SHORTEST")) assertEquals(3, scoped.rows().size());
                assertEquals(before, fixture.transactionScans, queries.get(i));
                var general = execute(fixture, "general-" + i, "FOR unused IN [1] " + queries.get(i), Map.of("id", "b"));
                assertEquals(general, scoped, queries.get(i));
                assertEquals(before + fixture.graph.getPartitions(), fixture.transactionScans, queries.get(i));
            }
        }
    }

    @Test void fixedPointWithPaginationKeepsItsTargetedRead() throws Exception {
        try (var fixture = new Fixture()) {
            for (String id : List.of("a", "missing")) {
                var params = Map.<String, Object>of("id", id);
                String pattern = "MATCH (n:org {id:$id}) RETURN n";
                var simple = execute(fixture, "point-" + id, pattern, params);
                assertEquals(id.equals("a") ? 1 : 0, simple.rows().size());
                assertEquals(simple, execute(fixture, "point-limit-" + id, pattern + " LIMIT 1", params));
                var scalar = execute(fixture, "point-untyped-" + id,
                        "MATCH (n) WHERE id(n) = $id RETURN id(n) AS found LIMIT 1", params);
                assertEquals(id.equals("a") ? List.of(List.of(id)) : List.of(), scalar.rows());
            }
            assertEquals(0, fixture.transactionScans);
        }
    }

    @Test void nextCountAfterOneHopTrailCountsFilteredGroupsInsteadOfPaths() throws Exception {
        try (var fixture = new Fixture()) {
            var c = EntityCodec.value("c");
            fixture.addNode(c);
            var first = fixture.edge("first").toBuilder().putProperties("conprop", EntityCodec.value(0.3)).build();
            fixture.putVersionedEdge(first, "count-first", TransactionState.COMMITTED, false);
            fixture.putVersionedEdge(first.toBuilder().setId(EntityCodec.value("ab-second")).build(),
                    "count-second", TransactionState.COMMITTED, false);
            fixture.putVersionedEdge(first.toBuilder().setId(EntityCodec.value("cb")).setSource(c)
                    .putProperties("conprop", EntityCodec.value(0.2)).build(), "count-filtered", TransactionState.COMMITTED, false);
            for (int i = 0; i < 2048; i++) fixture.putDecision(i % 64, "count-unrelated-" + i, TransactionState.COMMITTED);
            String left = TRAIL.replace("{0,7}", "{1,1}").replace(" SKIP 0 LIMIT 10", "");
            var params = Map.<String, Object>of("id", "b");
            var result = execute(fixture, "trail-count", left + "NEXT RETURN count(*)", params);
            assertEquals(List.of("count(*)"), result.columns());
            assertEquals(List.of(List.of(1L)), result.rows());
            var alias = execute(fixture, "trail-count-alias", left + "NEXT RETURN COUNT(*) AS total", params);
            assertEquals(List.of("total"), alias.columns());
            assertEquals(result.rows(), alias.rows());
            assertEquals(List.of(List.of(0L)), execute(fixture, "trail-count-paginated", left + "SKIP 1 LIMIT 10 NEXT RETURN count(*)", params).rows());
            assertEquals(List.of(List.of(0L)), execute(fixture, "trail-count-empty", left + "NEXT RETURN count(*)", Map.of("id", "missing")).rows());
            assertEquals(0, fixture.transactionScans);
            var legacy = execute(fixture, "trail-count-legacy", "FOR unused IN [1]\n" + left
                    + "NEXT RETURN count(*)", params);
            assertEquals(legacy, result);
            assertEquals(fixture.graph.getPartitions(), fixture.transactionScans);
        }
    }

    @Test void trailFallbackRestartsWhenANewVersionAppearsOnTheSecondPass() throws Exception {
        try (var fixture = new Fixture()) {
            fixture.watchedAdjacency = EntityCodec.adjacencyPrefix(false, "inv_skr", fixture.target, fixture.graph);
            fixture.beforeSecondAdjacencyRead = () -> fixture.addVersionedEdge("new-inbound", TransactionState.COMMITTED, false);
            assertEquals(1, execute(fixture, "trail-race", TRAIL, Map.of("id", "b")).rows().size());
            assertEquals(3, fixture.adjacencyReads);
            assertEquals(fixture.graph.getPartitions(), fixture.transactionScans);
        }
    }

    @Test void trailKeepsThePreparingDecisionUntilTheNextQuery() throws Exception {
        try (var fixture = new Fixture()) {
            fixture.watchedAdjacency = EntityCodec.adjacencyPrefix(false, "inv_skr", fixture.target, fixture.graph);
            fixture.addVersionedEdge("inbound-in-flight", TransactionState.PREPARING, false);
            fixture.beforeSecondAdjacencyRead = () -> fixture.addVersionedEdge("inbound-in-flight", TransactionState.COMMITTED, false);
            assertTrue(execute(fixture, "trail-before-commit", TRAIL, Map.of("id", "b")).rows().isEmpty());
            assertEquals(1, execute(fixture, "trail-after-commit", TRAIL, Map.of("id", "b")).rows().size());
            assertEquals(0, fixture.transactionScans);
        }
    }

    @Test void trailDefersInFlightCompensationToTheExistingReadView() throws Exception {
        try (var fixture = new Fixture()) {
            fixture.addVersionedEdge("inbound-compensation", TransactionState.PREPARING, true);
            assertEquals(1, execute(fixture, "trail-compensation", TRAIL, Map.of("id", "b")).rows().size());
            assertEquals(fixture.graph.getPartitions(), fixture.transactionScans);
            fixture.addVersionedEdge("inbound-compensation", TransactionState.ABORTED, true);
            assertTrue(execute(fixture, "trail-compensation-aborted", TRAIL, Map.of("id", "b")).rows().isEmpty());
            assertEquals(fixture.graph.getPartitions(), fixture.transactionScans);
        }
    }

    private QueryResult execute(Fixture fixture, String id, String gql, Map<String, Object> params) {
        return new RemoteQueryEngine(fixture.gateway, temporary, "64MB", "1GB", 1).execute(id, "G", gql, params, () -> false);
    }

    private void assertRelation(Fixture fixture, String id, String name) {
        var rows = execute(fixture, id, MATCH, PARAMS).rows();
        assertEquals(1, rows.size());
        var edge = assertInstanceOf(Map.class, rows.getFirst().getFirst());
        assertEquals(name, assertInstanceOf(Map.class, edge.get("properties")).get("name"));
        assertEquals("b", rows.getFirst().get(1));
    }

    private record Address(long graph, int part, ByteString key) { }

    private static final class Fixture implements AutoCloseable {
        final GraphDefinition graph = GraphDefinition.newBuilder().setId(7).setName("G").setState("ACTIVE").setPartitions(64)
                .setSchemaVersion(1).setVertexIdType(IdType.STRING).setVertexIdLength(64).setEdgeIdType(IdType.STRING).setEdgeIdLength(64)
                .addTypes(TypeDefinition.newBuilder().setName("org").setId(1).setNode(true)
                        .addProperties(PropertyDefinition.newBuilder().setName("name").setType("STRING").setNullable(true)))
                .addTypes(TypeDefinition.newBuilder().setName("person").setId(2).setNode(true)
                        .addProperties(PropertyDefinition.newBuilder().setName("name").setType("STRING").setNullable(true)))
                .addTypes(TypeDefinition.newBuilder().setName("inv_skr").setId(1)
                        .addProperties(PropertyDefinition.newBuilder().setName("name").setType("STRING").setNullable(true))
                        .addProperties(PropertyDefinition.newBuilder().setName("conprop").setType("DOUBLE").setNullable(true)))
                .addTypes(TypeDefinition.newBuilder().setName("fr").setId(2)).build();
        final Value source = EntityCodec.value("a"), target = EntityCodec.value("b"), edgeId = EntityCodec.value("ab");
        final Map<Address, ByteString> values = new LinkedHashMap<>();
        final RpcServer rpc;
        final StorageGateway gateway;
        int transactionScans;
        int transactionPointReads;
        int adjacencyReads;
        ByteString watchedAdjacency = EntityCodec.adjacencyPrefix(true, "inv_skr", source, graph);
        Runnable beforeSecondAdjacencyRead = () -> { };
        Runnable afterWritePlan = () -> { };

        Fixture() throws IOException, InterruptedException {
            values.put(new Address(0, 0, TransactionEngine.text("catalog/graph/G")), graph.toByteString());
            addNode(source);
            addNode(target);
            rpc = new RpcServer(new InetSocketAddress("127.0.0.1", 0), "scoped", 1024 * 1024, 32, request -> {
                try { return CompletableFuture.completedFuture(handle(request)); }
                catch (Exception ex) { return CompletableFuture.failedFuture(ex); }
            });
            gateway = new StorageGateway("scoped", List.of(rpc.address()));
            for (int part = 0; part < graph.getPartitions(); part++) gateway.route(graph.getId(), part, List.of(rpc.address()));
        }

        private Entity edge(String name) {
            return Entity.newBuilder().setType("inv_skr").setId(edgeId).setSource(source).setTarget(target)
                    .putProperties("name", EntityCodec.value(name)).putProperties("conprop", EntityCodec.value(0.8)).build();
        }

        void addNode(Value id) {
            addNode(id, "org");
        }

        void addNode(Value id, String type) {
            var node = Entity.newBuilder().setNode(true).setType(type).setId(id).setState("ACTIVE").putProperties("name", id).build();
            var cell = baseline(node.toByteString());
            values.put(new Address(graph.getId(), EntityCodec.part(true, id, graph), EntityCodec.key(node, graph)), cell);
            values.put(new Address(graph.getId(), EntityCodec.part(true, id, graph), EntityCodec.directoryKey(id, graph)), cell);
        }

        void replaceEdgeName(String name) {
            values.put(new Address(graph.getId(), EntityCodec.part(false, edgeId, graph), EntityCodec.key(edge(name), graph)),
                    baseline(edge(name).toByteString()));
        }

        void addVersionedEdge(String id, TransactionState state, boolean compensation) {
            putVersionedEdge(edge("one"), id, state, compensation);
        }

        void addRelationship(String type, String id, Value from, Value to) {
            var edge = Entity.newBuilder().setType(type).setId(EntityCodec.value(id)).setSource(from).setTarget(to).build();
            putVersionedEdge(edge, type + "-" + id, TransactionState.COMMITTED, false);
        }

        void putDecision(int coordinator, String id, TransactionState state) {
            var plan = TransactionPlan.newBuilder().setTransactionId(id).setCoordinatorPart(coordinator);
            values.put(new Address(graph.getId(), coordinator, TransactionEngine.transactionKey(id)),
                    TransactionRecord.newBuilder().setPlan(plan).setState(state).build().toByteString());
        }

        void putVersionedEdge(Entity edge, String id, TransactionState state, boolean compensation) {
            int coordinator = graph.getPartitions() - 1;
            putDecision(coordinator, id, state);
            var version = CellVersion.newBuilder().setTransactionId(id).setCoordinatorPart(coordinator)
                    .setValue(edge.toByteString()).setCompensation(compensation);
            var cell = VersionedCell.newBuilder().addVersions(version).build().toByteString();
            for (boolean out : List.of(true, false)) {
                Value vertex = out ? edge.getSource() : edge.getTarget();
                values.put(new Address(graph.getId(), EntityCodec.part(true, vertex, graph),
                        EntityCodec.adjacency(out, edge.getType(), vertex, edge.getId(), graph)), cell);
            }
            values.put(new Address(graph.getId(), EntityCodec.part(false, edge.getId(), graph), EntityCodec.key(edge, graph)), cell);
        }

        private synchronized RpcResponse handle(RpcRequest request) throws Exception {
            long graphId = request.getContext().getGraphId();
            int part = request.getContext().getPartId();
            return switch (request.getMethod()) {
                case "kv.read" -> {
                    var read = ReadKey.parseFrom(request.getBody());
                    if (read.getScan()) {
                        if (read.getKey().equals(TransactionEngine.TX_PREFIX)) transactionScans++;
                        if (read.getKey().equals(watchedAdjacency) && ++adjacencyReads == 2) beforeSecondAdjacencyRead.run();
                        var page = ScanPage.newBuilder();
                        values.forEach((a, value) -> {
                            if (a.graph() == graphId && a.part() == part && a.key().startsWith(read.getKey()))
                                page.addEntries(KeyValue.newBuilder().setKey(a.key()).setValue(value));
                        });
                        yield ok(page.build().toByteString());
                    }
                    if (read.getKeysCount() == 0) {
                        if (read.getKey().startsWith(TransactionEngine.TX_PREFIX)) transactionPointReads++;
                        yield ok(stored(values.get(new Address(graphId, part, read.getKey()))).toByteString());
                    }
                    var batch = BatchValues.newBuilder();
                    for (var key : read.getKeysList()) {
                        if (key.startsWith(TransactionEngine.TX_PREFIX)) transactionPointReads++;
                        batch.addValues(stored(values.get(new Address(graphId, part, key))));
                    }
                    yield ok(batch.build().toByteString());
                }
                case "kv.write" -> {
                    var batch = WriteBatch.parseFrom(request.getBody());
                    assertTrue(batch.getConditionsList().stream().allMatch(condition -> {
                        ByteString current = values.get(new Address(graphId, part, condition.getKey()));
                        return condition.getExpectedPresent() ? condition.getExpectedValue().equals(current) : current == null;
                    }), request.getContext().getRequestId());
                    for (Mutation mutation : batch.getMutationsList()) {
                        var address = new Address(graphId, part, mutation.getKey());
                        if (mutation.getDelete()) values.remove(address);
                        else values.put(address, mutation.getValue());
                    }
                    if (batch.getRequestId().startsWith("gql.plan/")) afterWritePlan.run();
                    yield ok(BatchResult.newBuilder().setCode("OK").build().toByteString());
                }
                case "tx.execute" -> {
                    var plan = TransactionPlan.parseFrom(request.getBody());
                    var record = TransactionRecord.newBuilder().setPlan(plan).setState(TransactionState.COMMITTED).setFinalized(true).build();
                    for (var participant : plan.getParticipantsList()) for (var change : participant.getChangesList()) {
                        var address = new Address(graphId, participant.getPartId(), change.getKey());
                        if (change.getReadOnly()) continue;
                        if (change.getDelete()) values.remove(address);
                        else values.put(address, baseline(change.getValue()));
                    }
                    values.put(new Address(graphId, part, TransactionEngine.transactionKey(plan.getTransactionId())), record.toByteString());
                    yield ok(record.toByteString());
                }
                default -> throw new AssertionError(request.getMethod());
            };
        }

        private static ByteString baseline(ByteString value) {
            return VersionedCell.newBuilder().addVersions(CellVersion.newBuilder().setBaseline(true).setValue(value)).build().toByteString();
        }

        private static StoredValue stored(ByteString value) {
            return value == null ? StoredValue.getDefaultInstance() : StoredValue.newBuilder().setFound(true).setValue(value).build();
        }

        private static RpcResponse ok(ByteString body) { return RpcResponse.newBuilder().setCode("OK").setBody(body).build(); }

        @Override public void close() { gateway.close(); rpc.close(); }
    }
}
