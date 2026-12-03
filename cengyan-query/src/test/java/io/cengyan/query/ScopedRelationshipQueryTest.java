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

    private QueryResult execute(Fixture fixture, String id, String gql, Map<String, Object> params) {
        return new RemoteQueryEngine(fixture.gateway, temporary, "64MB", "1GB", 1).execute(id, "G", gql, params, () -> false);
    }

    private void assertRelation(Fixture fixture, String id, String name) {
        var rows = execute(fixture, id, MATCH, PARAMS).rows();
        assertEquals(1, rows.size());
        var edge = assertInstanceOf(Map.class, rows.getFirst().getFirst());
        assertEquals(Map.of("name", name), edge.get("properties"));
        assertEquals("b", rows.getFirst().get(1));
    }

    private record Address(long graph, int part, ByteString key) { }

    private static final class Fixture implements AutoCloseable {
        final GraphDefinition graph = GraphDefinition.newBuilder().setId(7).setName("G").setState("ACTIVE").setPartitions(64)
                .setSchemaVersion(1).setVertexIdType(IdType.STRING).setVertexIdLength(64).setEdgeIdType(IdType.STRING).setEdgeIdLength(64)
                .addTypes(TypeDefinition.newBuilder().setName("org").setId(1).setNode(true))
                .addTypes(TypeDefinition.newBuilder().setName("inv_skr").setId(1)
                        .addProperties(PropertyDefinition.newBuilder().setName("name").setType("STRING").setNullable(true))).build();
        final Value source = EntityCodec.value("a"), target = EntityCodec.value("b"), edgeId = EntityCodec.value("ab");
        final ByteString adjacency = EntityCodec.adjacency(true, "inv_skr", source, edgeId, graph);
        final Map<Address, ByteString> values = new LinkedHashMap<>();
        final RpcServer rpc;
        final StorageGateway gateway;
        int transactionScans;
        int adjacencyReads;
        Runnable beforeSecondAdjacencyRead = () -> { };
        Runnable afterWritePlan = () -> { };

        Fixture() throws IOException, InterruptedException {
            values.put(new Address(0, 0, TransactionEngine.text("catalog/graph/G")), graph.toByteString());
            for (Value id : List.of(source, target)) {
                var node = Entity.newBuilder().setNode(true).setType("org").setId(id).setState("ACTIVE").build();
                var cell = baseline(node.toByteString());
                values.put(new Address(graph.getId(), EntityCodec.part(true, id, graph), EntityCodec.key(node, graph)), cell);
                values.put(new Address(graph.getId(), EntityCodec.part(true, id, graph), EntityCodec.directoryKey(id, graph)), cell);
            }
            rpc = new RpcServer(new InetSocketAddress("127.0.0.1", 0), "scoped", 1024 * 1024, 32, request -> {
                try { return CompletableFuture.completedFuture(handle(request)); }
                catch (Exception ex) { return CompletableFuture.failedFuture(ex); }
            });
            gateway = new StorageGateway("scoped", List.of(rpc.address()));
            for (int part = 0; part < graph.getPartitions(); part++) gateway.route(graph.getId(), part, List.of(rpc.address()));
        }

        private Entity edge(String name) {
            return Entity.newBuilder().setType("inv_skr").setId(edgeId).setSource(source).setTarget(target)
                    .putProperties("name", EntityCodec.value(name)).build();
        }

        void replaceEdgeName(String name) {
            values.put(new Address(graph.getId(), EntityCodec.part(false, edgeId, graph), EntityCodec.key(edge(name), graph)),
                    baseline(edge(name).toByteString()));
        }

        void addVersionedEdge(String id, TransactionState state, boolean compensation) {
            int coordinator = graph.getPartitions() - 1;
            var plan = TransactionPlan.newBuilder().setTransactionId(id).setCoordinatorPart(coordinator);
            values.put(new Address(graph.getId(), coordinator, TransactionEngine.transactionKey(id)),
                    TransactionRecord.newBuilder().setPlan(plan).setState(state).build().toByteString());
            Entity edge = edge("one");
            var version = CellVersion.newBuilder().setTransactionId(id).setCoordinatorPart(coordinator)
                    .setValue(edge.toByteString()).setCompensation(compensation);
            var cell = VersionedCell.newBuilder().addVersions(version).build().toByteString();
            values.put(new Address(graph.getId(), EntityCodec.part(true, source, graph), adjacency), cell);
            values.put(new Address(graph.getId(), EntityCodec.part(false, edgeId, graph), EntityCodec.key(edge, graph)), cell);
        }

        private synchronized RpcResponse handle(RpcRequest request) throws Exception {
            long graphId = request.getContext().getGraphId();
            int part = request.getContext().getPartId();
            return switch (request.getMethod()) {
                case "kv.read" -> {
                    var read = ReadKey.parseFrom(request.getBody());
                    if (read.getScan()) {
                        if (read.getKey().equals(TransactionEngine.TX_PREFIX)) transactionScans++;
                        if (read.getKey().equals(EntityCodec.adjacencyPrefix(true, "inv_skr", source, graph))
                                && ++adjacencyReads == 2) beforeSecondAdjacencyRead.run();
                        var page = ScanPage.newBuilder();
                        values.forEach((a, value) -> {
                            if (a.graph() == graphId && a.part() == part && a.key().startsWith(read.getKey()))
                                page.addEntries(KeyValue.newBuilder().setKey(a.key()).setValue(value));
                        });
                        yield ok(page.build().toByteString());
                    }
                    if (read.getKeysCount() == 0) yield ok(stored(values.get(new Address(graphId, part, read.getKey()))).toByteString());
                    var batch = BatchValues.newBuilder();
                    for (var key : read.getKeysList()) batch.addValues(stored(values.get(new Address(graphId, part, key))));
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
