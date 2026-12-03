package io.cengyan.query;

import com.google.protobuf.ByteString;
import io.cengyan.distributed.*;
import io.cengyan.protocol.proto.ClusterProtocol.*;
import io.cengyan.rpc.RpcServer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import java.net.InetSocketAddress;
import java.nio.file.Path;
import java.util.Map;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import static org.junit.jupiter.api.Assertions.*;

class MetadataOnlyQueryTest {
    @TempDir Path work;

    @Test void typedPointReadChecksOnlyTheEntityAndItsTransaction() throws Exception {
        var graph = GraphDefinition.newBuilder().setId(7).setName("G").setState("ACTIVE").setPartitions(64)
                .setSchemaVersion(1).setVertexIdType(IdType.STRING).setVertexIdLength(64)
                .addTypes(TypeDefinition.newBuilder().setId(1).setNode(true).setName("org")).build();
        var id = EntityCodec.value("a");
        var entity = Entity.newBuilder().setNode(true).setType("org").setId(id).build();
        var cell = VersionedCell.newBuilder().addVersions(CellVersion.newBuilder().setTransactionId("tx")
                .setCoordinatorPart(13).setValue(entity.toByteString())).build();
        var decision = new AtomicReference<>(TransactionState.PREPARING);
        var reads = new AtomicInteger();
        String cluster = "point-read";
        try (var data = new RpcServer(new InetSocketAddress("127.0.0.1", 0), cluster, 1024 * 1024, 16, request -> {
            try {
                ReadKey read = ReadKey.parseFrom(request.getBody());
                assertFalse(read.getScan(), "点查不应扫描分片事务历史");
                int part = request.getContext().getPartId();
                ByteString key = read.getKey();
                reads.incrementAndGet();
                if (key.equals(TransactionEngine.transactionKey("tx"))) {
                    assertEquals(13, part);
                    return stored(TransactionRecord.newBuilder().setState(decision.get()).build().toByteString());
                }
                assertEquals(EntityCodec.part(true, id, graph), part);
                assertEquals(EntityCodec.key(true, "org", id, graph), key);
                return stored(cell.toByteString());
            } catch (Exception ex) { return CompletableFuture.failedFuture(ex); }
        }); var metadata = new RpcServer(new InetSocketAddress("127.0.0.1", 0), cluster, 1024 * 1024, 16, request -> {
            try {
                ByteString key = ReadKey.parseFrom(request.getBody()).getKey();
                if (key.toStringUtf8().equals("catalog/graph/G")) return stored(graph.toByteString());
                for (int part : List.of(13, EntityCodec.part(true, id, graph))) {
                    if (key.equals(StorageGateway.groupKey(graph.getId(), part))) {
                        return stored(DataGroupSpec.newBuilder().setGraphId(graph.getId()).setPartId(part)
                                .addMembers(Node.newBuilder().setClusterId(cluster).setNodeId("s").setRole(NodeRole.STORAGE)
                                        .setRpc(Endpoint.newBuilder().setHost("127.0.0.1").setPort(data.address().getPort())))
                                .build().toByteString());
                    }
                }
                throw new AssertionError("unexpected metadata key " + key.toStringUtf8());
            } catch (Exception ex) { return CompletableFuture.failedFuture(ex); }
        }); var gateway = new StorageGateway(cluster, List.of(metadata.address()))) {
            String query = "MATCH (n:org {id: $id}) RETURN n";
            var engine = new RemoteQueryEngine(gateway, work, "64MB", "1GB", 1);
            assertTrue(engine.execute("before", "G", query, Map.of("id", "a"), () -> false).rows().isEmpty());
            decision.set(TransactionState.COMMITTED);
            engine = new RemoteQueryEngine(gateway, work, "64MB", "1GB", 1);
            assertEquals(1, engine.execute("after", "G", query, Map.of("id", "a"), () -> false).rows().size());
            assertEquals(4, reads.get());
        }
    }

    private static CompletableFuture<RpcResponse> stored(ByteString value) {
        return CompletableFuture.completedFuture(RpcResponse.newBuilder().setCode("OK")
                .setBody(StoredValue.newBuilder().setFound(true).setValue(value).build().toByteString()).build());
    }

    @Test void useAndSchemaQueriesNeedNoDataRouteOrTransactionScan() throws Exception {
        AtomicInteger dataCalls = new AtomicInteger();
        var graph = GraphDefinition.newBuilder().setId(7).setName("G").setState("ACTIVE").setPartitions(32)
                .setSchemaVersion(1).addTypes(TypeDefinition.newBuilder().setNode(true).setName("N")
                        .addProperties(PropertyDefinition.newBuilder().setName("name").setType("STRING").setNullable(true))).build();
        try (var metadata = new RpcServer(new InetSocketAddress("127.0.0.1", 0), "meta-only", 1024 * 1024, 16, request -> {
                 try {
                     ReadKey key = ReadKey.parseFrom(request.getBody());
                     String name = key.getKey().toStringUtf8();
                     if (request.getContext().getGraphId() > 0 || key.getScan() || name.startsWith("catalog/group/")) {
                         dataCalls.incrementAndGet();
                         return CompletableFuture.completedFuture(RpcResponse.newBuilder().setCode("GROUP_UNAVAILABLE").build());
                     }
                     boolean found = name.equals("catalog/graph/G") || name.equals("catalog/graph/Deleted");
                     var stored = name.endsWith("Deleted") ? graph.toBuilder().setState("DROPPED").build() : graph;
                     return CompletableFuture.completedFuture(RpcResponse.newBuilder().setCode("OK").setBody(StoredValue.newBuilder()
                             .setFound(found).setValue(found ? stored.toByteString() : com.google.protobuf.ByteString.EMPTY).build().toByteString()).build());
                 } catch (Exception ex) { return CompletableFuture.failedFuture(ex); }
             }); var gateway = new StorageGateway("meta-only", List.of(metadata.address()))) {
            for (String query : List.of("USE G", "SHOW NODE TYPES", "SHOW REL TYPES", "SHOW INDEXES", "DESCRIBE NODE TYPE N", "RETURN 1 AS answer")) {
                var engine = new RemoteQueryEngine(gateway, work, "64MB", "1GB", 1);
                assertNotNull(engine.execute("metadata-test", "G", query, Map.of(), () -> false));
            }
            var engine = new RemoteQueryEngine(gateway, work, "64MB", "1GB", 1);
            assertNotNull(engine.execute("use-explicit-target", "PreviousGraph", "USE G", Map.of(), () -> false));
            assertEquals("GRAPH_NOT_FOUND", assertThrows(ClusterException.class,
                    () -> engine.execute("missing", "Missing", "USE Missing", Map.of(), () -> false)).code());
            assertEquals("GRAPH_NOT_FOUND", assertThrows(ClusterException.class,
                    () -> engine.execute("deleted", "Deleted", "USE Deleted", Map.of(), () -> false)).code());
            assertEquals(0, dataCalls.get());
        }
    }

    @Test void showIndexesIncludesPendingBuildAndExistingIndexes() throws Exception {
        var ready = IndexDefinition.newBuilder().setName("existing").setNode(true).setTypeName("N").addProperties("name").build();
        var pending = ready.toBuilder().setName("by_name").setUnique(true).setPending(true).build();
        var before = GraphDefinition.newBuilder().setId(7).setName("G").setState("ACTIVE").setSchemaVersion(1).addIndexes(ready).build();
        var definition = new AtomicReference<>(before.toBuilder().addIndexes(pending).setState("INDEX_BUILDING").build());
        var task = IndexBuildTask.newBuilder().setStage("BUILDING").setBefore(before).setIndex(pending).build();
        var otherTask = task.toBuilder().setBefore(before.toBuilder().setId(8)).setIndex(pending.toBuilder().setName("other")).build();
        try (var metadata = new RpcServer(new InetSocketAddress("127.0.0.1", 0), "meta-index", 1024 * 1024, 16, request -> {
            try {
                assertEquals(0, request.getContext().getGraphId());
                ReadKey key = ReadKey.parseFrom(request.getBody());
                var response = RpcResponse.newBuilder().setCode("OK");
                if (key.getScan()) {
                    assertEquals("tasks/index/", key.getKey().toStringUtf8());
                    response.setBody(ScanPage.newBuilder().addEntries(KeyValue.newBuilder().setValue(otherTask.toByteString()))
                            .addEntries(KeyValue.newBuilder().setValue(task.toByteString())).build().toByteString());
                } else {
                    assertEquals("catalog/graph/G", key.getKey().toStringUtf8());
                    response.setBody(StoredValue.newBuilder().setFound(true).setValue(definition.get().toByteString()).build().toByteString());
                }
                return CompletableFuture.completedFuture(response.build());
            } catch (Exception ex) { return CompletableFuture.failedFuture(ex); }
        }); var gateway = new StorageGateway("meta-index", List.of(metadata.address()))) {
            var engine = new RemoteQueryEngine(gateway, work, "64MB", "1GB", 1);
            var building = engine.execute("building-index", "G", "SHOW INDEXES", Map.of(), () -> false);
            assertEquals(List.of("name", "target", "type", "properties", "unique", "ready", "building"), building.columns());
            assertEquals(List.of(List.of("existing", "NODE", "N", "name", false, true, false),
                    List.of("by_name", "NODE", "N", "name", true, false, true)), building.rows());
            definition.set(before.toBuilder().addIndexes(pending.toBuilder().setPending(false)).setSchemaVersion(2).build());
            var finished = engine.execute("finished-index", "G", "SHOW INDEXES", Map.of(), () -> false);
            assertEquals(List.of("by_name", "NODE", "N", "name", true, true, false), finished.rows().get(1));
        }
    }
}
