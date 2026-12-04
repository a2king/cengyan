package io.cengyan.storage;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.protobuf.ByteString;
import io.cengyan.distributed.*;
import io.cengyan.protocol.proto.ClusterProtocol.*;
import io.cengyan.raft.RaftSettings;
import org.apache.ratis.protocol.RaftPeer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import java.net.*;
import java.nio.file.Path;
import java.time.Duration;
import java.util.*;
import static org.junit.jupiter.api.Assertions.*;

class TransactionRecoveryTest {
    @TempDir Path home;
    @Test @Timeout(90)
    void 后参与者冲突时清理已准备版本且不覆盖旧数据() throws Exception {
        int raft, rpc;
        try (var a = new ServerSocket(0); var b = new ServerSocket(0)) { raft = a.getLocalPort(); rpc = b.getLocalPort(); }
        var peer = RaftPeer.newBuilder().setId("s1").setAddress("127.0.0.1:" + raft).setClientAddress("127.0.0.1:" + rpc).build();
        var config = new StorageConfig("rollback", "s1", new InetSocketAddress("127.0.0.1", rpc), new InetSocketAddress("127.0.0.1", raft),
                home, List.of(peer), RaftSettings.defaults(), 8 * 1024 * 1024, 128, 4, 128);
        try (var server = new StorageServer(config); var storage = new StorageGateway("rollback", List.of(config.rpcAddress()))) {
            var graph = new DistributedCatalog(storage).create("graph", "G", 2, 1, IdType.INT64, IdType.INT64);
            var tx = new TransactionEngine(storage);
            ByteString a = TransactionEngine.text("entity/a"), b = TransactionEngine.text("entity/b");
            var seed = plan("seed", graph.getId(),
                    participant(0, change(a, null, "old-a")), participant(1, change(b, null, "old-b")));
            assertEquals(TransactionState.COMMITTED, tx.execute(seed).getState());
            TransactionRecord seedRecord = tx.record(graph.getId(), 0, "seed");
            assertEquals(0, seedRecord.getPlan().getParticipantsCount(), "已结束事务的协调记录只留摘要");
            TransactionRecord seedPlan = TransactionRecord.parseFrom(storage.get(graph.getId(), 0, TransactionEngine.transactionPlanKey("seed")));
            assertTrue(seedPlan.getPlan().getParticipantsCount() > 0);
            ByteString oldA = storage.get(graph.getId(), 0, a);
            var conflict = plan("conflict", graph.getId(), participant(0, change(a, oldA, "new-a")),
                    participant(1, change(b, null, "new-b")));
            assertEquals(TransactionState.ABORTED, tx.execute(conflict).getState());
            var scope = tx.new QueryScope(graph.getId(), 2);
            assertEquals("old-a", scope.value(storage.get(graph.getId(), 0, a)).toStringUtf8());
            assertEquals("old-b", scope.value(storage.get(graph.getId(), 1, b)).toStringUtf8());
            assertEquals(1, VersionedCell.parseFrom(storage.get(graph.getId(), 0, a)).getVersionsCount());
            assertTrue(tx.record(graph.getId(), 0, "conflict").getFinalized());
            var afterAbort = plan("after-abort", graph.getId(), participant(0, change(a, storage.get(graph.getId(), 0, a), "next-a")));
            assertEquals(TransactionState.COMMITTED, tx.execute(afterAbort).getState());
            // 同一读视图不能在另一分片读取时悄悄纳入后来提交的事务。
            assertEquals("old-a", scope.value(storage.get(graph.getId(), 0, a)).toStringUtf8());
            assertEquals("next-a", tx.new QueryScope(graph.getId(), 2).value(storage.get(graph.getId(), 0, a)).toStringUtf8());
            var expired = plan("expired", graph.getId(), participant(0, change(a, storage.get(graph.getId(), 0, a), "bad")))
                    .toBuilder().setDeadlineMs(System.currentTimeMillis() - 1).build();
            assertEquals(TransactionState.ABORTED, tx.execute(expired).getState());
            // 模拟超过去重保留窗口与最长查询保护期，不允许在活动查询中提前物化。
            long gcTime = System.currentTimeMillis() + java.util.concurrent.TimeUnit.HOURS.toMillis(26);
            new VersionMaintenance(storage).collect(tx.record(graph.getId(), 0, "after-abort"), gcTime);
            VersionedCell compacted = VersionedCell.parseFrom(storage.get(graph.getId(), 0, a));
            assertEquals(1, compacted.getVersionsCount());
            assertTrue(compacted.getVersions(0).getBaseline());
            assertEquals("next-a", tx.new QueryScope(graph.getId(), 2).value(storage.get(graph.getId(), 0, a)).toStringUtf8());
            assertEquals(0, tx.record(graph.getId(), 0, "after-abort").getPlan().getParticipantsCount());
            assertNull(storage.get(graph.getId(), 0, TransactionEngine.transactionPlanKey("after-abort")));
            assertNull(storage.get(graph.getId(), 0, TransactionEngine.transactionGcKey("after-abort")));
        }
    }

    @Test @Timeout(90)
    void 固定视图跨分片读取旧值且后台迁移后不再扫历史() throws Exception {
        int raft, rpc;
        try (var a = new ServerSocket(0); var b = new ServerSocket(0)) { raft = a.getLocalPort(); rpc = b.getLocalPort(); }
        var peer = RaftPeer.newBuilder().setId("s1").setAddress("127.0.0.1:" + raft).setClientAddress("127.0.0.1:" + rpc).build();
        var config = new StorageConfig("tx-views", "s1", new InetSocketAddress("127.0.0.1", rpc), new InetSocketAddress("127.0.0.1", raft),
                home, List.of(peer), RaftSettings.defaults(), 8 * 1024 * 1024, 128, 4, 128, 10, 32, 4, 1000);
        String readKey = "cengyan.transaction_read_views", indexKey = "cengyan.indexed_transaction_maintenance";
        String archiveKey = "cengyan.transaction_terminal_archive";
        Map<String, String> original = new HashMap<>();
        for (String flag : List.of(readKey, indexKey, archiveKey)) original.put(flag, System.getProperty(flag));
        try (var server = new StorageServer(config); var storage = new StorageGateway("tx-views", List.of(config.rpcAddress()))) {
            var graph = new DistributedCatalog(storage).create("graph-views", "G", 2, 1, IdType.INT64, IdType.INT64);
            long id = graph.getId();
            var transactions = new TransactionEngine(storage);
            var a = TransactionEngine.text("test/a");
            var b = TransactionEngine.text("test/b");
            var seeded = plan("seed", id, participant(0, change(a, null, "old-a")), participant(1, change(b, null, "old-b")));
            assertEquals(TransactionState.COMMITTED, transactions.execute(seeded).getState());
            // 模拟旧 Storage 写下尚未建立待办索引的事务。
            var legacyPlan = TransactionEngine.normalize(plan("legacy-old", id, participant(1, change(b, null, "ignored"))));
            var legacy = TransactionRecord.newBuilder().setPlan(legacyPlan.toBuilder().clearParticipants())
                    .setState(TransactionState.COMMITTED).setFinalized(true)
                    .setDecidedAtMs(System.currentTimeMillis() - Duration.ofHours(48).toMillis()).build();
            storage.write(id, 1, StorageGateway.batch("old-terminal").addMutations(TransactionEngine.put(
                    TransactionEngine.transactionKey("legacy-old"), legacy.toByteString())).build());
            var oldPendingPlan = TransactionEngine.normalize(plan("legacy-pending", id, participant(1, change(b, null, "bad")))
                    .toBuilder().setDeadlineMs(System.currentTimeMillis() - 1).build());
            storage.write(id, 1, StorageGateway.batch("old-pending").addMutations(TransactionEngine.put(
                    TransactionEngine.transactionKey("legacy-pending"), TransactionRecord.newBuilder()
                            .setPlan(oldPendingPlan).setState(TransactionState.PREPARING).build().toByteString())).build());
            var history = StorageGateway.batch("unrelated-history");
            for (int i = 0; i < 300; i++) {
                String requestId = "unrelated-" + i;
                history.addMutations(TransactionEngine.put(TransactionEngine.transactionKey(requestId), legacy.toBuilder()
                        .setPlan(legacy.getPlan().toBuilder().setTransactionId(requestId))
                        .setDecidedAtMs(System.currentTimeMillis()).build().toByteString()));
            }
            storage.write(id, 1, history.build());

            System.setProperty(readKey, "true");
            long pages = TransactionEngine.fullViewScanPages();
            try (var budget = StorageGateway.budget(32 * 1024 * 1024, () -> false)) {
                var old = transactions.new QueryScope(id, 2);
                var newer = plan("newer", id, participant(0, change(a, storage.get(id, 0, a), "new-a")),
                        participant(1, change(b, storage.get(id, 1, b), "new-b")));
                assertEquals(TransactionState.COMMITTED, transactions.execute(newer).getState());
                assertEquals("old-a", old.value(storage.get(id, 0, a)).toStringUtf8());
                assertEquals("old-b", old.value(storage.get(id, 1, b)).toStringUtf8());
                var fresh = transactions.new QueryScope(id, 2);
                assertEquals("new-a", fresh.value(storage.get(id, 0, a)).toStringUtf8());
                assertEquals("new-b", fresh.value(storage.get(id, 1, b)).toStringUtf8());
            }
            assertEquals(pages, TransactionEngine.fullViewScanPages());

            System.setProperty(indexKey, "true");
            long deadline = System.nanoTime() + Duration.ofSeconds(25).toNanos();
            while (System.nanoTime() < deadline && (!TransactionEngine.TX_INDEX_COMPLETE.equals(
                    storage.get(id, 1, TransactionEngine.indexProgressKey(false)))
                    || storage.get(id, 1, TransactionEngine.dueKey(legacy)) != null
                    || !transactions.record(id, 1, "legacy-pending").getFinalized())) Thread.sleep(100);
            assertEquals(TransactionEngine.TX_INDEX_COMPLETE, storage.get(id, 1, TransactionEngine.indexProgressKey(false)));
            assertEquals(TransactionState.ABORTED, transactions.record(id, 1, "legacy-pending").getState());
            assertNull(storage.get(id, 1, TransactionEngine.dueKey(legacy)));
            assertEquals(legacy, transactions.record(id, 1, "legacy-old"));
            var metrics = new ObjectMapper();
            var before = metrics.readTree(storage.call(0, 0, "ops.metrics", "", ByteString.EMPTY, Duration.ofSeconds(5)).getBody().toByteArray());

            // 启用归档前，普通 GC 已经删除这个事务的到期待办，需要重新发现老墓碑。
            System.setProperty(archiveKey, "true");
            deadline = System.nanoTime() + Duration.ofSeconds(25).toNanos();
            while (System.nanoTime() < deadline
                    && storage.get(id, 1, TransactionEngine.transactionKey("legacy-old")) != null) Thread.sleep(100);
            assertNull(storage.get(id, 1, TransactionEngine.transactionKey("legacy-old")));
            assertEquals(legacy, transactions.record(id, 1, "legacy-old"));
            assertEquals(legacy, transactions.execute(legacyPlan));
            assertEquals("new-b", transactions.new QueryScope(id).value(storage.get(id, 1, b)).toStringUtf8());
            var after = metrics.readTree(storage.call(0, 0, "ops.metrics", "", ByteString.EMPTY, Duration.ofSeconds(5)).getBody().toByteArray());
            assertTrue(after.path("transactionIndexPages").asLong() > before.path("transactionIndexPages").asLong());
            assertEquals(before.path("legacyTransactionRecoveryPages").asLong(), after.path("legacyTransactionRecoveryPages").asLong());
        } finally {
            original.forEach((key, value) -> { if (value == null) System.clearProperty(key); else System.setProperty(key, value); });
        }
    }
    @Test @Timeout(60)
    void 手动回收只处理指定分片且保留未到期事务() throws Exception {
        int raft, rpc;
        try (var a = new ServerSocket(0); var b = new ServerSocket(0)) { raft = a.getLocalPort(); rpc = b.getLocalPort(); }
        var peer = RaftPeer.newBuilder().setId("s1").setAddress("127.0.0.1:" + raft).setClientAddress("127.0.0.1:" + rpc).build();
        var config = new StorageConfig("tx-job", "s1", new InetSocketAddress("127.0.0.1", rpc), new InetSocketAddress("127.0.0.1", raft),
                home, List.of(peer), RaftSettings.defaults(), 8 * 1024 * 1024, 128, 4, 128);
        var json = new com.fasterxml.jackson.databind.ObjectMapper();
        String flag = "cengyan.indexed_transaction_maintenance";
        String previous = System.setProperty(flag, "true");
        try (var server = new StorageServer(config); var storage = new StorageGateway("tx-job", List.of(config.rpcAddress()))) {
            var graph = new DistributedCatalog(storage).create("job-graph", "Jobs", 2, 1, IdType.INT64, IdType.INT64);
            long graphId = graph.getId();
            long deadline = System.nanoTime() + Duration.ofSeconds(20).toNanos();
            while (System.nanoTime() < deadline && maintenanceMetrics(storage, json).path("lastReclaimAtMs").asLong() == 0) Thread.sleep(50);
            assertTrue(maintenanceMetrics(storage, json).path("lastReclaimAtMs").asLong() > 0);
            var old = seedDue(storage, graphId, 0, "expired", Duration.ofHours(48));
            var fresh = seedDue(storage, graphId, 0, "fresh", Duration.ofHours(12));
            var anotherShard = seedDue(storage, graphId, 1, "other-shard", Duration.ofHours(48));
            var request = json.createObjectNode().put("graph", "Jobs").put("part", 0);
            var created = jobRequest(storage, json, TransactionMaintenanceJobs.START, "manual-1", request);
            assertEquals("QUEUED", created.path("state").asText());
            assertEquals("manual-1", created.path("id").asText());
            var statusRequest = json.createObjectNode().put("jobId", "manual-1");
            com.fasterxml.jackson.databind.JsonNode status;
            deadline = System.nanoTime() + Duration.ofSeconds(20).toNanos();
            do {
                status = jobRequest(storage, json, TransactionMaintenanceJobs.STATUS, "", statusRequest);
                if (Set.of("COMPLETED", "PARTIAL").contains(status.path("state").asText())) break;
                Thread.sleep(50);
            } while (System.nanoTime() < deadline);
            assertEquals("COMPLETED", status.path("state").asText(), status.toString());
            assertEquals(1, status.path("reclaimed").asInt());
            assertEquals("COMPLETED", jobRequest(storage, json, TransactionMaintenanceJobs.START, "manual-1", request).path("state").asText());
            assertNull(storage.get(graphId, 0, TransactionEngine.dueKey(old)));
            assertNotNull(storage.get(graphId, 0, TransactionEngine.dueKey(fresh)));
            assertNotNull(storage.get(graphId, 1, TransactionEngine.dueKey(anotherShard)));
            assertEquals(1, maintenanceMetrics(storage, json).path("reclaimCompleted").asLong());
        } finally {
            if (previous == null) System.clearProperty(flag); else System.setProperty(flag, previous);
        }
    }

    private static TransactionRecord seedDue(StorageGateway storage, long graph, int part, String id, Duration age) {
        var plan = TransactionPlan.newBuilder().setGraphId(graph).setCoordinatorPart(part).setTransactionId(id);
        var record = TransactionRecord.newBuilder().setPlan(plan).setState(TransactionState.COMMITTED).setFinalized(true)
                .setDecidedAtMs(System.currentTimeMillis() - age.toMillis()).build();
        storage.write(graph, part, StorageGateway.batch("seed-due/" + id)
                .addMutations(TransactionEngine.put(TransactionEngine.indexProgressKey(false), TransactionEngine.TX_INDEX_COMPLETE))
                .addMutations(TransactionEngine.put(TransactionEngine.transactionKey(id), record.toByteString()))
                .addMutations(TransactionEngine.indexEntry(record)).build());
        return record;
    }

    private static com.fasterxml.jackson.databind.JsonNode maintenanceMetrics(StorageGateway storage, com.fasterxml.jackson.databind.ObjectMapper json) throws Exception {
        return json.readTree(storage.call(0, 0, "ops.metrics", "", ByteString.EMPTY, Duration.ofSeconds(5)).getBody().toByteArray())
                .path("transactionMaintenance");
    }

    private static com.fasterxml.jackson.databind.JsonNode jobRequest(StorageGateway storage, com.fasterxml.jackson.databind.ObjectMapper json,
            String method, String id, com.fasterxml.jackson.databind.JsonNode body) throws Exception {
        return json.readTree(storage.call(0, 0, method, id, ByteString.copyFrom(json.writeValueAsBytes(body)), Duration.ofSeconds(5))
                .getBody().toByteArray()).path("job");
    }

    private static TransactionPlan plan(String id, long graph, ParticipantPlan... participants) {
        return TransactionPlan.newBuilder().setTransactionId(id).setGraphId(graph).setDeadlineMs(System.currentTimeMillis() + 30000)
                .addAllParticipants(Arrays.asList(participants)).build();
    }
    private static ParticipantPlan participant(int part, ConditionalMutation... changes) {
        return ParticipantPlan.newBuilder().setPartId(part).addAllChanges(Arrays.asList(changes)).build();
    }
    private static ConditionalMutation change(ByteString key, ByteString old, String value) {
        var builder = ConditionalMutation.newBuilder().setKey(key).setValue(TransactionEngine.text(value)).setExpectedPresent(old != null);
        if (old != null) builder.setExpectedCell(old);
        return builder.build();
    }
}
