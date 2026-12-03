package io.cengyan.raft;

import com.google.protobuf.ByteString;
import io.cengyan.protocol.proto.ClusterProtocol.*;
import org.apache.ratis.client.RaftClient;
import org.apache.ratis.protocol.*;
import org.apache.ratis.server.RaftServer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import java.net.ServerSocket;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.*;
import java.util.concurrent.TimeUnit;
import static org.junit.jupiter.api.Assertions.*;

class SnapshotInstallTest {
    @TempDir Path home;

    @Test @Timeout(45)
    void 正常重启复用已封存快照且强杀路径仍补校验和() throws Exception {
        int port;
        try (var socket = new ServerSocket(0)) { port = socket.getLocalPort(); }
        String cluster = "planned-restart";
        String invocation = "0123456789abcdef0123456789abcdef";
        var peer = RaftPeer.newBuilder().setId("s1").setAddress("127.0.0.1:" + port).build();
        var metadata = RaftGroup.valueOf(GroupIds.metadata(cluster), peer);
        var id = GroupIds.data(cluster, 1, 0);
        var group = RaftGroup.valueOf(id, peer);
        var settings = new RaftSettings(1024 * 1024, 1000, 0, 1);
        Path root = home.resolve("planned");
        Path sm = root.resolve("raft").resolve(id.getUuid().toString()).resolve("sm");
        Path receipt = root.resolve("planned-restart.properties");
        ByteString key = ByteString.copyFromUtf8("test");
        long sealed;
        Path legacy;
        var before = new RaftNode(cluster, "s1", "127.0.0.1", port, root, metadata, settings);
        boolean stopping = false;
        try {
            before.addGroup(group);
            var machine = (RocksStateMachine) before.server().getDivision(id).getStateMachine();
            try (var client = before.client(group)) {
                write(client, key, "before");
                sealed = machine.takeSnapshot();
                assertTrue(sealed > 0);
                write(client, key, "after");
            }
            var applied = before.flushForPlannedRestart();
            assertTrue(applied.get(id).getIndex() > sealed);
            var position = applied.get(id);
            legacy = Files.createDirectory(sm.resolve(CheckpointStorage.name(position.getTerm(), position.getIndex())));
            Files.writeString(legacy.resolve("CURRENT"), "legacy-checkpoint\n");
            stopping = true;
            before.closePlanned("maintenance", "boot", invocation, applied);
        } finally { if (!stopping) before.close(); }
        assertTrue(Files.isRegularFile(receipt), "所有分片刷盘并关库后应写出重启凭证");
        byte[] writtenReceipt = Files.readAllBytes(receipt);

        try (var restarted = new RaftNode(cluster, "s1", "127.0.0.1", port, root, metadata, settings,
                false, "127.0.0.1", invocation); var client = restarted.client(group)) {
            var machine = (RocksStateMachine) restarted.server().getDivision(id).getStateMachine();
            assertEquals(sealed, machine.getLatestSnapshot().getIndex());
            assertFalse(Files.exists(legacy.resolve("CURRENT.md5")));
            assertFalse(Files.exists(receipt), "启动必须消费凭证");
            var division = restarted.server().getDivision(id);
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(8);
            while (!division.getInfo().isLeaderReady() && System.nanoTime() < deadline) Thread.sleep(20);
            assertTrue(division.getInfo().isLeaderReady());
            var read = ReadKey.newBuilder().setKey(key).build();
            var reply = client.async().sendReadOnly(RocksStateMachine.message(read.toByteArray())).get(10, TimeUnit.SECONDS);
            assertTrue(reply.isSuccess());
            assertEquals("after", StoredValue.parseFrom(reply.getMessage().getContent().toByteArray()).getValue().toStringUtf8());
        }
        // A receipt alone is insufficient if systemd did not confirm a clean stop.
        Files.write(receipt, writtenReceipt);
        try (var fallback = new RaftNode(cluster, "s1", "127.0.0.1", port, root, metadata, settings)) {
            assertTrue(Files.isRegularFile(legacy.resolve("CURRENT.md5")));
            assertFalse(Files.exists(receipt));
        }
    }

    private static void write(RaftClient client, ByteString key, String value) throws Exception {
        var request = WriteBatch.newBuilder().setRequestId(value).setExpiresAtMs(2_000_000_000_000L)
                .addMutations(Mutation.newBuilder().setKey(key).setValue(ByteString.copyFromUtf8(value))).build();
        var reply = client.io().send(RocksStateMachine.message(request.toByteArray()));
        assertTrue(reply.isSuccess());
        assertEquals("OK", BatchResult.parseFrom(reply.getMessage().getContent().toByteArray()).getCode());
    }

    @Test @Timeout(45)
    void 快照校验期间仍可提交日志并读取() throws Exception {
        int port;
        try (var socket = new ServerSocket(0)) { port = socket.getLocalPort(); }
        String cluster = "async-snapshot";
        var peer = RaftPeer.newBuilder().setId("s1").setAddress("127.0.0.1:" + port).build();
        var metadata = RaftGroup.valueOf(GroupIds.metadata(cluster), peer);
        var id = GroupIds.data(cluster, 1, 0);
        var group = RaftGroup.valueOf(id, peer);
        var settings = new RaftSettings(1024 * 1024, 100, 0, 1);
        Path root = home.resolve("async");
        java.nio.file.Files.createDirectories(root);
        java.nio.file.Files.writeString(root.resolve("operations.properties"),
                "async_snapshot_seal=true\nbackground_bytes_per_second=16384\n");
        ByteString key = ByteString.copyFromUtf8("key");
        try (var node = new RaftNode(cluster, "s1", "127.0.0.1", port, root, metadata, settings);
             var client = node.client(group)) {
            node.addGroup(group);
            var machine = (RocksStateMachine) node.server().getDivision(id).getStateMachine();
            byte[] payload = new byte[512 * 1024];
            new Random(1).nextBytes(payload);
            var first = WriteBatch.newBuilder().setRequestId("before").setExpiresAtMs(2_000_000_000_000L)
                    .addMutations(Mutation.newBuilder().setKey(key).setValue(ByteString.copyFrom(payload))).build();
            var written = client.io().send(RocksStateMachine.message(first.toByteArray()));
            assertTrue(written.isSuccess());
            assertEquals("OK", BatchResult.parseFrom(written.getMessage().getContent().toByteArray()).getCode());
            assertEquals(-1, machine.takeSnapshot());
            Path sm = root.resolve("raft").resolve(id.getUuid().toString()).resolve("sm");
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
            boolean staged;
            do {
                try (var files = java.nio.file.Files.list(sm)) {
                    staged = files.anyMatch(p -> p.getFileName().toString().startsWith("pending-snap-"));
                }
                if (!staged) Thread.sleep(20);
            } while (!staged && System.nanoTime() < deadline);
            assertTrue(staged);
            assertNull(machine.getLatestSnapshot());
            var second = first.toBuilder().setRequestId("during")
                    .setMutations(0, first.getMutations(0).toBuilder().setValue(ByteString.copyFromUtf8("new"))).build();
            var updated = client.async().send(RocksStateMachine.message(second.toByteArray())).get(5, TimeUnit.SECONDS);
            assertTrue(updated.isSuccess());
            assertEquals("OK", BatchResult.parseFrom(updated.getMessage().getContent().toByteArray()).getCode());
            var read = ReadKey.newBuilder().setKey(key).build();
            var reply = client.async().sendReadOnly(RocksStateMachine.message(read.toByteArray())).get(5, TimeUnit.SECONDS);
            assertTrue(reply.isSuccess());
            assertEquals("new", StoredValue.parseFrom(reply.getMessage().getContent().toByteArray()).getValue().toStringUtf8());
            assertNull(machine.getLatestSnapshot());
        }
        try (var node = new RaftNode(cluster, "s1", "127.0.0.1", port, root, metadata, settings);
             var client = node.client(group)) {
            var machine = (RocksStateMachine) node.server().getDivision(id).getStateMachine();
            var division = node.server().getDivision(id);
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(8);
            while (!division.getInfo().isLeaderReady() && System.nanoTime() < deadline) Thread.sleep(20);
            assertTrue(division.getInfo().isLeaderReady());
            var read = ReadKey.newBuilder().setKey(key).build();
            var result = client.async().sendReadOnly(RocksStateMachine.message(read.toByteArray())).get(10, TimeUnit.SECONDS);
            assertTrue(result.isSuccess());
            assertEquals("new", StoredValue.parseFrom(result.getMessage().getContent().toByteArray()).getValue().toStringUtf8());
            var recovered = WriteBatch.newBuilder().setRequestId("after-restart").setExpiresAtMs(2_000_000_000_000L)
                    .addMutations(Mutation.newBuilder().setKey(key).setValue(ByteString.copyFromUtf8("recovered"))).build();
            var reply = client.io().send(RocksStateMachine.message(recovered.toByteArray()));
            assertTrue(reply.isSuccess());
            assertEquals("OK", BatchResult.parseFrom(reply.getMessage().getContent().toByteArray()).getCode());
            assertFalse(machine.isUntrusted());
        }
    }

    @Test @Timeout(60)
    void 缺少历史导入上传段会隔离副本并保持到重启后() throws Exception {
        int port;
        try (var socket = new ServerSocket(0)) { port = socket.getLocalPort(); }
        RaftPeer peer = RaftPeer.newBuilder().setId("s1").setAddress("127.0.0.1:" + port).build();
        var id = GroupIds.data("failed-replay", 1, 0);
        var group = RaftGroup.valueOf(id, peer);
        var settings = RaftSettings.defaults();
        Path root = home.resolve("failed");
        try (var node = new RaftNode("failed-replay", "s1", "127.0.0.1", port, root, group, settings);
             var client = node.client(group)) {
            var publish = ImportPublish.newBuilder().setSessionId("missing").setTypeId(1).setTypeName("N")
                    .setNode(true).setConflict(ImportConflict.IMPORT_IGNORE).addRuns(ByteString.copyFrom(new byte[32])).build();
            var command = WriteBatch.newBuilder().setRequestId("history").setExpiresAtMs(2_000_000_000_000L)
                    .setImportPublish(publish).build();
            assertThrows(Exception.class, () -> {
                var reply = client.io().send(RocksStateMachine.message(command.toByteArray()));
                if (!reply.isSuccess()) throw new java.io.IOException(String.valueOf(reply.getException()));
            });
            var machine = (RocksStateMachine) node.server().getDivision(id).getStateMachine();
            assertTrue(machine.isUntrusted());
            assertEquals(-1L, machine.takeSnapshot());
        }
        try (var node = new RaftNode("failed-replay", "s1", "127.0.0.1", port, root, group, settings)) {
            var machine = (RocksStateMachine) node.server().getDivision(id).getStateMachine();
            assertTrue(machine.isUntrusted());
            assertTrue(machine.query(RocksStateMachine.message(ReadKey.newBuilder().setKey(ByteString.copyFromUtf8("key"))
                    .build().toByteArray())).isCompletedExceptionally());
        }
    }

    @Test @Timeout(90)
    void 新副本通过Checkpoint安装追平已压缩日志() throws Exception {
        int a, b;
        try (var one = new ServerSocket(0); var two = new ServerSocket(0)) { a = one.getLocalPort(); b = two.getLocalPort(); }
        RaftPeer first = RaftPeer.newBuilder().setId("s1").setAddress("127.0.0.1:" + a).build();
        RaftPeer second = RaftPeer.newBuilder().setId("s2").setAddress("127.0.0.1:" + b)
                .setStartupRole(org.apache.ratis.proto.RaftProtos.RaftPeerRole.LISTENER).build();
        var id = GroupIds.data("snapshot-install", 1, 0);
        var initial = RaftGroup.valueOf(id, first);
        var settings = new RaftSettings(1024 * 1024, 10, 0, 1);
        try (var source = new RaftNode("snapshot-install", "s1", "127.0.0.1", a, home.resolve("s1"), initial, settings);
             var client = source.client(initial)) {
            for (int i = 0; i < 24; i++) {
                var write = WriteBatch.newBuilder().setRequestId("r" + i).setExpiresAtMs(2_000_000_000_000L)
                        .addMutations(Mutation.newBuilder().setKey(ByteString.copyFromUtf8("key")).setValue(ByteString.copyFromUtf8("value-" + i))).build();
                assertTrue(client.io().send(RocksStateMachine.message(write.toByteArray())).isSuccess());
            }
            var division = source.server().getDivision(id);
            long snapshot = division.getStateMachine().takeSnapshot();
            assertTrue(snapshot > 0);
            division.getRaftLog().purge(snapshot).get(10, TimeUnit.SECONDS);
            var targetGroup = RaftGroup.valueOf(id, first, second);
            try (var target = new RaftNode("snapshot-install", "s2", "127.0.0.1", b, home.resolve("s2"), targetGroup, settings)) {
                assertTrue(client.admin().setConfiguration(List.of(first), List.of(second)).isSuccess());
                RaftPeer voting = RaftPeer.newBuilder().setId("s2").setAddress(second.getAddress()).build();
                assertTrue(client.admin().setConfiguration(List.of(first, voting), List.of()).isSuccess());
                long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
                while (target.server().getDivision(id).getInfo().getLastAppliedIndex() < snapshot && System.nanoTime() < deadline) Thread.sleep(20);
                assertTrue(target.server().getDivision(id).getInfo().getLastAppliedIndex() >= snapshot);
                var read = target.server().getDivision(id).getStateMachine().query(RocksStateMachine.message(
                        ReadKey.newBuilder().setKey(ByteString.copyFromUtf8("key")).build().toByteArray())).join();
                assertEquals("value-23", StoredValue.parseFrom(read.getContent().toByteArray()).getValue().toStringUtf8());
            }
        }
    }

    @Test @Timeout(90)
    void 重启直接打开原库而不是再复制一份快照() throws Exception {
        int port;
        try (var socket = new ServerSocket(0)) { port = socket.getLocalPort(); }
        RaftPeer peer = RaftPeer.newBuilder().setId("s1").setAddress("127.0.0.1:" + port).build();
        var id = GroupIds.data("reopen", 1, 0);
        var group = RaftGroup.valueOf(id, peer);
        var settings = new RaftSettings(1024 * 1024, 10, 0, 1);
        Path root = home.resolve("reopen");
        try (var node = new RaftNode("reopen", "s1", "127.0.0.1", port, root, group, settings);
             var client = node.client(group)) {
            var write = WriteBatch.newBuilder().setRequestId("once").setExpiresAtMs(2_000_000_000_000L)
                    .addMutations(Mutation.newBuilder().setKey(ByteString.copyFromUtf8("key")).setValue(ByteString.copyFromUtf8("kept"))).build();
            assertTrue(client.io().send(RocksStateMachine.message(write.toByteArray())).isSuccess());
            assertTrue(node.server().getDivision(id).getStateMachine().takeSnapshot() > 0);
        }
        Path dbSst = null;
        Path snapSst = null;
        try (var files = java.nio.file.Files.walk(root)) {
            for (Path path : files.toList()) {
                String name = path.getFileName().toString();
                assertFalse(name.startsWith("snapshot.") || name.startsWith("work-"), "不再保留整库 zip 或第二份工作目录");
                if (!name.endsWith(".sst") || path.getParent() == null) continue;
                String parent = path.getParent().getFileName().toString();
                if (parent.equals("db")) dbSst = path;
                if (parent.startsWith("snap-")) snapSst = path;
            }
        }
        if (dbSst != null && snapSst != null) {
            assertEquals(java.nio.file.Files.getAttribute(dbSst, "basic:fileKey"), java.nio.file.Files.getAttribute(snapSst, "basic:fileKey"),
                    "快照应与工作库共享 SST，而不是再复制一份");
        }
        try (var node = new RaftNode("reopen", "s1", "127.0.0.1", port, root, group, settings)) {
            var read = node.server().getDivision(id).getStateMachine().query(RocksStateMachine.message(
                    ReadKey.newBuilder().setKey(ByteString.copyFromUtf8("key")).build().toByteArray())).join();
            assertEquals("kept", StoredValue.parseFrom(read.getContent().toByteArray()).getValue().toStringUtf8());
        }
    }
}
