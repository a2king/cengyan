package io.cengyan.raft;

import com.google.protobuf.ByteString;
import io.cengyan.protocol.proto.ClusterProtocol.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.*;

class TransactionReadViewTest {
    @TempDir Path home;

    @Test
    void 事务视图读取原决定且关闭后显式失效() throws Exception {
        var key = ByteString.copyFromUtf8("__tx/w1");
        try (var machine = RocksStateMachine.freshReplica(home.resolve("data"))) {
            var open = ReadKey.newBuilder().setOpenTransactionView(true).setScanId("view-1")
                    .setTransactionViewTtlMs(10_000).build();
            assertEquals("view-1", TransactionReadView.parseFrom(query(machine, open)).getId());
            var committed = TransactionRecord.newBuilder().setState(TransactionState.COMMITTED).build();
            var write = WriteBatch.newBuilder().setRequestId("write").setExpiresAtMs(2_000_000_000_000L)
                    .addMutations(Mutation.newBuilder().setKey(key).setValue(committed.toByteString()));
            assertEquals("OK", machine.applyReplica(write.build(), 1).getCode());

            var read = ReadKey.newBuilder().setReadTransactionView(true).setCursorId("view-1").addKeys(key).build();
            var original = BatchValues.parseFrom(query(machine, read));
            assertFalse(original.getTransactionViewExpired());
            assertFalse(original.getValues(0).getFound());
            query(machine, ReadKey.newBuilder().setCloseTransactionView(true).setCursorId("view-1").build());
            assertTrue(BatchValues.parseFrom(query(machine, read)).getTransactionViewExpired());
            assertTrue(StoredValue.parseFrom(query(machine, ReadKey.newBuilder().setKey(key).build())).getFound());
        }
    }

    private static ByteString query(RocksStateMachine machine, ReadKey read) {
        var reply = machine.query(RocksStateMachine.message(read.toByteArray())).join();
        return ByteString.copyFrom(reply.getContent().toByteArray());
    }
}
