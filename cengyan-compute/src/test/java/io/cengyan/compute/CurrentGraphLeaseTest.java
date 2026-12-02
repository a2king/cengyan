package io.cengyan.compute;

import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

class CurrentGraphLeaseTest {
    @Test void 目录语句不因会话图申请租约() {
        assertFalse(ComputeServer.requiresSchemaLease("execute", "SHOW GRAPHS"));
        assertFalse(ComputeServer.requiresSchemaLease("execute", "  show aliases"));
        assertFalse(ComputeServer.requiresSchemaLease("execute", "CREATE GRAPH demo PARTS 32"));
        assertFalse(ComputeServer.requiresSchemaLease("createGraph", ""));
        assertFalse(ComputeServer.requiresSchemaLease("execute", "USE demo"));
        assertFalse(ComputeServer.requiresSchemaLease("execute", "SHOW NODE TYPES"));
        assertFalse(ComputeServer.requiresSchemaLease("execute", "SHOW REL TYPES"));
        assertFalse(ComputeServer.requiresSchemaLease("execute", "SHOW INDEXES"));
        assertFalse(ComputeServer.requiresSchemaLease("execute", "DESCRIBE NODE TYPE N"));
        assertTrue(ComputeServer.requiresSchemaLease("execute", "MATCH (n) RETURN n"));
        assertTrue(ComputeServer.requiresSchemaLease("execute", "CREATE INDEX by_name ON NODE TYPE N (name)"));
        assertTrue(ComputeServer.requiresSchemaLease("bulkInsert", "SHOW GRAPHS"));
    }
}
