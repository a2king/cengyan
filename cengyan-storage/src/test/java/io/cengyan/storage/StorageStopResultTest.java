package io.cengyan.storage;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;

class StorageStopResultTest {
    @Test void verifiesPreviousInvocationAndRejectsForcedStops() {
        String old = "c0ffee00000000000000000000000000";
        String current = "0123456789abcdef0123456789abcdef";
        assertEquals(old, StorageServer.cleanInvocation(old + " success exited 0\n", current));
        assertEquals(old, StorageServer.cleanInvocation(old + " success killed TERM", current));
        assertEquals(old, StorageServer.cleanInvocation(old + " exit-code exited 143", current));
        assertEquals("", StorageServer.cleanInvocation(old + " timeout killed KILL", current));
        assertEquals("", StorageServer.cleanInvocation(old + " signal killed KILL", current));
        assertEquals("", StorageServer.cleanInvocation(old + " timeout exited 143", current));
        assertEquals("", StorageServer.cleanInvocation(current + " success exited 0", current));
        assertEquals("", StorageServer.cleanInvocation("invalid success exited 0", current));
    }
}
