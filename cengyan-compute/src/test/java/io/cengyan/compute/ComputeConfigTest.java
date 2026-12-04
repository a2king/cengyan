package io.cengyan.compute;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.*;

class ComputeConfigTest {
    @Test void resultSizeDefaultAndBoundary(@TempDir Path directory) throws Exception {
        Path file = directory.resolve("compute.properties");
        String base = """
                cluster_id=test
                node_id=c1
                client_address=127.0.0.1:19669
                rpc_address=127.0.0.1:19801
                raft_address=127.0.0.1:19800
                data_dir=compute-data
                compute_members=c1@127.0.0.1:19801@127.0.0.1:19800@127.0.0.1:19669
                storage_seeds=127.0.0.1:19701
                root_password=test-only
                """;
        Files.writeString(file, base);
        assertEquals(16 * 1024 * 1024, ComputeConfig.load(file).resultMaxBytes());
        Files.writeString(file, base + "result_max_bytes=134217728\n");
        assertEquals(128 * 1024 * 1024, ComputeConfig.load(file).resultMaxBytes());
        Files.writeString(file, base + "result_max_bytes=134217729\n");
        assertThrows(IllegalArgumentException.class, () -> ComputeConfig.load(file));
    }
}
