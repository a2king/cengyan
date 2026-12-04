package io.cengyan.studio.cluster;

import io.cengyan.studio.cluster.ClusterState.Role;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.LinkedHashMap;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

class ConfigCatalogTest {
    @Test void computeResultLimitAccepts128MiB() {
        ConfigCatalog catalog = ConfigCatalog.load();
        assertTrue(catalog.validate(Role.COMPUTE, Map.of("result_max_bytes", "134217728")).isEmpty());
        assertTrue(catalog.validate(Role.COMPUTE, Map.of("result_max_bytes", "134217729")).containsKey("result_max_bytes"));
        assertEquals("16777216", catalog.entry(Role.COMPUTE, "result_max_bytes").orElseThrow().defaultValue());
    }

    @Test void transactionMaintenanceIsSeededOnlyForNewStudioClusters(@TempDir Path home) throws Exception {
        String flag = "-Dcengyan.indexed_transaction_maintenance=true";
        ConfigCatalog catalog = ConfigCatalog.load();
        var created = new ClusterStore(home.resolve("new"));
        var initial = created.get().config();
        String storageJvm = catalog.effective(Role.STORAGE, initial, null).get("JAVA_OPTS");
        assertEquals(catalog.entry(Role.STORAGE, "JAVA_OPTS").orElseThrow().defaultValue() + " " + flag, storageJvm);
        assertFalse(catalog.effective(Role.COMPUTE, initial, null).get("JAVA_OPTS").contains(flag));
        assertEquals(initial, created.history().getFirst());
        assertEquals(initial, new ClusterStore(created.dataDir()).get().config());

        Path oldDir = Files.createDirectory(home.resolve("existing"));
        ClusterState existing = ClusterState.empty("existing");
        ClusterStore.write(oldDir.resolve("state.json"), existing);
        var reopened = new ClusterStore(oldDir);
        assertEquals(existing, reopened.get());
        assertFalse(catalog.effective(Role.STORAGE, reopened.get().config(), null).get("JAVA_OPTS").contains(flag));
    }

    @Test void transactionPlanLimitIsConfigurableAndFitsRpc() {
        ConfigCatalog catalog = ConfigCatalog.load();
        ConfigCatalog.Entry storage = catalog.entry(Role.STORAGE, "transaction_plan_max_bytes").orElseThrow();
        ConfigCatalog.Entry compute = catalog.entry(Role.COMPUTE, "transaction_plan_max_bytes").orElseThrow();
        assertEquals("16777216", storage.defaultValue());
        assertEquals(storage.defaultValue(), compute.defaultValue());
        Map<String, String> values = new LinkedHashMap<>();
        catalog.entries(Role.STORAGE).forEach(entry -> values.put(entry.key(), entry.defaultValue()));
        assertFalse(catalog.crossCheck(Role.STORAGE, values).containsKey("transaction_plan_max_bytes"));
        values.put("transaction_plan_max_bytes", String.valueOf(64 * 1024 * 1024));
        assertTrue(catalog.crossCheck(Role.STORAGE, values).containsKey("transaction_plan_max_bytes"));
    }
}
