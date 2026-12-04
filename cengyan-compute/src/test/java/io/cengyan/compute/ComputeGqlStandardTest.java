package io.cengyan.compute;

import com.fasterxml.jackson.databind.*;
import com.fasterxml.jackson.databind.node.ObjectNode;
import io.cengyan.storage.*;
import io.cengyan.raft.RaftSettings;
import org.apache.ratis.protocol.RaftPeer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import java.net.*;
import java.io.*;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.*;
import static org.junit.jupiter.api.Assertions.*;

/** 标准写法经过真实 Storage：标准建图、默认可空、写入后 RETURN、REMOVE 属性、重试取回结果、USE 前缀。 */
class ComputeGqlStandardTest {
    @TempDir Path home;
    private static final ObjectMapper JSON = new ObjectMapper();

    @Test @Timeout(180)
    void 标准写法端到端() throws Exception {
        List<ServerSocket> reserved = new ArrayList<>(); int[] ports = new int[5];
        try { for (int i = 0; i < ports.length; i++) { var socket = new ServerSocket(0); reserved.add(socket); ports[i] = socket.getLocalPort(); } }
        finally { for (var socket : reserved) socket.close(); }
        var storage = new StorageConfig("gqlstd", "s1", address(ports[0]), address(ports[1]), home.resolve("storage"),
                List.of(RaftPeer.newBuilder().setId("s1").setAddress(address(ports[1])).setClientAddress(address(ports[0])).build()), RaftSettings.defaults(),
                16 * 1024 * 1024, 128, 4, 128);
        var compute = new ComputeConfig("gqlstd", "c1", address(ports[2]), address(ports[3]), address(ports[4]), home.resolve("compute"),
                List.of(new ComputeConfig.Peer("c1", address(ports[3]), address(ports[4]), address(ports[2]))), List.of(address(ports[0])),
                2, 32, 10000, 60000, 64L * 1024 * 1024, 128L * 1024 * 1024, 1024L * 1024 * 1024, 2L * 1024 * 1024 * 1024,
                10000, 1024 * 1024, "secret");
        java.nio.file.Files.createDirectories(storage.directory());
        try (var storageServer = new StorageServer(storage); var computeServer = new ComputeServer(compute); var socket = new Socket("127.0.0.1", ports[2])) {
            socket.setSoTimeout(60000);
            var writer = new BufferedWriter(new OutputStreamWriter(socket.getOutputStream(), StandardCharsets.UTF_8));
            var reader = new BufferedReader(new InputStreamReader(socket.getInputStream(), StandardCharsets.UTF_8));
            JsonNode login = call(writer, reader, JSON.createObjectNode().put("op", "login").put("user", "root").put("password", "secret"));
            ok(login);
            String token = login.path("token").asText();

            ok(call(writer, reader, query(token, "", """
                    CREATE GRAPH 企业 {
                      (:公司 {名称 STRING NOT NULL, 备注 STRING, 注册资本 DOUBLE}),
                      (:公司)-[:持股 {比例 DOUBLE}]->(:公司)
                    } ID STRING(64)""")));
            JsonNode described = call(writer, reader, query(token, "企业", "DESCRIBE NODE TYPE 公司"));
            ok(described);
            Map<String, Boolean> nullable = new HashMap<>();
            for (JsonNode row : described.path("rows")) nullable.put(row.get(0).asText(), row.get(2).asBoolean());
            assertEquals(Map.of("名称", false, "备注", true, "注册资本", true), nullable, "默认可空，NOT NULL 必填");

            JsonNode missing = call(writer, reader, query(token, "企业", "INSERT (:公司 {id: 'x'})"));
            assertEquals("TYPE_MISMATCH", missing.path("code").asText(), missing.toString());

            JsonNode inserted = call(writer, reader, query(token, "企业",
                    "INSERT (a:公司 {id: 'a', 名称: '甲', 备注: 'n'})-[e:持股 {id: 'e1', 比例: 0.6}]->(b:公司 {id: 'b', 名称: '乙'}) RETURN a.名称 AS 甲方, e.比例 AS 比例"));
            ok(inserted);
            assertEquals("甲", inserted.path("rows").get(0).get(0).asText(), inserted.toString());
            assertEquals(0.6, inserted.path("rows").get(0).get(1).asDouble(), 1e-9);

            String previousView = System.setProperty("cengyan.transaction_read_views", "true");
            try {
                var request = query(token, "", "").put("op", "ops.metrics");
                var before = call(writer, reader, request).path("transactionReadPaths");
                var result = call(writer, reader, query(token, "企业", "MATCH (n:公司) RETURN n.名称"));
                ok(result);
                assertEquals(2, result.path("rows").size());
                var after = call(writer, reader, request).path("transactionReadPaths");
                assertEquals(before.path("pinnedViews").asLong() + 1, after.path("pinnedViews").asLong());
                assertTrue(after.path("pinnedDecisionReads").asLong() > before.path("pinnedDecisionReads").asLong());
                assertEquals(before.path("fullViewScanPages").asLong(), after.path("fullViewScanPages").asLong());
            } finally {
                if (previousView == null) System.clearProperty("cengyan.transaction_read_views");
                else System.setProperty("cengyan.transaction_read_views", previousView);
            }

            var walkMetrics = query(token, "", "").put("op", "ops.metrics");
            var beforeWalk = call(writer, reader, walkMetrics).path("transactionReadPaths");
            var walkCount = call(writer, reader, query(token, "企业", """
                    MATCH p = (a {id:'a'})-[e:持股]->{1,5}(b:公司) RETURN count(p) AS total"""));
            ok(walkCount);
            assertEquals(JSON.readTree("[[1]]"), walkCount.path("rows"));
            var limited = call(writer, reader, query(token, "企业", "MATCH (n:公司 {id:'missing'}) RETURN n LIMIT 1"));
            ok(limited);
            assertTrue(limited.path("rows").isEmpty());
            var pathRows = call(writer, reader, query(token, "企业", "MATCH p = (a {id:'a'})-[:持股]-{1,2}(b {id:'b'}) RETURN p LIMIT 10"));
            ok(pathRows);
            assertEquals(1, pathRows.path("rows").size());
            var afterWalk = call(writer, reader, walkMetrics).path("transactionReadPaths");
            assertEquals(beforeWalk.path("scopedWalkCounts").asLong() + 1, afterWalk.path("scopedWalkCounts").asLong());
            assertEquals(beforeWalk.path("scopedPaths").asLong() + 1, afterWalk.path("scopedPaths").asLong());
            assertEquals(beforeWalk.path("fullViewScanPages").asLong(), afterWalk.path("fullViewScanPages").asLong());

            JsonNode shareholders = call(writer, reader, query(token, "企业", """
                    MATCH p = (s:公司)-[:持股]->{1,7}(t:公司) WHERE id(s) = 'a'
                    LET w = REDUCE(acc = 1.0, rel IN relationships(p) | acc * coalesce(CAST(rel.比例 AS DOUBLE), 0.0))
                    RETURN id(t) AS shareholder, sum(w) AS share GROUP BY shareholder FILTER share > 0.5
                    NEXT RETURN COUNT(*) AS total"""));
            ok(shareholders);
            assertEquals(JSON.readTree("[[1]]"), shareholders.path("rows"), shareholders.toString());

            String prune = """
                    MATCH p = TRAIL (s:公司)-[e:持股]->{0,7}(t:公司)
                    WHERE id(s) = 'a' AND e[0].比例 > 0.5 AND (e[1] IS NULL OR e[1].比例 > 0.8)
                    LET w = REDUCE(acc = 1.0, rel IN relationships(p) | acc * rel.比例)
                    RETURN id(t) AS shareholder, sum(w) AS share GROUP BY shareholder FILTER share >= 0.5
                    """;
            JsonNode matched = call(writer, reader, query(token, "企业", prune));
            ok(matched);
            assertEquals(JSON.readTree("[[\"b\", 0.6]]"), matched.path("rows"));
            JsonNode pruned = call(writer, reader, query(token, "企业", prune.replace("e[0].比例 > 0.5", "e[0].比例 > 0.6")));
            ok(pruned);
            assertTrue(pruned.path("rows").isEmpty(), pruned.toString());

            var trailMetrics = query(token, "", "").put("op", "ops.metrics");
            var beforeTrail = call(writer, reader, trailMetrics).path("transactionReadPaths");
            String localTrail = """
                    MATCH p = TRAIL (start:公司)<-[e:持股]-{0,7}(shareholder:公司)
                    WHERE id(start) = 'b' AND e[0].比例 > 0.1 AND (e[1] IS NULL OR e[1].比例 > 0.2)
                    LET path_conprop = REDUCE(acc = 1, rel IN relationships(p) | acc * rel.比例)
                    RETURN properties(start) AS start_node, properties(shareholder) AS end_node,
                    collect_list(nodes(p)) AS node_list, collect_list(relationships(p)) AS path_list,
                    sum(path_conprop) AS total_conprop GROUP BY start_node, end_node FILTER total_conprop >= 0.5 SKIP 0 LIMIT 10
                    """;
            var trailResult = call(writer, reader, query(token, "企业", localTrail));
            ok(trailResult);
            assertEquals(1, trailResult.path("rows").size());
            assertEquals(0.6, trailResult.path("rows").get(0).get(4).asDouble(), 1e-9);
            String trailCount = localTrail.replace("{0,7}", "{1,1}").replace(" SKIP 0 LIMIT 10", "") + "NEXT RETURN count(*)";
            var countedTrail = call(writer, reader, query(token, "企业", trailCount));
            ok(countedTrail);
            assertEquals(JSON.readTree("[[1]]"), countedTrail.path("rows"));
            var afterTrail = call(writer, reader, trailMetrics).path("transactionReadPaths");
            assertEquals(beforeTrail.path("scopedTrails").asLong() + 2, afterTrail.path("scopedTrails").asLong());
            assertEquals(beforeTrail.path("fullViewScanPages").asLong(), afterTrail.path("fullViewScanPages").asLong());

            ObjectNode update = query(token, "企业", "MATCH (a:公司 {id: 'a'}) SET a.注册资本 = 100.0 REMOVE a.备注 RETURN a.注册资本 AS 资本, a.备注 AS 备注");
            JsonNode updated = call(writer, reader, update);
            ok(updated);
            assertEquals(100.0, updated.path("rows").get(0).get(0).asDouble(), 1e-9, updated.toString());
            assertTrue(updated.path("rows").get(0).get(1).isNull(), updated.toString());
            // 同一个 requestId 重试：不重做写入，返回第一次的结果。
            JsonNode retried = call(writer, reader, update);
            ok(retried);
            assertEquals(updated.path("rows"), retried.path("rows"), retried.toString());

            JsonNode read = call(writer, reader, query(token, "企业", "MATCH (a:公司 {id: 'a'}) RETURN a.备注 IS NULL AS 删掉了, a.注册资本 AS 资本"));
            ok(read);
            assertTrue(read.path("rows").get(0).get(0).asBoolean(), read.toString());

            // USE 前缀：请求本身不带图，也能查。
            JsonNode used = call(writer, reader, query(token, "", "USE 企业 MATCH (a:公司)-[:持股]->(b) RETURN b.名称"));
            ok(used);
            assertEquals("乙", used.path("rows").get(0).get(0).asText(), used.toString());

            JsonNode exists = call(writer, reader, query(token, "企业",
                    "MATCH (n:公司) WHERE NOT EXISTS { (n)-[:持股]->() } RETURN n.名称 -- 注释"));
            ok(exists);
            assertEquals("乙", exists.path("rows").get(0).get(0).asText(), exists.toString());

            var metrics = query(token, "", "").put("op", "ops.metrics");
            var before = call(writer, reader, metrics).path("transactionReadPaths");
            assertTrue(before.isObject());
            ok(call(writer, reader, query(token, "企业", "INSERT (a {id:'b'})-[:持股 {id:'scoped', 比例:0.25}]->(b {id:'a'})")));
            String scopedRead = "MATCH (a:公司 {id:'b'})-[e:持股]->(b) RETURN e, b.id AS dst";
            String scopedEdge = "MATCH (a:公司 {id:'b'})-[e:持股 {id:'scoped'}]->(b) ";
            var insertedEdge = call(writer, reader, query(token, "企业", scopedRead));
            ok(insertedEdge);
            assertEquals(0.25, insertedEdge.path("rows").get(0).get(0).path("properties").path("比例").asDouble());
            ok(call(writer, reader, query(token, "企业", scopedEdge + "SET e.比例 = 0.5")));
            var updatedEdge = call(writer, reader, query(token, "企业", scopedRead));
            ok(updatedEdge);
            assertEquals(0.5, updatedEdge.path("rows").get(0).get(0).path("properties").path("比例").asDouble());
            ok(call(writer, reader, query(token, "企业", scopedEdge + "DELETE e")));
            var deletedEdge = call(writer, reader, query(token, "企业", scopedRead));
            ok(deletedEdge);
            assertTrue(deletedEdge.path("rows").isEmpty());
            var after = call(writer, reader, metrics).path("transactionReadPaths");
            assertEquals(before.path("standaloneInserts").asLong() + 1, after.path("standaloneInserts").asLong());
            assertEquals(before.path("scopedMatches").asLong() + 5, after.path("scopedMatches").asLong());
            assertEquals(before.path("fullViewScanPages").asLong(), after.path("fullViewScanPages").asLong());

            ok(call(writer, reader, query(token, "企业", "INSERT (a {id:'b'})-[:持股 {id:'reverse'}]->(b {id:'a'})")));
            var endpoints = JSON.createObjectNode();
            endpoints.putArray("sources").add("a").add("b").add("missing");
            endpoints.putArray("targets").add("a").add("b");
            var bounded = query(token, "企业", "MATCH (a)-[e:持股]->(b) "
                    + "WHERE id(a) IN $sources AND b.id IN $targets RETURN e.id AS edge");
            bounded.set("params", endpoints);
            var both = call(writer, reader, bounded);
            ok(both);
            assertEquals(JSON.readTree("[[\"e1\"],[\"reverse\"]]"), both.path("rows"));
            ok(call(writer, reader, query(token, "企业", "MATCH (a {id:'b'})-[e:持股]->(b {id:'a'}) DELETE e")));
            var remaining = call(writer, reader, query(token, "企业",
                    "MATCH (a)-[e:持股]->(b) WHERE id(a) = 'a' RETURN b.id"));
            ok(remaining);
            assertEquals(JSON.readTree("[[\"b\"]]"), remaining.path("rows"));
            var afterEndpoints = call(writer, reader, metrics).path("transactionReadPaths");
            assertEquals(after.path("scopedMatches").asLong() + 3, afterEndpoints.path("scopedMatches").asLong());
            assertEquals(after.path("fullViewScanPages").asLong(), afterEndpoints.path("fullViewScanPages").asLong());

            ok(call(writer, reader, JSON.createObjectNode().put("op", "admin").put("command", "createUser").put("token", token)
                    .put("user", "reclaim_reader").put("password", "reader-test-123").put("role", "read")));
            var readerLogin = call(writer, reader, JSON.createObjectNode().put("op", "login").put("user", "reclaim_reader").put("password", "reader-test-123"));
            ok(readerLogin);
            var start = "CALL cengyan.txReclaim('企业', 0)";
            var denied = call(writer, reader, query(readerLogin.path("token").asText(), "", start));
            assertEquals("FORBIDDEN", denied.path("code").asText(), denied.toString());
            String oldFlag = System.setProperty("cengyan.indexed_transaction_maintenance", "true");
            try {
                JsonNode accepted = call(writer, reader, query(token, "", start));
                ok(accepted);
                assertEquals("QUEUED", accepted.path("rows").path(0).path(0).path("state").asText());
                String id = accepted.path("job").path("id").asText();
                assertFalse(id.isBlank());
                var status = call(writer, reader, query(token, "", "CALL cengyan.txReclaimStatus('" + id + "')"));
                ok(status);
                assertEquals(id, status.path("rows").path(0).path(0).path("id").asText());
            } finally {
                if (oldFlag == null) System.clearProperty("cengyan.indexed_transaction_maintenance");
                else System.setProperty("cengyan.indexed_transaction_maintenance", oldFlag);
            }

            JsonNode deleted = call(writer, reader, query(token, "企业", "MATCH (b:公司 {id: 'b'}) DETACH DELETE b FINISH"));
            ok(deleted);
            JsonNode left = call(writer, reader, query(token, "企业", "MATCH (n:公司) RETURN count(*) AS n"));
            ok(left);
            assertEquals(1, left.path("rows").get(0).get(0).asInt(), left.toString());
        }
    }

    private static InetSocketAddress address(int port) { return new InetSocketAddress("127.0.0.1", port); }
    private static ObjectNode query(String token, String graph, String gql) {
        return JSON.createObjectNode().put("op", "execute").put("token", token).put("graph", graph)
                .put("requestId", UUID.randomUUID().toString()).put("query", gql);
    }
    private static JsonNode call(BufferedWriter writer, BufferedReader reader, ObjectNode request) throws Exception {
        writer.write(request.toString()); writer.newLine(); writer.flush(); String line = reader.readLine(); assertNotNull(line); return JSON.readTree(line);
    }
    private static void ok(JsonNode response) { assertEquals("OK", response.path("code").asText(), response.toString()); }
}
