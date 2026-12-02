package io.cengyan.client;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.Test;

import java.io.BufferedReader;
import java.io.BufferedWriter;
import java.io.InputStreamReader;
import java.io.OutputStreamWriter;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

class ImportAuthenticationTest {
    private static final ObjectMapper JSON = new ObjectMapper();
    private static final String EXPIRED = "{\"code\":\"UNAUTHENTICATED\",\"message\":\"令牌无效或已过期，请重新登录\"}";

    @Test
    void renewsCredentialsAndReplaysTheSameImportRequestOnlyOnce() throws Exception {
        try (var executor = Executors.newSingleThreadExecutor();
             var listener = new ServerSocket(0, 1, InetAddress.getLoopbackAddress())) {
            var peer = executor.submit(() -> {
                try (var socket = listener.accept()) {
                    socket.setSoTimeout(5_000);
                    var reader = new BufferedReader(new InputStreamReader(socket.getInputStream(), StandardCharsets.UTF_8));
                    var writer = new BufferedWriter(new OutputStreamWriter(socket.getOutputStream(), StandardCharsets.UTF_8));
                    login(reader, writer, "first");
                    var original = (com.fasterxml.jackson.databind.node.ObjectNode) read(reader);
                    assertEquals("first", original.path("token").asText());
                    respond(writer, EXPIRED);
                    login(reader, writer, "second");
                    assertEquals(original.put("token", "second"), read(reader));
                    respond(writer, "{\"code\":\"OK\"}");

                    assertEquals("second", read(reader).path("token").asText());
                    respond(writer, EXPIRED);
                    login(reader, writer, "third");
                    assertEquals("third", read(reader).path("token").asText());
                    respond(writer, EXPIRED);
                    assertNull(reader.readLine());
                }
                return null;
            });

            var address = new InetSocketAddress(listener.getInetAddress(), listener.getLocalPort());
            try (var client = CengyanClient.LineClient.connect(List.of(address), "importer", "test-password")) {
                var chunk = JSON.createObjectNode().put("op", "importStage").put("sessionId", "session")
                        .put("part", 3).put("offset", 100).put("checksum", "checksum").put("data", "YWJj");
                assertEquals("OK", client.call(chunk, 1_000).path("code").asText());
                var heartbeat = JSON.createObjectNode().put("op", "importHeartbeat").put("sessionId", "session");
                var failure = assertThrows(IllegalStateException.class, () -> client.call(heartbeat, 1_000));
                assertEquals("UNAUTHENTICATED 令牌无效或已过期，请重新登录", failure.getMessage());
                assertFalse(CengyanClient.retryable(failure.getMessage()));
            }
            peer.get(5, TimeUnit.SECONDS);
        }
    }

    private static void login(BufferedReader reader, BufferedWriter writer, String token) throws Exception {
        JsonNode request = read(reader);
        assertEquals("login", request.path("op").asText());
        assertEquals("importer", request.path("user").asText());
        assertEquals("test-password", request.path("password").asText());
        assertFalse(request.has("token"));
        respond(writer, JSON.createObjectNode().put("code", "OK").put("token", token).toString());
    }

    private static JsonNode read(BufferedReader reader) throws Exception {
        return JSON.readTree(reader.readLine());
    }

    private static void respond(BufferedWriter writer, String response) throws Exception {
        writer.write(response);
        writer.write('\n');
        writer.flush();
    }
}
