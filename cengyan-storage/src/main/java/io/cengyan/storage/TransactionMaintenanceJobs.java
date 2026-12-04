package io.cengyan.storage;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.google.protobuf.ByteString;
import io.cengyan.distributed.ClusterException;
import io.cengyan.distributed.ClusterMaintenance;
import io.cengyan.distributed.DistributedCatalog;
import io.cengyan.distributed.StorageGateway;
import io.cengyan.distributed.TransactionEngine;

import java.io.IOException;
import java.time.Duration;
import java.util.UUID;

/** Metadata stores just the latest job. Each checkpoint is fenced by the Metadata term. */
final class TransactionMaintenanceJobs {
    static final String START = "metadata.txMaintenance.start";
    static final String STATUS = "metadata.txMaintenance.status";
    static final String RECLAIM = "ops.txMaintenance.reclaim";
    private static final ByteString KEY = TransactionEngine.text("maintenance/transaction-reclaim");
    private static final long MAX_AGE_MS = Duration.ofMinutes(30).toMillis();
    private static final ObjectMapper JSON = new ObjectMapper();
    private final StorageGateway storage;
    private final DistributedCatalog catalog;

    TransactionMaintenanceJobs(StorageGateway storage) {
        this.storage = storage;
        catalog = new DistributedCatalog(storage);
    }

    record Pass(int visited, int reclaimed, int deferred, int failed, boolean moreCandidates) { }
    record Job(String id, String graph, long graphId, int firstPart, int nextPart, int endPart, String state,
               long createdAtMs, long updatedAtMs, long visited, long reclaimed, long deferred, long failed,
               int failedShards, boolean moreCandidates, String lastError) {
        boolean active() { return state.equals("QUEUED") || state.equals("RUNNING"); }

        Job next(Pass pass, String error, long now) {
            int next = nextPart + 1;
            int failures = failedShards + (error.isEmpty() ? 0 : 1);
            long deferredTotal = deferred + pass.deferred(), failedTotal = failed + pass.failed();
            boolean more = moreCandidates || pass.moreCandidates();
            boolean partial = failures > 0 || deferredTotal > 0 || failedTotal > 0 || more;
            String phase = next < endPart ? "RUNNING" : partial ? "PARTIAL" : "COMPLETED";
            return new Job(id, graph, graphId, firstPart, next, endPart, phase, createdAtMs, now, visited + pass.visited(),
                    reclaimed + pass.reclaimed(), deferredTotal, failedTotal, failures, more, error.isEmpty() ? lastError : error);
        }

        Job expire(long now) {
            return new Job(id, graph, graphId, firstPart, nextPart, endPart, "PARTIAL", createdAtMs, now,
                    visited, reclaimed, deferred, failed, failedShards, true, "JOB_TIMEOUT");
        }
    }

    ObjectNode start(JsonNode request, String requestId) throws IOException {
        if (ClusterMaintenance.read(storage) != null) throw ClusterMaintenance.rejected();
        String graphName = request.path("graph").asText();
        if (graphName.isBlank()) throw new ClusterException("INVALID_ARGUMENT", "回收任务需要指定图");
        var graph = catalog.graph(graphName);
        DistributedCatalog.requireWritable(graph);
        int first = 0, end = graph.getPartitions();
        if (request.has("part")) {
            JsonNode part = request.path("part");
            if (!part.isIntegralNumber() || !part.canConvertToInt() || part.intValue() < 0 || part.intValue() >= end) {
                throw new ClusterException("INVALID_ARGUMENT", "分片编号超出图的分片范围");
            }
            first = part.intValue();
            end = first + 1;
        }
        ByteString raw = storage.get(0, 0, KEY);
        Job active = decode(raw);
        long now = System.currentTimeMillis();
        String id = requestId.isEmpty() ? UUID.randomUUID().toString() : requestId;
        if (active != null && active.id().equals(id)) {
            if (active.graphId() == graph.getId() && active.firstPart() == first && active.endPart() == end) return result(active);
            throw new ClusterException("REQUEST_CONFLICT", "相同请求 ID 的事务回收范围不同");
        }
        if (active != null && active.active() && now - active.createdAtMs() < MAX_AGE_MS) {
            if (active.graphId() == graph.getId() && active.firstPart() == first && active.endPart() == end) return result(active);
            throw new ClusterException("BUSY", "已有事务回收任务运行：" + active.id());
        }
        Job job = new Job(id, graph.getName(), graph.getId(), first, first, end, "QUEUED", now, now,
                0, 0, 0, 0, 0, false, "");
        save(raw, job, true);
        return result(job);
    }

    ObjectNode status(JsonNode request) throws IOException {
        Job job = decode(storage.get(0, 0, KEY));
        String id = request.path("jobId").asText();
        if (!id.isEmpty() && (job == null || !job.id().equals(id))) {
            throw new ClusterException("JOB_NOT_FOUND", "未找到该事务回收任务");
        }
        return result(job);
    }

    void tick() throws IOException {
        ByteString raw = storage.get(0, 0, KEY);
        Job job = decode(raw);
        if (job == null || !job.active()) return;
        long now = System.currentTimeMillis();
        if (now - job.createdAtMs() >= MAX_AGE_MS) {
            save(raw, job.expire(now), false);
            return;
        }
        if (ClusterMaintenance.read(storage) != null) return;
        Pass pass;
        String error = "";
        try {
            var reply = storage.call(job.graphId(), job.nextPart(), RECLAIM, job.id(), ByteString.EMPTY, Duration.ofMinutes(2));
            pass = JSON.readValue(reply.getBody().toByteArray(), Pass.class);
        } catch (ClusterException ex) {
            if (ex.code().equals("RECLAIM_BUSY") || ex.code().equals("STALE_CONTROLLER")) return;
            pass = new Pass(0, 0, 0, 0, true);
            error = ex.code();
        }
        save(raw, job.next(pass, error, System.currentTimeMillis()), false);
    }

    private void save(ByteString old, Job job, boolean starting) throws IOException {
        String attempt = "maintenance.tx-job/" + job.id() + "/" + job.nextPart() + "/" + job.state();
        var change = StorageGateway.batch(attempt).addConditions(StorageGateway.condition(KEY, old))
                .addMutations(TransactionEngine.put(KEY, ByteString.copyFrom(JSON.writeValueAsBytes(job))));
        if (starting) change.addConditions(StorageGateway.condition(ClusterMaintenance.KEY, null));
        storage.write(0, 0, change.build());
    }

    private static Job decode(ByteString raw) throws IOException {
        return raw == null ? null : JSON.readValue(raw.toByteArray(), Job.class);
    }

    private static ObjectNode result(Job job) {
        var result = JSON.createObjectNode().put("code", "OK");
        if (job == null) return result.put("state", "IDLE");
        return result.set("job", JSON.valueToTree(job));
    }
}
