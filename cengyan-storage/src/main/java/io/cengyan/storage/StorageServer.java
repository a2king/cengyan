package io.cengyan.storage;

import com.google.protobuf.ByteString;
import io.cengyan.protocol.proto.ClusterProtocol.*;
import io.cengyan.raft.GroupIds;
import io.cengyan.raft.RaftNode;
import io.cengyan.raft.RocksStateMachine;
import io.cengyan.rpc.RpcServer;
import io.cengyan.distributed.HostMetrics;
import io.cengyan.distributed.StorageGateway;
import io.cengyan.distributed.TransactionEngine;
import io.cengyan.distributed.ClusterException;
import io.cengyan.distributed.TokenAuthority;
import io.cengyan.distributed.DistributedGraph;
import io.cengyan.distributed.ReplicaController;
import io.cengyan.distributed.SchemaLeases;
import io.cengyan.distributed.SchemaController;
import org.apache.ratis.protocol.*;
import org.apache.ratis.server.DivisionInfo;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.lang.management.ManagementFactory;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

/**
 * 独立 Storage 进程入口。Compute 通过业务 RPC 使用本入口提供的分片、事务、Schema 和拓扑能力。
 * 业务 RPC 只提交本节点 Ratis Division，不能悄悄跨节点转发并隐藏 NOT_LEADER。
 */
public final class StorageServer implements AutoCloseable {
    private static final String BIND_HOST = "0.0.0.0";
    private static final org.slf4j.Logger log = org.slf4j.LoggerFactory.getLogger(StorageServer.class);
    private long nextRaftFailureLog = System.nanoTime();
    private long suppressedRaftFailures;

    private synchronized void logRaftFailure(String method, RequestContext context,
                                             org.apache.ratis.server.RaftServer.Division division, Throwable error) {
        long now = System.nanoTime();
        if (now - nextRaftFailureLog < 0) {
            suppressedRaftFailures++;
            return;
        }
        log.warn("Raft 请求失败 node={} method={} graph={} part={} requestId={} commitIndex={} appliedIndex={} suppressed={} cause={}",
                config.nodeId(), method, context.getGraphId(), context.getPartId(), context.getRequestId(),
                division.getRaftLog().getLastCommittedIndex(), division.getInfo().getLastAppliedIndex(),
                suppressedRaftFailures, error == null ? "未确认" : error.toString());
        suppressedRaftFailures = 0;
        nextRaftFailureLog = now + TimeUnit.SECONDS.toNanos(1);
    }
    private final StorageConfig config;
    private final RaftNode node;
    private final RpcServer rpc;
    private final ThreadPoolExecutor admission;
    private final ClientId clientId = ClientId.randomId();
    private final AtomicLong calls = new AtomicLong();
    private final AtomicBoolean closed = new AtomicBoolean();
    private final StorageGateway gateway;
    private final TransactionEngine transactions;
    private final RaftMaintenance maintenanceGate;
    /** 历史版本压缩：保留期来自 version_retention_ms，决定分片库里旧版本占用。 */
    private final io.cengyan.distributed.VersionMaintenance versions;
    private final long versionReadProtectionMs;
    private final long reclaimIntervalMs, reclaimBudgetMs;
    private final int reclaimBatchSize;
    private final TransactionMaintenanceJobs transactionJobs;
    private final Semaphore reclaimPermit = new Semaphore(1);
    private final ScheduledExecutorService reclaim = Executors.newScheduledThreadPool(2, r -> {
        Thread t = new Thread(r, "storage-transaction-reclaim"); t.setDaemon(true); return t;
    });
    private final ThreadPoolExecutor writers;
    private final ThreadPoolExecutor writeParticipants;
    private final ThreadPoolExecutor dataRequests;
    private final ThreadPoolExecutor replicaRequests;
    /** Metadata 的读写只是把请求交给 Raft，很快返回。单独一个池，不排在导入、监控这类慢请求后面。 */
    private final ThreadPoolExecutor metadataRequests;
    /** 导入分块、归并和会话请求。归并会跑很久，不能占用 Metadata 或业务读写的线程。 */
    private final ThreadPoolExecutor importRequests;
    /** 分片列表、数据目录大小这类要扫目录的运维请求。 */
    private final ThreadPoolExecutor opsRequests;
    /** 机器指标。只读计数器，单独一个线程，不排在扫目录的请求后面。 */
    private final ThreadPoolExecutor metricsRequests;
    private final TokenAuthority authority;
    private final ReplicaController replicaController;
    private DroppedGraphCleanup dropCleanup;
    private final Object topologyController = new Object();
    private final java.util.concurrent.ConcurrentMap<RaftGroupId, Object> configurationLocks = new java.util.concurrent.ConcurrentHashMap<>();
    private final java.util.concurrent.ConcurrentMap<RaftGroupId, Reconfiguration> reconfigurations = new java.util.concurrent.ConcurrentHashMap<>();
    private final ReplicaBootstrap replicaBootstrap;
    /** 成员变更在后台等待 Ratis 追平新成员；控制器限制了同时进行的分片数。 */
    private final ExecutorService reconfigurers = Executors.newCachedThreadPool(r -> {
        Thread t = new Thread(r, "storage-reconfigure"); t.setDaemon(true); return t;
    });
    private long lastIdempotencyCleanup;
    private final ThreadPoolExecutor coordinators;
    /** 事务恢复单独跑，不占用协调线程。调度线程只负责按间隔派发。 */
    private final ThreadPoolExecutor recoveryWorkers;
    private final ScheduledExecutorService recovery = Executors.newSingleThreadScheduledExecutor(r -> {
        Thread t = new Thread(r, "storage-transaction-recovery"); t.setDaemon(true); return t;
    });
    private final ScheduledExecutorService topologyRecovery = Executors.newSingleThreadScheduledExecutor(r -> {
        Thread t = new Thread(r, "storage-topology-recovery"); t.setDaemon(true); return t;
    });
    /** 拓扑/Schema/副本恢复不能占用 RPC 协调线程。 */
    private final ExecutorService topologyWorkers = Executors.newSingleThreadExecutor(r -> {
        Thread t = new Thread(r, "storage-topology-worker"); t.setDaemon(true); return t;
    });
    private final AtomicBoolean topologyRunning = new AtomicBoolean();
    /** 有副本任务时每 2 秒推进一次；每个分片要经过加入、提升、切路由几步，跟着 10 秒一轮的拓扑循环太慢。 */
    private static final long REPLICA_INTERVAL_MS = 2000;
    private volatile boolean replicaBusy;
    /** Every Storage flushes its local database before a planned restart. */
    private final ScheduledExecutorService maintenance = Executors.newSingleThreadScheduledExecutor(r -> {
        Thread t = new Thread(r, "storage-maintenance"); t.setDaemon(true); return t;
    });
    /** A new node retries metadata.join until it succeeds; the first attempt can fail transiently. */
    private final ScheduledExecutorService joining = Executors.newSingleThreadScheduledExecutor(r -> {
        Thread t = new Thread(r, "storage-join"); t.setDaemon(true); return t;
    });
    private final HostMetrics hostMetrics = new HostMetrics();
    private final String invocation;
    private volatile PreparedRestart preparedRestart;
    private record PreparedRestart(String maintenanceId, long deadline,
            java.util.Map<RaftGroupId, org.apache.ratis.server.protocol.TermIndex> applied) { }

    public StorageServer(StorageConfig config) throws IOException, InterruptedException {
        this(config, "", "");
    }

    private StorageServer(StorageConfig config, String invocation, String previousCleanInvocation)
            throws IOException, InterruptedException {
        this.config = config;
        this.invocation = invocation;
        reclaimIntervalMs = config.transactionReclaimIntervalMs();
        reclaimBudgetMs = config.transactionReclaimBudgetMs();
        reclaimBatchSize = config.transactionReclaimBatchSize();
        StorageGateway.setIdempotencyWindowMs(config.idempotencyWindowMs());
        // 不转换或删除旧单机数据。
        if (Files.exists(config.directory().resolve("_system")) || Files.exists(config.directory().resolve("CURRENT"))) {
            throw new IOException("拒绝使用旧单机数据库目录，请配置独立的新 Storage data_dir");
        }
        if (config.rebuildData()) throw new IOException("rebuild 数据模式已移除。请改为 data_storage_mode=raft，清空数据目录后重新建图导入");
        node = new RaftNode(config.clusterId(), config.nodeId(), config.raftAddress().getHostString(), config.raftAddress().getPort(),
                config.directory(), config.metadataGroup(), config.raftSettings(), false, BIND_HOST, previousCleanInvocation);
        gateway = new StorageGateway(config.clusterId(), config.metadataMembers().stream()
                .map(peer -> StorageConfig.endpoint(peer.getClientAddress())).toList());
        gateway.limit(config.rpcMaxPayload(), config.rpcMaxInflight());
        transactionJobs = new TransactionMaintenanceJobs(gateway);
        dropCleanup = new DroppedGraphCleanup(config, node, gateway, closed);
        maintenanceGate = new RaftMaintenance(config, gateway, node);
        replicaBootstrap = new ReplicaBootstrap(config, gateway, node, reconfigurers);
        versionReadProtectionMs = config.readProtectionMs();
        versions = new io.cengyan.distributed.VersionMaintenance(gateway, config.versionRetentionMs(), versionReadProtectionMs);
        writers = writePool(config.writeThreads(), "storage-writer");
        writeParticipants = writePool(config.writeThreads(), "storage-write-participant");
        dataRequests = writePool(config.writeThreads(), "storage-data-request");
        replicaRequests = writePool(config.writeThreads(), "storage-replica-request");
        metadataRequests = writePool(Math.max(8, config.admissionThreads()), "storage-metadata-request");
        importRequests = writePool(Math.max(4, Runtime.getRuntime().availableProcessors()), "storage-import-request");
        opsRequests = writePool(2, "storage-ops-request");
        metricsRequests = writePool(1, "storage-metrics-request");
        transactions = new TransactionEngine(gateway, writeParticipants);
        authority = new TokenAuthority(gateway);
        replicaController = new ReplicaController(gateway);
        admission = new ThreadPoolExecutor(config.admissionThreads(), config.admissionThreads(), 0, TimeUnit.MILLISECONDS,
                new ArrayBlockingQueue<>(config.admissionQueue()), runnable -> {
                    Thread thread = new Thread(runnable, "storage-rpc-admission");
                    thread.setDaemon(true);
                    return thread;
                }, new ThreadPoolExecutor.AbortPolicy());
        coordinators = new ThreadPoolExecutor(config.coordinatorThreads(), config.coordinatorThreads(), 0, TimeUnit.MILLISECONDS,
                new ArrayBlockingQueue<>(256), runnable -> {
                    Thread thread = new Thread(runnable, "storage-coordinator"); thread.setDaemon(true); return thread;
                }, new ThreadPoolExecutor.AbortPolicy());
        recoveryWorkers = writePool(config.transactionRecoveryThreads(), "storage-transaction-recovery");
        try {
            rpc = new RpcServer(new java.net.InetSocketAddress(BIND_HOST, config.rpcAddress().getPort()), config.clusterId(), config.rpcMaxPayload(), config.rpcMaxInflight(), new RpcServer.StreamingService() {
                @Override public CompletionStage<RpcResponse> handle(RpcRequest request) { return StorageServer.this.handle(request); }
                @Override public CompletionStage<RpcServer.StreamSource> open(RpcRequest request) {
                    if (!request.getMethod().equals("scan.stream")) return CompletableFuture.failedFuture(new IllegalArgumentException("未知分片流方法"));
                    return CompletableFuture.completedFuture(new RpcServer.StreamSource() {
                        private ReadKey scan;
                        private volatile boolean stopped;
                        private volatile SchemaLease lease = request.getContext().hasSchemaLease() ? request.getContext().getSchemaLease() : null;
                        @Override public void updateLease(SchemaLease renewed) {
                            SchemaLease previous = lease;
                            if (previous == null || !previous.getLeaseId().equals(renewed.getLeaseId()) || !previous.getRequestId().equals(renewed.getRequestId())
                                    || previous.getGraphId() != renewed.getGraphId() || previous.getSchemaVersion() != renewed.getSchemaVersion()
                                    || previous.getHardDeadlineMs() != renewed.getHardDeadlineMs()) throw new IllegalArgumentException("流续租身份不一致");
                            if (renewed.getExpiresAtMs() > previous.getExpiresAtMs()) lease = renewed;
                        }
                        {
                            try { scan = ReadKey.parseFrom(request.getBody()).toBuilder().setScan(true).setLimit(256).build(); }
                            catch (Exception ex) { throw new IllegalArgumentException("扫描请求无效", ex); }
                        }
                        @Override public CompletionStage<RpcServer.Chunk> next(int maxBytes) {
                            if (stopped) return CompletableFuture.failedFuture(new IllegalStateException("流已取消"));
                            var pageBuilder = request.toBuilder().setMethod("kv.read")
                                    .setBody(scan.toBuilder().setMaxBytes(maxBytes - 64).build().toByteString());
                            if (lease != null) pageBuilder.setContext(request.getContext().toBuilder().setSchemaLease(lease));
                            var pageRequest = pageBuilder.build();
                            return StorageServer.this.handle(pageRequest).thenApply(response -> {
                                if (!response.getCode().equals("OK")) throw new ClusterException(response.getCode(), response.getMessage());
                                try {
                                    ScanPage page = ScanPage.parseFrom(response.getBody());
                                    scan = scan.toBuilder().setAfterKey(page.getLastKey()).setCursorId(page.getCursorId()).build();
                                    if (stopped) {
                                        close();
                                        throw new ClusterException("QUERY_CANCELED", "分片流在返回批次前已取消");
                                    }
                                    return new RpcServer.Chunk(response.getBody(), !page.getMore());
                                } catch (com.google.protobuf.InvalidProtocolBufferException ex) { throw new IllegalStateException(ex); }
                            });
                        }
                        @Override public void close() {
                            stopped = true;
                            if (!scan.getCursorId().isEmpty()) {
                                StorageServer.this.handle(request.toBuilder().setMethod("kv.read")
                                        .setBody(scan.toBuilder().setCloseCursor(true).build().toByteString()).build());
                            }
                        }
                    });
                }
            });
        } catch (RuntimeException | InterruptedException ex) {
            admission.shutdownNow();
            node.close();
            gateway.close();
            recovery.shutdownNow();
            recoveryWorkers.shutdownNow();
            reclaim.shutdownNow();
            topologyWorkers.shutdownNow();
            coordinators.shutdownNow();
            writers.shutdownNow();
            writeParticipants.shutdownNow();
            dataRequests.shutdownNow();
            replicaRequests.shutdownNow();
            metadataRequests.shutdownNow();
            importRequests.shutdownNow();
            opsRequests.shutdownNow();
            metricsRequests.shutdownNow();
            maintenance.shutdownNow();
            joining.shutdownNow();
            if (dropCleanup != null) dropCleanup.close();
            throw ex;
        }
        recovery.scheduleWithFixedDelay(this::recoverTransactions, 2000, config.transactionRecoveryIntervalMs(), TimeUnit.MILLISECONDS);
        reclaim.scheduleWithFixedDelay(this::reclaimTransactions, 2000, reclaimIntervalMs, TimeUnit.MILLISECONDS);
        reclaim.scheduleWithFixedDelay(this::advanceTransactionJob, 1000, 1000, TimeUnit.MILLISECONDS);
        maintenance.scheduleWithFixedDelay(() -> {
            try { maintenanceGate.tick(); }
            catch (Exception ex) { org.slf4j.LoggerFactory.getLogger(StorageServer.class).debug("维护标记等待重试：{}", ex.toString()); }
        }, 1000, 1000, TimeUnit.MILLISECONDS);
        maintenance.scheduleWithFixedDelay(this::expireImports, 1, 1, TimeUnit.MINUTES);
        maintenance.scheduleWithFixedDelay(this::purgeSnapshotTemps, 1, 1, TimeUnit.MINUTES);
        coordinators.execute(() -> {
            try {
                Node local = localDescriptor();
                gateway.write(0, 0, StorageGateway.batch("node.descriptor/" + config.nodeId() + "/" + java.util.UUID.randomUUID())
                        .addMutations(TransactionEngine.put(TransactionEngine.text("nodes/descriptor/" + config.nodeId()), local.toByteString())).build());
            } catch (Exception ex) { org.slf4j.LoggerFactory.getLogger(StorageServer.class).warn("节点信息注册暂未成功：{}", ex.toString()); }
        });
        long topologyInterval = Math.max(2000, config.backgroundIntervalMs());
        topologyRecovery.scheduleWithFixedDelay(() -> {
            if (closed.get()) return;
            if (!topologyRunning.compareAndSet(false, true)) return;
            try { topologyWorkers.execute(this::recoverTopology); }
            catch (RejectedExecutionException ex) { topologyRunning.set(false); }
        }, topologyInterval, topologyInterval, TimeUnit.MILLISECONDS);
        topologyRecovery.scheduleWithFixedDelay(() -> {
            if (closed.get() || !replicaBusy || topologyInterval <= REPLICA_INTERVAL_MS) return;
            if (!topologyRunning.compareAndSet(false, true)) return;
            try { topologyWorkers.execute(this::advanceReplicas); }
            catch (RejectedExecutionException ex) { topologyRunning.set(false); }
        }, REPLICA_INTERVAL_MS, REPLICA_INTERVAL_MS, TimeUnit.MILLISECONDS);
        if (config.metadataMembers().stream().noneMatch(peer -> peer.getId().toString().equals(config.nodeId()))) {
            ScheduledFuture<?>[] retry = new ScheduledFuture<?>[1];
            long interval = Math.max(2000, config.backgroundIntervalMs());
            retry[0] = joining.scheduleWithFixedDelay(() -> {
                if (closed.get()) { retry[0].cancel(false); return; }
                try {
                    gateway.call(0, 0, "metadata.join", "join/" + config.nodeId(), localDescriptor().toByteString(), java.time.Duration.ofMinutes(2));
                    org.slf4j.LoggerFactory.getLogger(StorageServer.class).info("已加入 Metadata 成员");
                    retry[0].cancel(false);
                } catch (Exception ex) {
                    org.slf4j.LoggerFactory.getLogger(StorageServer.class).warn("Metadata 加入失败，{} 毫秒后重试：{}", interval, ex.toString());
                }
            }, 0, interval, TimeUnit.MILLISECONDS);
        }
        dropCleanup.start();
        hostMetrics.watch(config.directory());
    }

    private void recoverTopology() {
        try {
            var metadata = node.server().getDivision(GroupIds.metadata(config.clusterId()));
            if (metadata.getInfo().isLeaderReady()) {
                long epoch = metadata.getInfo().getCurrentTerm();
                try (var guard = StorageGateway.controller(epoch, () -> metadata.getInfo().isLeaderReady() && metadata.getInfo().getCurrentTerm() == epoch)) {
                    synchronized (topologyController) {
                        // 各步互不依赖：一步失败（例如某个索引分片暂时不可达）不能让后面的副本修复跳过。
                        topologyStep("副本任务推进", replicaController::tick);
                        topologyStep("Schema 迁移恢复", () -> new SchemaController(gateway).recover());
                        topologyStep("索引任务恢复", () -> new DistributedGraph(gateway).recoverIndexes());
                        topologyStep("副本修复", () -> replicaController.reconcile(config.recoveryTimeoutMs()));
                        topologyStep("副本任务状态", () -> replicaBusy = replicaController.busy());
                    }
                }
            }
        } catch (Exception ex) {
            if (!closed.get()) org.slf4j.LoggerFactory.getLogger(StorageServer.class).warn("后台拓扑任务等待恢复：{}", ex.toString());
        } finally { topologyRunning.set(false); }
    }

    /** 两轮拓扑循环之间只推进副本任务。和完整一轮共用 topologyRunning，不会并发。 */
    private void advanceReplicas() {
        try {
            var metadata = node.server().getDivision(GroupIds.metadata(config.clusterId()));
            if (!metadata.getInfo().isLeaderReady()) { replicaBusy = false; return; }
            long epoch = metadata.getInfo().getCurrentTerm();
            try (var guard = StorageGateway.controller(epoch, () -> metadata.getInfo().isLeaderReady() && metadata.getInfo().getCurrentTerm() == epoch)) {
                synchronized (topologyController) {
                    topologyStep("副本任务推进", replicaController::tick);
                    replicaBusy = replicaController.busy();
                }
            }
        } catch (Exception ex) {
            if (!closed.get()) org.slf4j.LoggerFactory.getLogger(StorageServer.class).warn("副本任务推进等待恢复：{}", ex.toString());
        } finally { topologyRunning.set(false); }
    }

    /** 控制面任期变化时整轮停止；其他失败只记日志，下一轮重试。 */
    private void topologyStep(String name, Runnable step) {
        try { step.run(); }
        catch (ClusterException ex) {
            if (ex.code().equals("STALE_CONTROLLER")) throw ex;
            if (!closed.get()) org.slf4j.LoggerFactory.getLogger(StorageServer.class).warn("后台拓扑任务[{}]等待恢复：{}", name, ex.toString());
        } catch (RuntimeException ex) {
            if (!closed.get()) org.slf4j.LoggerFactory.getLogger(StorageServer.class).warn("后台拓扑任务[{}]等待恢复：{}", name, ex.toString());
        }
    }

    /** 测试暂停定时清理，改由 {@link #cleanupDroppedGraphs()} 触发。 */
    void pauseDroppedGraphCleanup() { dropCleanup.pause(); }

    void cleanupDroppedGraphs() { dropCleanup.runOnce(); }

    /** 测试立即跑一轮拓扑恢复，不必等定时任务。 */
    void recoverTopologyNow() { recoverTopology(); }

    private CompletionStage<RpcResponse> handle(RpcRequest request) {
        if (request.getMethod().equals("ping")) return CompletableFuture.completedFuture(response("OK", "", ByteString.EMPTY));
        if (request.getMethod().equals("maintenance.boot")) return CompletableFuture.completedFuture(response("OK", "", ByteString.copyFromUtf8(maintenanceGate.bootId())));
        if (request.getMethod().equals("maintenance.untrusted")) return CompletableFuture.completedFuture(
                response("OK", "", ByteString.copyFromUtf8(Long.toString(node.untrustedReplicaCount()))));
        if (request.getMethod().equals("maintenance.flush") || request.getMethod().equals("import.finish")) {
            CompletableFuture<RpcResponse> pending = new CompletableFuture<>();
            String method = request.getMethod();
            com.google.protobuf.ByteString body = request.getBody();
            (method.equals("import.finish") ? importRequests : maintenance).execute(() -> {
                try {
                    if (method.equals("maintenance.flush")) {
                        String maintenanceId = body.toStringUtf8();
                        if (maintenanceId.isEmpty()) {
                            for (var machine : node.importMachines()) machine.flushForRestart();
                        } else {
                            preparedRestart = null;
                            requireMaintenance(maintenanceId);
                            awaitWriteDrain();
                            var applied = node.flushForPlannedRestart();
                            requireMaintenance(maintenanceId);
                            preparedRestart = new PreparedRestart(maintenanceId,
                                    System.nanoTime() + TimeUnit.MINUTES.toNanos(5), applied);
                            pending.complete(response("OK", "", ByteString.copyFromUtf8("planned-restart")));
                            return;
                        }
                    } else {
                        var beat = io.cengyan.protocol.proto.ClusterProtocol.ImportHeartbeat.parseFrom(body);
                        for (io.cengyan.raft.RocksStateMachine machine : node.importMachines()) machine.finishImport(beat.getSessionId(), beat.getAbort());
                    }
                    pending.complete(response("OK", "", com.google.protobuf.ByteString.EMPTY));
                } catch (ClusterException ex) {
                    pending.complete(response(ex.code(), ex.getMessage(), ByteString.EMPTY));
                } catch (Exception ex) {
                    pending.complete(response("FAILED", ex.getMessage() == null ? "存储维护操作失败" : ex.getMessage(), com.google.protobuf.ByteString.EMPTY));
                }
            });
            return pending;
        }
        SchemaLease lease = request.getContext().hasSchemaLease() ? request.getContext().getSchemaLease() : null;
        if (lease != null) request = request.toBuilder().setContext(request.getContext().toBuilder().clearSchemaLease()).build();
        final RpcRequest inbound = request;
        final SchemaLease checkedLease = lease;
        CompletableFuture<RpcResponse> result = new CompletableFuture<>();
        long timeout = inbound.getContext().getRemainingTimeoutMs();
        if (timeout < 1 || timeout > TimeUnit.HOURS.toMillis(24)) {
            return CompletableFuture.completedFuture(response("INVALID_ARGUMENT", "必须提供不超过 24 小时的 RPC 截止时间", ByteString.EMPTY));
        }
        long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(timeout);
        try {
            pool(inbound).execute(() -> {
                if (result.isCancelled()) return;
                if (checkedLease != null) {
                    try {
                        if (checkedLease.getGraphId() != inbound.getContext().getGraphId()
                                || checkedLease.getSchemaVersion() != inbound.getContext().getSchemaVersion()
                                || !checkedLease.getLeaseId().equals(inbound.getContext().getLeaseId())) {
                            throw new ClusterException("SCHEMA_VERSION_MISMATCH", "分片请求的租约身份不一致");
                        }
                        new SchemaLeases(gateway).validate(checkedLease, checkedLease.getGraphId(), checkedLease.getSchemaVersion());
                    } catch (ClusterException ex) { result.complete(response(ex.code(), ex.getMessage(), ByteString.EMPTY)); return; }
                    catch (Exception ex) { result.complete(response("FAILED", "租约校验失败", ByteString.EMPTY)); return; }
                }
                if (System.nanoTime() - deadline >= 0) {
                    result.complete(response("QUEUE_TIMEOUT", "Storage 请求排队超时，尚未提交", ByteString.EMPTY));
                    return;
                }
                boolean controlRequest = inbound.getMethod().startsWith("metadata.") && !inbound.getMethod().equals("metadata.nodes")
                        || inbound.getMethod().startsWith("schema.");
                org.apache.ratis.server.RaftServer.Division metadata = null;
                long controlEpoch = 0;
                if (controlRequest) {
                    try {
                        metadata = node.server().getDivision(GroupIds.metadata(config.clusterId()));
                        if (!metadata.getInfo().isLeaderReady()) { result.complete(notLeader(metadata.getInfo(), metadata.getRaftConf().getAllPeers())); return; }
                        controlEpoch = metadata.getInfo().getCurrentTerm();
                    } catch (IOException ex) { result.complete(response("GROUP_UNAVAILABLE", "Metadata 不可用", ByteString.EMPTY)); return; }
                }
                final var controlDivision = metadata;
                final long epoch = controlEpoch;
                try (AutoCloseable guard = controlRequest ? StorageGateway.controller(epoch,
                        () -> controlDivision.getInfo().isLeaderReady() && controlDivision.getInfo().getCurrentTerm() == epoch) : () -> { }) {
                    if (inbound.getMethod().equals("maintenance.boot")) {
                        result.complete(response("OK", "", ByteString.copyFromUtf8(maintenanceGate.bootId()))); return;
                    }
                    if (inbound.getMethod().startsWith("rebuild.") || inbound.getMethod().startsWith("replicated.")) {
                        throw new ClusterException("UNSUPPORTED", "rebuild 数据模式已移除");
                    }
                    if (inbound.getMethod().equals("node.storageSize")) {
                        long bytes;
                        try (var files = Files.walk(config.directory())) {
                            bytes = files.filter(Files::isRegularFile).mapToLong(file -> {
                                try { return Files.size(file); } catch (IOException ex) { throw new java.io.UncheckedIOException(ex); }
                            }).sum();
                        }
                        result.complete(response("OK", "", ByteString.copyFromUtf8(Long.toString(bytes)))); return;
                    }
                    if (inbound.getMethod().equals("ops.metrics")) {
                        result.complete(response("OK", "", metrics())); return;
                    }
                    if (inbound.getMethod().equals(TransactionMaintenanceJobs.START) || inbound.getMethod().equals(TransactionMaintenanceJobs.STATUS)) {
                        var json = new ObjectMapper();
                        var body = json.readTree(inbound.getBody().toByteArray());
                        boolean startJob = inbound.getMethod().equals(TransactionMaintenanceJobs.START);
                        if (startJob && !Boolean.getBoolean("cengyan.indexed_transaction_maintenance")) {
                            throw new ClusterException("UNSUPPORTED", "请先在各 Storage 开启索引化事务维护");
                        }
                        if (body == null || !body.isObject()) throw new ClusterException("INVALID_ARGUMENT", "事务回收请求需要 JSON 对象");
                        var job = startJob ? transactionJobs.start(body, inbound.getContext().getRequestId()) : transactionJobs.status(body);
                        result.complete(response("OK", "", ByteString.copyFrom(json.writeValueAsBytes(job)))); return;
                    }
                    if (inbound.getMethod().equals(TransactionMaintenanceJobs.RECLAIM)) {
                        var context = inbound.getContext();
                        var group = GroupIds.data(config.clusterId(), context.getGraphId(), context.getPartId());
                        var division = node.server().getDivision(group);
                        if (!division.getInfo().isLeaderReady()) {
                            result.complete(notLeader(division.getInfo(), division.getRaftConf().getAllPeers())); return;
                        }
                        if (!Boolean.getBoolean("cengyan.indexed_transaction_maintenance")) {
                            throw new ClusterException("UNSUPPORTED", "该 Storage 尚未启用索引化事务维护");
                        }
                        if (preparedRestart != null || !reclaimPermit.tryAcquire()) {
                            throw new ClusterException("RECLAIM_BUSY", "本机正处理另一轮事务回收");
                        }
                        try {
                            var pass = reclaimGroup(group, Math.min(deadline, reclaimDeadline()), true);
                            result.complete(response("OK", "", ByteString.copyFrom(new ObjectMapper().writeValueAsBytes(pass)))); return;
                        } finally {
                            reclaimPermit.release();
                        }
                    }
                    if (inbound.getMethod().equals("ops.shards")) {
                        var json = new com.fasterxml.jackson.databind.ObjectMapper().createObjectNode().put("code", "OK");
                        appendShards(json, !inbound.getBody().toStringUtf8().equals("readiness"));
                        result.complete(response("OK", "", ByteString.copyFromUtf8(json.toString()))); return;
                    }
                    if (inbound.getMethod().startsWith("metadata.maintenance.") || inbound.getMethod().equals("metadata.transferLeader")) {
                        var division = node.server().getDivision(GroupIds.metadata(config.clusterId()));
                        if (!division.getInfo().isLeaderReady()) { result.complete(notLeader(division.getInfo(), division.getRaftConf().getAllPeers())); return; }
                        var json = new com.fasterxml.jackson.databind.ObjectMapper();
                        var output = json.createObjectNode().put("code", "OK");
                        switch (inbound.getMethod()) {
                            case "metadata.transferLeader" -> {
                                String away = json.readTree(inbound.getBody().toByteArray()).path("nodeId").asText();
                                boolean transferred = false;
                                if (away.equals(config.nodeId())) {
                                    var others = division.getRaftConf().getCurrentPeers().stream().filter(peer -> !peer.getId().toString().equals(away)).toList();
                                    if (!others.isEmpty()) {
                                        try (var client = node.client(RaftGroup.valueOf(GroupIds.metadata(config.clusterId()), division.getRaftConf().getAllPeers()))) {
                                            if (!client.admin().transferLeadership(others.getFirst().getId(), 10000).isSuccess())
                                                throw new ClusterException("FAILED", "Metadata Leader 转移失败");
                                        }
                                        transferred = true;
                                    }
                                }
                                output.put("transferred", transferred);
                            }
                            default -> {
                                switch (inbound.getMethod()) {
                                    case "metadata.maintenance.enter" -> output.put("id", maintenanceGate.enter());
                                    case "metadata.maintenance.exit" -> maintenanceGate.exit();
                                    case "metadata.maintenance.status" -> output.setAll(maintenanceGate.status());
                                    default -> throw new ClusterException("UNSUPPORTED", "未知维护命令");
                                }
                            }
                        }
                        result.complete(response("OK", "", ByteString.copyFrom(json.writeValueAsBytes(output)))); return;
                    }
                    if (inbound.getMethod().equals("metadata.drain") || inbound.getMethod().equals("metadata.remove")) {
                        var division = node.server().getDivision(GroupIds.metadata(config.clusterId()));
                        if (!division.getInfo().isLeaderReady()) { result.complete(notLeader(division.getInfo(), division.getRaftConf().getAllPeers())); return; }
                        var body = new com.fasterxml.jackson.databind.ObjectMapper().readTree(inbound.getBody().toByteArray());
                        String target = body.path("nodeId").asText();
                        synchronized (topologyController) {
                            if (inbound.getMethod().equals("metadata.drain")) replicaController.drain(inbound.getContext().getRequestId(), target);
                            else {
                                if (gateway.get(0, 0, TransactionEngine.text("nodes/draining/" + target)) == null) throw new ClusterException("NODE_NOT_DRAINED", "存储节点尚未排空");
                                var directory = new io.cengyan.distributed.DistributedCatalog(gateway);
                                for (GraphDefinition graph : directory.graphs()) for (int part = 0; part < graph.getPartitions(); part++) {
                                    var spec = DataGroupSpec.parseFrom(gateway.get(0, 0, StorageGateway.groupKey(graph.getId(), part)));
                                    if (spec.getMembersList().stream().anyMatch(member -> member.getNodeId().equals(target))) throw new ClusterException("NODE_NOT_DRAINED", "节点仍持有分片");
                                }
                                var listeners = division.getRaftConf().getCurrentPeers(org.apache.ratis.proto.RaftProtos.RaftPeerRole.LISTENER).stream()
                                        .filter(peer -> !peer.getId().toString().equals(target)).toList();
                                var remaining = division.getRaftConf().getCurrentPeers().stream().filter(peer -> !peer.getId().toString().equals(target)).toList();
                                if (remaining.isEmpty()) throw new ClusterException("NODE_NOT_DRAINED", "不能移除最后一个存储节点");
                                try (var client = node.client(RaftGroup.valueOf(GroupIds.metadata(config.clusterId()), division.getRaftConf().getAllPeers()))) {
                                    if (target.equals(config.nodeId())) {
                                        var transferred = client.admin().transferLeadership(remaining.getFirst().getId(), 10000);
                                        if (!transferred.isSuccess()) throw new ClusterException("FAILED", "Metadata Leader 转移失败");
                                    }
                                    if (!client.admin().setConfiguration(remaining, listeners).isSuccess()) throw new ClusterException("FAILED", "存储成员移除未确认");
                                }
                                clearNodeMarkers(target);
                            }
                        }
                        result.complete(response("OK", "", ByteString.EMPTY)); return;
                    }
                    if (inbound.getMethod().equals("schema.migrate")) {
                        var division = node.server().getDivision(GroupIds.metadata(config.clusterId()));
                        if (!division.getInfo().isLeaderReady()) { result.complete(notLeader(division.getInfo(), division.getRaftConf().getAllPeers())); return; }
                        GraphDefinition target = GraphDefinition.parseFrom(inbound.getBody());
                        synchronized (topologyController) { new SchemaController(gateway).alter(inbound.getContext().getRequestId(), target.getName(), target); }
                        result.complete(response("OK", "", ByteString.EMPTY)); return;
                    }
                    if (inbound.getMethod().equals("schema.acquire") || inbound.getMethod().equals("schema.renew")) {
                        var division = node.server().getDivision(GroupIds.metadata(config.clusterId()));
                        if (!division.getInfo().isLeaderReady()) { result.complete(notLeader(division.getInfo(), division.getRaftConf().getAllPeers())); return; }
                        SchemaLeases leases = new SchemaLeases(gateway);
                        SchemaLease granted;
                        if (inbound.getMethod().equals("schema.renew")) granted = leases.renew(SchemaLease.parseFrom(inbound.getBody()));
                        else {
                            var body = new com.fasterxml.jackson.databind.ObjectMapper().readTree(inbound.getBody().toByteArray());
                            granted = leases.acquire(body.path("graph").asText(), inbound.getContext().getRequestId(), body.path("deadline").asLong(),
                                    division.getInfo().getCurrentTerm(), body.path("write").asBoolean());
                        }
                        result.complete(response("OK", "", granted.toByteString())); return;
                    }
                    if (inbound.getMethod().equals("metadata.join")) {
                        var division = node.server().getDivision(GroupIds.metadata(config.clusterId()));
                        if (!division.getInfo().isLeaderReady()) { result.complete(notLeader(division.getInfo(), division.getRaftConf().getAllPeers())); return; }
                        Node joining = Node.parseFrom(inbound.getBody());
                        if (!joining.getClusterId().equals(config.clusterId()) || joining.getRole() != NodeRole.STORAGE
                                || !joining.getNodeId().matches("[A-Za-z0-9_-]+")) throw new ClusterException("INVALID_ARGUMENT", "加入节点身份无效");
                        synchronized (topologyController) {
                            var voters = new java.util.ArrayList<>(division.getRaftConf().getCurrentPeers());
                            var listeners = new java.util.ArrayList<>(division.getRaftConf().getCurrentPeers(org.apache.ratis.proto.RaftProtos.RaftPeerRole.LISTENER));
                            String joiningId = joining.getNodeId();
                            boolean voter = voters.removeIf(peer -> peer.getId().toString().equals(joiningId));
                            boolean listener = listeners.removeIf(peer -> peer.getId().toString().equals(joiningId));
                            var group = RaftGroup.valueOf(GroupIds.metadata(config.clusterId()), division.getRaftConf().getAllPeers());
                            try (var client = node.client(group)) {
                                // 同名节点删掉数据后日志是空的。若成员表里还留着旧身份，先摘掉再作为新成员追快照。
                                if (voter || listener) {
                                    if (voters.isEmpty()) throw new ClusterException("FAILED", "不能移除最后一个 Metadata 成员");
                                    if (!client.admin().setConfiguration(voters, listeners).isSuccess()) throw new ClusterException("FAILED", "重新加入前移除旧 Metadata 成员失败");
                                }
                                listeners.add(raftPeer(joining, true));
                                if (!client.admin().setConfiguration(voters, listeners).isSuccess()) throw new ClusterException("FAILED", "Metadata learner 加入失败");
                                voters.add(raftPeer(joining, false));
                                listeners.removeIf(peer -> peer.getId().toString().equals(joiningId));
                                if (!client.admin().setConfiguration(voters, listeners).isSuccess()) throw new ClusterException("FAILED", "Metadata 投票成员加入失败");
                            }
                            clearNodeMarkers(joiningId);
                        }
                        result.complete(response("OK", "", ByteString.EMPTY)); return;
                    }
                    if (inbound.getMethod().equals("metadata.resize")) {
                        var division = node.server().getDivision(GroupIds.metadata(config.clusterId()));
                        if (!division.getInfo().isLeaderReady()) { result.complete(notLeader(division.getInfo(), division.getRaftConf().getAllPeers())); return; }
                        var body = new com.fasterxml.jackson.databind.ObjectMapper().readTree(inbound.getBody().toByteArray());
                        ReplicaController.Job job;
                        synchronized (topologyController) {
                            job = replicaController.resize(inbound.getContext().getRequestId(), body.path("graph").asText(), body.path("replicas").asInt());
                        }
                        // 只登记作业，复制由后台逐个分片推进。
                        replicaBusy = true;
                        result.complete(response("OK", "", ByteString.copyFrom(new com.fasterxml.jackson.databind.ObjectMapper().writeValueAsBytes(job)))); return;
                    }
                    if (inbound.getMethod().equals("import.heartbeat")) {
                        var beat = io.cengyan.protocol.proto.ClusterProtocol.ImportHeartbeat.parseFrom(inbound.getBody());
                        for (RocksStateMachine machine : node.importMachines()) machine.heartbeatImport(beat.getSessionId());
                        result.complete(response("OK", "", ByteString.EMPTY));
                        return;
                    }
                    if (inbound.getMethod().equals("import.stage")) {
                        var chunk = io.cengyan.protocol.proto.ClusterProtocol.ImportChunk.parseFrom(inbound.getBody());
                        var context = inbound.getContext();
                        long graphId = chunk.getGraphId() != 0 ? chunk.getGraphId() : context.getGraphId();
                        int partId = chunk.getGraphId() != 0 ? chunk.getPartId() : context.getPartId();
                        var division = node.server().getDivision(GroupIds.data(config.clusterId(), graphId, partId));
                        if (!(division.getStateMachine() instanceof RocksStateMachine machine)) {
                            result.complete(response("GROUP_UNAVAILABLE", "分片状态机不能接收导入文件", ByteString.EMPTY));
                            return;
                        }
                        machine.stageImport(chunk);
                        result.complete(response("OK", "", ByteString.EMPTY));
                        return;
                    }
                    if (inbound.getMethod().equals("import.prepare")) {
                        var prepare = io.cengyan.protocol.proto.ClusterProtocol.ImportPrepare.parseFrom(inbound.getBody());
                        var division = node.server().getDivision(GroupIds.data(config.clusterId(), prepare.getGraphId(), prepare.getPartId()));
                        if (!(division.getStateMachine() instanceof RocksStateMachine machine)) {
                            result.complete(response("GROUP_UNAVAILABLE", "分片状态机不能归并导入文件", ByteString.EMPTY)); return;
                        }
                        var prepared = machine.prepareImport(prepare.getPublish());
                        result.complete(response("OK", "", prepared.toByteString()));
                        return;
                    }
                    if (inbound.getMethod().equals("import.status")) {
                        var body = new com.fasterxml.jackson.databind.ObjectMapper().readTree(inbound.getBody().toByteArray());
                        long graphId = body.path("graphId").asLong(inbound.getContext().getGraphId());
                        int partId = body.path("part").asInt(inbound.getContext().getPartId());
                        var division = node.server().getDivision(GroupIds.data(config.clusterId(), graphId, partId));
                        if (!(division.getStateMachine() instanceof RocksStateMachine machine)) {
                            result.complete(response("GROUP_UNAVAILABLE", "分片状态机不可用", ByteString.EMPTY)); return;
                        }
                        var status = machine.importStatus(body.path("sessionId").asText());
                        var json = new com.fasterxml.jackson.databind.ObjectMapper();
                        var output = json.createObjectNode()
                                .put("code", "OK").put("nodeId", config.nodeId()).put("graphId", graphId).put("part", partId)
                                .put("runs", status.runs()).put("mergedRuns", status.mergedRuns()).put("coveredRuns", status.coveredRuns())
                                .put("partials", status.partials()).put("bytes", status.bytes()).put("partialBytes", status.partialBytes());
                        output.set("prepared", json.valueToTree(status.prepared()));
                        result.complete(response("OK", "", ByteString.copyFrom(json.writeValueAsBytes(output))));
                        return;
                    }
                    if (inbound.getMethod().equals("data.status")) {
                        var context = inbound.getContext();
                        var division = node.server().getDivision(context.getGraphId() == 0 ? GroupIds.metadata(config.clusterId())
                                : GroupIds.data(config.clusterId(), context.getGraphId(), context.getPartId()));
                        var status = GroupStatus.newBuilder().setTerm(division.getInfo().getCurrentTerm())
                                .setAppliedIndex(division.getInfo().getLastAppliedIndex());
                        if (division.getInfo().getLeaderId() != null) status.setLeaderId(division.getInfo().getLeaderId().toString());
                        division.getRaftConf().getCurrentPeers().forEach(peer -> status.addMembers(peer.getId().toString()));
                        result.complete(response("OK", "", status.build().toByteString())); return;
                    }
                    if (inbound.getMethod().equals("data.configure")) {
                        DataGroupSpec spec = DataGroupSpec.parseFrom(inbound.getBody());
                        if (!spec.getControlTaskId().isBlank()) {
                            ByteString owner = gateway.get(0, 0, TransactionEngine.text("tasks/activeReplica/" + spec.getGraphId() + "/" + spec.getPartId()));
                            if (owner == null || !owner.toStringUtf8().equals(spec.getControlTaskId())) throw new ClusterException("STALE_CONTROLLER", "副本任务已被替换或结束");
                        } else throw new ClusterException("INVALID_ARGUMENT", "分片成员变更必须关联持久化控制任务");
                        var id = GroupIds.data(config.clusterId(), spec.getGraphId(), spec.getPartId());
                        var division = node.server().getDivision(id);
                        if (!division.getInfo().isLeaderReady()) { result.complete(notLeader(division.getInfo(), division.getRaftConf().getAllPeers())); return; }
                        verifyConfigurationTask(spec);
                        // 只发起，不等：Ratis 追平新成员可能要很久，进度由 data.membership 查询。
                        startReconfiguration(id, spec);
                        result.complete(response("OK", "", ByteString.EMPTY)); return;
                    }
                    if (inbound.getMethod().equals("data.membership")) {
                        // 分片身份优先取请求体：控制器直接问每个候选节点，不经过分片路由。
                        var context = inbound.getContext();
                        long graphId = context.getGraphId();
                        int partId = context.getPartId();
                        if (!inbound.getBody().isEmpty()) {
                            DataGroupSpec asked = DataGroupSpec.parseFrom(inbound.getBody());
                            graphId = asked.getGraphId(); partId = asked.getPartId();
                        }
                        if (graphId <= 0) throw new IllegalArgumentException("只能查询数据分片的成员");
                        var id = GroupIds.data(config.clusterId(), graphId, partId);
                        if (!node.hosts(id)) { result.complete(response("NOT_LEADER", "本节点没有这个分片", ByteString.EMPTY)); return; }
                        var division = node.server().getDivision(id);
                        if (!division.getInfo().isLeaderReady()) { result.complete(notLeader(division.getInfo(), division.getRaftConf().getAllPeers())); return; }
                        result.complete(response("OK", "", membership(id, division))); return;
                    }
                    if (inbound.getMethod().equals("data.receiving")) {
                        // 本节点作为新副本正在接收的快照已写入多少字节；不是 Leader 也回答。-1 表示没有在接收。
                        DataGroupSpec asked = DataGroupSpec.parseFrom(inbound.getBody());
                        var id = GroupIds.data(config.clusterId(), asked.getGraphId(), asked.getPartId());
                        long bytes = -1;
                        if (node.hosts(id) && node.server().getDivision(id).getStateMachine() instanceof RocksStateMachine machine)
                            bytes = machine.receivingSnapshotBytes();
                        result.complete(response("OK", "", ByteString.copyFromUtf8(Long.toString(bytes)))); return;
                    }
                    if (inbound.getMethod().equals("data.abandonReplica")) {
                        abandonReplica(inbound);
                        result.complete(response("OK", "", ByteString.EMPTY)); return;
                    }
                    if (inbound.getMethod().startsWith("auth.")) {
                        var division = node.server().getDivision(GroupIds.metadata(config.clusterId()));
                        if (!division.getInfo().isLeaderReady()) { result.complete(notLeader(division.getInfo(), division.getRaftConf().getAllPeers())); return; }
                        var json = new com.fasterxml.jackson.databind.ObjectMapper();
                        var body = json.readTree(inbound.getBody().toByteArray());
                        switch (inbound.getMethod()) {
                            case "auth.initialize" -> { authority.initialize(body.path("rootPassword").asText()); result.complete(response("OK", "", ByteString.EMPTY)); }
                            case "auth.login" -> {
                                String token = authority.login(body.path("user").asText(), body.path("password").asText());
                                var output = json.createObjectNode().put("token", token);
                                result.complete(response("OK", "", ByteString.copyFrom(json.writeValueAsBytes(output))));
                            }
                            case "auth.verify" -> result.complete(response("OK", "", ByteString.copyFrom(json.writeValueAsBytes(authority.verify(body.path("token").asText())))));
                            case "auth.publicKey" -> result.complete(response("OK", "", ByteString.copyFrom(json.writeValueAsBytes(java.util.Map.of("publicKey", authority.publicKey())))));
                            case "auth.user" -> {
                                var user = authority.publicUser(body.path("user").asText());
                                result.complete(response("OK", "", ByteString.copyFrom(json.writeValueAsBytes(user))));
                            }
                            case "auth.create" -> { authority.create(inbound.getContext().getRequestId(), body.path("user").asText(), body.path("password").asText(), body.path("role").asText()); result.complete(response("OK", "", ByteString.EMPTY)); }
                            case "auth.update" -> {
                                // 停用/启用已去掉；旧版 Compute 的 dropUser 会带 enabled，明确拒绝，不静默忽略。
                                if (body.has("enabled")) throw new ClusterException("UNSUPPORTED", "不再支持停用用户，请升级 Compute 后使用删除");
                                authority.update(inbound.getContext().getRequestId(), body.path("user").asText(), body.has("password") ? body.path("password").asText() : null,
                                        body.has("role") ? body.path("role").asText() : null);
                                result.complete(response("OK", "", ByteString.EMPTY));
                            }
                            case "auth.delete" -> { authority.delete(inbound.getContext().getRequestId(), body.path("user").asText()); result.complete(response("OK", "", ByteString.EMPTY)); }
                            case "auth.list" -> result.complete(response("OK", "", ByteString.copyFrom(json.writeValueAsBytes(authority.list()))));
                            default -> result.complete(response("UNSUPPORTED", "未知认证方法", ByteString.EMPTY));
                        }
                        return;
                    }
                    if (inbound.getMethod().equals("metadata.nodes")) {
                        var nodes = DataGroupSpec.newBuilder();
                        for (var peer : node.server().getDivision(GroupIds.metadata(config.clusterId())).getRaftConf().getCurrentPeers()) {
                            var raft = StorageConfig.endpoint(peer.getAddress());
                            var business = StorageConfig.endpoint(peer.getClientAddress());
                            Node descriptor = Node.newBuilder().setClusterId(config.clusterId()).setNodeId(peer.getId().toString()).setRole(NodeRole.STORAGE)
                                    .setRpc(Endpoint.newBuilder().setHost(business.getHostString()).setPort(business.getPort()))
                                    .setRaft(Endpoint.newBuilder().setHost(raft.getHostString()).setPort(raft.getPort())).build();
                            // 状态机本地已应用的节点标签仅作放置建议，成员身份仍以 Raft 配置为准。
                            var local = node.server().getDivision(GroupIds.metadata(config.clusterId())).getStateMachine()
                                    .query(RocksStateMachine.message(ReadKey.newBuilder().setKey(TransactionEngine.text("nodes/descriptor/" + peer.getId())).build().toByteArray())).join();
                            var saved = StoredValue.parseFrom(local.getContent().toByteArray());
                            if (saved.getFound()) {
                                Node tagged = Node.parseFrom(saved.getValue());
                                descriptor = descriptor.toBuilder().setZone(tagged.getZone()).setRack(tagged.getRack()).setDataMode(tagged.getDataMode()).build();
                            }
                            nodes.addMembers(descriptor);
                        }
                        result.complete(response("OK", "", nodes.build().toByteString()));
                        return;
                    }
                    if (inbound.getMethod().equals("tx.execute")) {
                        TransactionPlan plan = TransactionEngine.normalize(TransactionPlan.parseFrom(inbound.getBody()));
                        // BEGIN/DECIDE/FINALIZED CAS includes a full previous and next record.
                        long requiredBytes = 2L * plan.getSerializedSize() + 64 * 1024;
                        if (requiredBytes > config.rpcMaxPayload()) {
                            result.complete(response("BATCH_TOO_LARGE", "事务状态 CAS 超过 Storage RPC 配置；planBytes="
                                    + plan.getSerializedSize() + " requiredBytes=" + requiredBytes + " rpc_max_payload_bytes="
                                    + config.rpcMaxPayload() + "；请把 rpc_max_payload_bytes 调到不小于 " + requiredBytes, ByteString.EMPTY));
                            return;
                        }
                        var division = node.server().getDivision(GroupIds.data(config.clusterId(), plan.getGraphId(), plan.getCoordinatorPart()));
                        if (!division.getInfo().isLeader()) {
                            result.complete(notLeader(division.getInfo(), division.getRaftConf().getAllPeers())); return;
                        }
                        TransactionRecord record = transactions.execute(plan);
                        result.complete(response(record.getState() == TransactionState.COMMITTED ? "OK" : record.getErrorCode(),
                                record.getErrorMessage(), record.toByteString()));
                        return;
                    }
                    if (inbound.getMethod().equals("data.bootstrapGroup")) {
                        var requestBody = ReplicaBootstrapRequest.parseFrom(inbound.getBody());
                        replicaBootstrap.begin(requestBody, raftGroup(requestBody.getGroup()));
                        result.complete(response("OK", "", ByteString.EMPTY));
                        return;
                    }
                    if (inbound.getMethod().equals("data.bootstrapManifest")) {
                        result.complete(response("OK", "", replicaBootstrap.manifest(ReplicaCheckpointRequest.parseFrom(inbound.getBody())).toByteString()));
                        return;
                    }
                    if (inbound.getMethod().equals("data.bootstrapChunk")) {
                        result.complete(response("OK", "", replicaBootstrap.chunk(ReplicaCheckpointRequest.parseFrom(inbound.getBody()))));
                        return;
                    }
                    if (inbound.getMethod().equals("data.bootstrapReady")) {
                        var spec = DataGroupSpec.parseFrom(inbound.getBody());
                        if (!replicaBootstrap.ready(spec)) throw new ClusterException("REPLICA_UNTRUSTED", "目标未确认安装可信 checkpoint");
                        var target = node.server().getDivision(GroupIds.data(config.clusterId(), spec.getGraphId(), spec.getPartId()));
                        var machine = (RocksStateMachine) target.getStateMachine();
                        result.complete(response("OK", "", ByteString.copyFromUtf8(Long.toString(machine.getLastAppliedTermIndex().getIndex()))));
                        return;
                    }
                    if (inbound.getMethod().equals("data.addGroup")) {
                        addGroup(inbound);
                        result.complete(response("OK", "", ByteString.EMPTY));
                        return;
                    }
                    if (inbound.getMethod().equals("data.removeGroup")) {
                        removeGroup(inbound);
                        result.complete(response("OK", "", ByteString.EMPTY));
                        return;
                    }
                    boolean read = inbound.getMethod().equals("kv.read");
                    if (!read && !inbound.getMethod().equals("kv.write")) {
                        result.complete(response("UNSUPPORTED", "未知 Storage RPC 方法", ByteString.EMPTY));
                        return;
                    }
                    var context = inbound.getContext();
                    RaftGroupId groupId = context.getGraphId() == 0 ? GroupIds.metadata(config.clusterId())
                            : GroupIds.data(config.clusterId(), context.getGraphId(), context.getPartId());
                    var division = node.server().getDivision(groupId);
                    if (!division.getInfo().isLeaderReady()) {
                        result.complete(notLeader(division.getInfo(), division.getRaftConf().getAllPeers()));
                        return;
                    }
                    if (division.getStateMachine() instanceof RocksStateMachine machine && machine.isUntrusted()) {
                        result.complete(response("REPLICA_UNTRUSTED", "本机分片应用失败，需要从可信 checkpoint 重建", ByteString.EMPTY));
                        return;
                    }
                    var command = read ? null : WriteBatch.parseFrom(inbound.getBody());
                    if (read) {
                        ReadKey key = ReadKey.parseFrom(inbound.getBody());
                        if (key.getOpenTransactionView() && key.getTransactionViewTtlMs() > versionReadProtectionMs) {
                            result.complete(response("TRANSACTION_VIEW_UNAVAILABLE", "查询期限超过 Storage 的事务版本读保护期", ByteString.EMPTY));
                            return;
                        }
                    } else {
                        if (inbound.getContext().getControllerEpoch() != command.getControllerEpoch()) {
                            result.complete(response("INVALID_ARGUMENT", "控制命令任期与请求上下文不一致", ByteString.EMPTY)); return;
                        }
                        if (!command.getRequestId().equals(context.getRequestId()) || command.getRequestId().isBlank()) {
                            result.complete(response("INVALID_ARGUMENT", "写入 requestId 与请求上下文不一致", ByteString.EMPTY));
                            return;
                        }
                    }
                    if (result.isCancelled() || System.nanoTime() - deadline >= 0) {
                        result.complete(response("QUEUE_TIMEOUT", "Storage 请求在提交前已超时", ByteString.EMPTY));
                        return;
                    }
                    var raftRequest = RaftClientRequest.newBuilder().setClientId(clientId).setServerId(node.server().getId())
                            .setGroupId(groupId).setCallId(calls.incrementAndGet())
                            .setType(read ? RaftClientRequest.readRequestType() : RaftClientRequest.writeRequestType())
                            .setTimeoutMs(Math.max(1, TimeUnit.NANOSECONDS.toMillis(deadline - System.nanoTime())))
                            .setMessage(RocksStateMachine.message(inbound.getBody().toByteArray())).build();
                    boolean publish = command != null && command.hasImportPublish() && context.getGraphId() > 0;
                    if (publish) replicaBootstrap.beginPublish(groupId, context.getGraphId(), context.getPartId());
                    CompletableFuture<RaftClientReply> submitted;
                    try { submitted = node.server().submitClientRequestAsync(raftRequest); }
                    catch (IOException | RuntimeException ex) {
                        if (publish) replicaBootstrap.endPublish(groupId);
                        throw ex;
                    }
                    submitted.whenComplete((reply, failure) -> {
                        if (publish) replicaBootstrap.endPublish(groupId);
                        if (failure != null) {
                            result.complete(response("FAILED", "Raft 未返回确认，写入状态可能未知", ByteString.EMPTY));
                            logRaftFailure(inbound.getMethod(), context, division, failure);
                        }
                        else if (reply.isSuccess()) {
                            ByteString body = ByteString.copyFrom(reply.getMessage().getContent().toByteArray());
                            if (read) result.complete(response("OK", "", body));
                            else {
                                try {
                                    var outcome = BatchResult.parseFrom(body);
                                    result.complete(response(outcome.getCode(), outcome.getMessage(), body));
                                } catch (com.google.protobuf.InvalidProtocolBufferException ex) {
                                    result.complete(response("FAILED", "Raft 状态机响应无法解析", ByteString.EMPTY));
                                }
                            }
                        }
                        else if (reply.getNotLeaderException() != null || reply.getLeaderNotReadyException() != null || reply.getLeaderSteppingDownException() != null || (read && reply.getReadIndexException() != null)) {
                            result.complete(notLeader(division.getInfo(), division.getRaftConf().getAllPeers()));
                        } else {
                            var error = reply.getException();
                            result.complete(response("FAILED", "Raft 请求未成功："
                                    + (error == null ? "未确认" : error.getClass().getSimpleName()), ByteString.EMPTY));
                            logRaftFailure(inbound.getMethod(), context, division, error);
                        }
                    });
                } catch (ClusterException ex) {
                    result.complete(response(ex.code(), ex.getMessage(), ByteString.EMPTY));
                } catch (IllegalArgumentException | com.google.protobuf.InvalidProtocolBufferException ex) {
                    result.complete(response("INVALID_ARGUMENT", "Storage 请求参数无效：" + ex.getMessage(), ByteString.EMPTY));
                } catch (IOException ex) {
                    // 导入的暂存、归并失败原因各不相同（缺上传段、磁盘满、校验和不对），原样返回给客户端。
                    if (inbound.getMethod().startsWith("import.")) {
                        result.complete(response("FAILED", ex.getMessage() == null ? ex.toString() : ex.getMessage(), ByteString.EMPTY));
                    } else result.complete(response("GROUP_UNAVAILABLE", "分片未就绪或不属于本节点", ByteString.EMPTY));
                } catch (RuntimeException ex) {
                    result.complete(response("FAILED", "Storage 请求失败，提交状态可能未知", ByteString.EMPTY));
                } catch (Exception ex) {
                    result.complete(response("FAILED", "Storage 控制任务失败", ByteString.EMPTY));
                }
            });
        } catch (RejectedExecutionException ex) {
            result.complete(response("BUSY", "Storage 准入队列已满，尚未提交", ByteString.EMPTY));
        }
        return result;
    }

    /**
     * 每类请求用自己的线程池，慢请求只会排在同类后面。导入心跳和监控采集曾经和 Metadata 读写共用准入池，
     * 一旦它们等分片锁，认证和路由查询就跟着超时。
     */
    private ThreadPoolExecutor pool(RpcRequest request) {
        String method = request.getMethod();
        if (method.equals("tx.execute")) return writers;
        if (method.startsWith("import.")) return importRequests;
        if (method.equals("ops.metrics")) return metricsRequests;
        if (method.equals(TransactionMaintenanceJobs.RECLAIM)) return opsRequests;
        if (method.equals("ops.shards") || method.equals("node.storageSize")) return opsRequests;
        if (method.equals("data.membership") || method.equals("data.receiving") || method.startsWith("data.bootstrap")) return dataRequests;
        if (method.startsWith("kv.") || method.equals("data.status")) return request.getContext().getGraphId() > 0 ? dataRequests : metadataRequests;
        if (method.startsWith("auth.") || method.equals("data.configure") || method.equals("data.abandonReplica") || method.startsWith("metadata.") || method.startsWith("schema.")) return coordinators;
        return admission;
    }

    private com.google.protobuf.ByteString metrics() {
        var json = new com.fasterxml.jackson.databind.ObjectMapper().createObjectNode();
        json.put("code", "OK").put("nodeId", config.nodeId()).put("hostname", HostMetrics.hostname()).put("role", "STORAGE");
        json.put("dataStorageMode", "raft");
        var memory = ManagementFactory.getMemoryMXBean();
        var threads = ManagementFactory.getThreadMXBean();
        json.put("heapUsedBytes", memory.getHeapMemoryUsage().getUsed());
        json.put("heapCommittedBytes", memory.getHeapMemoryUsage().getCommitted());
        json.put("heapMaxBytes", memory.getHeapMemoryUsage().getMax());
        json.put("threadCount", threads.getThreadCount());
        json.put("daemonThreadCount", threads.getDaemonThreadCount());
        json.put("writeThreads", config.writeThreads());
        json.put("coordinatorThreads", config.coordinatorThreads());
        json.put("transactionRecoveryThreads", config.transactionRecoveryThreads());
        json.put("transactionRecoveryIntervalMs", config.transactionRecoveryIntervalMs());
        json.put("indexedTransactionMaintenance", Boolean.getBoolean("cengyan.indexed_transaction_maintenance"));
        json.put("transactionIndexPages", transactionIndexPages.sum());
        json.put("legacyTransactionRecoveryPages", legacyTransactionRecoveryPages.sum());
        appendTransactionMaintenanceMetrics(json.putObject("transactionMaintenance"));
        json.put("writeActive", writers.getActiveCount());
        json.put("writeQueued", writers.getQueue().size());
        json.put("writeParticipantActive", writeParticipants.getActiveCount());
        json.put("writeParticipantQueued", writeParticipants.getQueue().size());
        var os = ManagementFactory.getOperatingSystemMXBean();
        if (os instanceof com.sun.management.OperatingSystemMXBean platform) {
            json.put("processCpuLoad", platform.getProcessCpuLoad());
            json.put("systemCpuLoad", platform.getCpuLoad());
            json.put("systemMemoryBytes", platform.getTotalMemorySize());
            json.put("systemFreeMemoryBytes", platform.getFreeMemorySize());
        }
        try {
            var disk = Files.getFileStore(config.directory());
            json.put("diskTotalBytes", disk.getTotalSpace());
            json.put("diskUsableBytes", disk.getUsableSpace());
        } catch (IOException ignored) { }
        hostMetrics.current().putDisk(json);
        hostMetrics.current().putNet(json);
        HostMetrics.putMemory(json);
        try {
            var metadata = node.server().getDivision(GroupIds.metadata(config.clusterId()));
            json.put("metadataTerm", metadata.getInfo().getCurrentTerm());
            json.put("metadataAppliedIndex", metadata.getInfo().getLastAppliedIndex());
            if (metadata.getInfo().getLeaderId() != null) json.put("metadataLeaderId", metadata.getInfo().getLeaderId().toString());
        } catch (Exception ignored) { }
        // 分片列表要扫 Metadata 目录，改由 ops.shards 单独取。
        return com.google.protobuf.ByteString.copyFromUtf8(json.toString());
    }

    /** 本机 Metadata 状态机里的分片身份，加上本机 Raft 进度。不向其他 Storage 发请求。 */
    private void appendShards(com.fasterxml.jackson.databind.node.ObjectNode json, boolean includeUsage) {
        var shards = json.putArray("shards");
        try {
            var metadata = node.server().getDivision(GroupIds.metadata(config.clusterId()));
            if (!(metadata.getStateMachine() instanceof RocksStateMachine rocks)) return;
            var names = new java.util.HashMap<Long, String>();
            scan(rocks, "catalog/graph/", entry -> {
                try {
                    GraphDefinition graph = GraphDefinition.parseFrom(entry.getValue());
                    if (!"DROPPED".equals(graph.getState())) names.put(graph.getId(), graph.getName());
                } catch (Exception ignored) { }
            });
            var hosted = new java.util.HashSet<RaftGroupId>();
            for (var id : node.server().getGroupIds()) hosted.add(id);
            scan(rocks, "catalog/group/", entry -> {
                try {
                    DataGroupSpec spec = DataGroupSpec.parseFrom(entry.getValue());
                    if (spec.getGraphId() <= 0) return;
                    RaftGroupId id = GroupIds.data(config.clusterId(), spec.getGraphId(), spec.getPartId());
                    if (!hosted.contains(id)) return;
                    var division = node.server().getDivision(id);
                    var info = division.getInfo();
                    var shard = shards.addObject();
                    shard.put("graphId", spec.getGraphId());
                    shard.put("graph", names.getOrDefault(spec.getGraphId(), ""));
                    shard.put("partId", spec.getPartId());
                    shard.put("term", info.getCurrentTerm());
                    shard.put("appliedIndex", info.getLastAppliedIndex());
                    if (includeUsage && division.getStateMachine() instanceof RocksStateMachine dataMachine) {
                        var dataUsage = dataMachine.physicalUsage();
                        var usage = shard.putObject("physicalUsageBytes");
                        dataUsage.forEach(usage::put);
                        shard.put("physicalBytes", dataUsage.values().stream().mapToLong(Long::longValue).sum());
                    }
                    if (info.getLeaderId() != null) shard.put("leaderId", info.getLeaderId().toString());
                    shard.put("leader", info.isLeader());
                    var members = shard.putArray("members");
                    for (var peer : division.getRaftConf().getCurrentPeers()) members.add(peer.getId().toString());
                } catch (Exception ignored) { }
            });
        } catch (Exception ignored) { }
    }

    private void scan(RocksStateMachine rocks, String prefix, java.util.function.Consumer<KeyValue> consumer) throws Exception {
        String cursor = "";
        ByteString after = ByteString.EMPTY;
        boolean more = false;
        try {
            for (int page = 0; page < 50; page++) {
                var key = ReadKey.newBuilder().setKey(ByteString.copyFromUtf8(prefix)).setScan(true).setLimit(200).setMaxBytes(1024 * 1024);
                if (cursor.isEmpty()) key.setScanId(java.util.UUID.randomUUID().toString());
                else key.setCursorId(cursor).setAfterKey(after);
                var reply = rocks.query(RocksStateMachine.message(key.build().toByteArray())).get(500, TimeUnit.MILLISECONDS);
                ScanPage scanned = ScanPage.parseFrom(reply.getContent().toByteArray());
                for (var entry : scanned.getEntriesList()) consumer.accept(entry);
                more = scanned.getMore();
                if (!more) return;
                cursor = scanned.getCursorId();
                after = scanned.getLastKey();
            }
        } finally {
            if (more && !cursor.isEmpty()) {
                try {
                    rocks.query(RocksStateMachine.message(ReadKey.newBuilder().setCloseCursor(true).setCursorId(cursor).build().toByteArray()))
                            .get(500, TimeUnit.MILLISECONDS);
                } catch (Exception ignored) { }
            }
        }
    }
    private Node localDescriptor() {
        return Node.newBuilder().setClusterId(config.clusterId()).setNodeId(config.nodeId()).setRole(NodeRole.STORAGE)
                .setRpc(Endpoint.newBuilder().setHost(config.rpcAddress().getHostString()).setPort(config.rpcAddress().getPort()))
                .setRaft(Endpoint.newBuilder().setHost(config.raftAddress().getHostString()).setPort(config.raftAddress().getPort()))
                .setZone(config.zone()).setRack(config.rack()).setDataMode("raft").build();
    }
    /** 一个分片 Leader 上正在后台执行的成员变更。 */
    private static final class Reconfiguration {
        final String taskId;
        final ByteString spec;
        final java.util.concurrent.atomic.AtomicReference<org.apache.ratis.client.RaftClient> client = new java.util.concurrent.atomic.AtomicReference<>();
        volatile Future<?> future;
        volatile boolean finished;
        volatile boolean cancelled;
        volatile String error = "";
        Reconfiguration(String taskId, ByteString spec) { this.taskId = taskId; this.spec = spec; }
        void cancel() {
            cancelled = true;
            var current = client.getAndSet(null);
            if (current != null) { try { current.close(); } catch (IOException ignored) { } }
            if (future != null) future.cancel(true);
        }
    }

    /**
     * 在后台执行成员变更。同一分片同一目标已在执行时直接返回；目标不同（例如取消后回滚）时先停掉旧的。
     * 失败原因留在内存里，由 data.membership 报给控制器，控制器隔一段时间重新发起。
     */
    private void startReconfiguration(RaftGroupId id, DataGroupSpec spec) {
        synchronized (reconfigurations) {
            Reconfiguration running = reconfigurations.get(id);
            if (running != null && !running.finished) {
                if (running.spec.equals(spec.toByteString())) return;
                running.cancel();
            }
            Reconfiguration job = new Reconfiguration(spec.getControlTaskId(), spec.toByteString());
            reconfigurations.put(id, job);
            job.future = reconfigurers.submit(() -> {
                try { reconfigure(id, spec, job); }
                catch (Exception ex) {
                    if (!job.cancelled && !closed.get()) {
                        job.error = ex.getMessage() == null ? ex.toString() : ex.getMessage();
                        org.slf4j.LoggerFactory.getLogger(StorageServer.class).warn("分片 {} 成员变更未完成，等待控制器重新发起：{}", id, job.error);
                    }
                } finally {
                    job.finished = true;
                    var client = job.client.getAndSet(null);
                    if (client != null) { try { client.close(); } catch (IOException ignored) { } }
                }
            });
        }
    }

    private void reconfigure(RaftGroupId id, DataGroupSpec spec, Reconfiguration job) throws Exception {
        synchronized (configurationLocks.computeIfAbsent(id, ignored -> new Object())) {
            if (job.cancelled) return;
            var division = node.server().getDivision(id);
            if (!division.getInfo().isLeaderReady()) throw new ClusterException("NOT_LEADER", "本节点已不是分片 Leader");
            if (division.getStateMachine() instanceof RocksStateMachine machine && machine.isUntrusted()) {
                throw new ClusterException("REPLICA_UNTRUSTED", "分片 Leader 未通过状态机检查");
            }
            verifyConfigurationTask(spec);
            var group = RaftGroup.valueOf(id, division.getRaftConf().getAllPeers());
            try (var client = node.patientClient(group)) {
                job.client.set(client);
                if (job.cancelled) return;
                var voters = new java.util.ArrayList<>(division.getRaftConf().getCurrentPeers());
                var listeners = new java.util.ArrayList<>(division.getRaftConf().getCurrentPeers(org.apache.ratis.proto.RaftProtos.RaftPeerRole.LISTENER));
                for (Node desired : spec.getMembersList()) {
                    if (voters.stream().anyMatch(peer -> peer.getId().toString().equals(desired.getNodeId()))) continue;
                    verifyConfigurationTask(spec);
                    long committed = division.getRaftLog().getLastCommittedIndex();
                    var ready = gateway.direct(io.cengyan.distributed.DistributedCatalog.address(desired),
                            "data.bootstrapReady", spec.toByteString(), java.time.Duration.ofSeconds(5));
                    if (!ready.getCode().equals("OK") || Long.parseLong(ready.getBody().toStringUtf8()) < committed) {
                        throw new ClusterException("REPLICA_UNTRUSTED", "目标尚未从经过校验的 checkpoint 追到 Leader 提交位置");
                    }
                    var previousVoters = java.util.List.copyOf(voters);
                    var previousListeners = java.util.List.copyOf(listeners);
                    listeners.removeIf(peer -> peer.getId().toString().equals(desired.getNodeId()));
                    voters.add(raftPeer(desired, false));
                    var promoted = client.admin().setConfiguration(SetConfigurationRequest.Arguments.newBuilder()
                            .setMode(SetConfigurationRequest.Mode.COMPARE_AND_SET).setServersInCurrentConf(previousVoters)
                            .setListenersInCurrentConf(previousListeners).setServersInNewConf(voters).setListenersInNewConf(listeners).build());
                    if (!promoted.isSuccess()) throw new ClusterException("FAILED", "Raft 单成员提升失败：" + promoted.getException());
                }
                verifyConfigurationTask(spec);
                if (spec.getMembersList().stream().noneMatch(member -> member.getNodeId().equals(config.nodeId()))) {
                    var transfer = client.admin().transferLeadership(org.apache.ratis.protocol.RaftPeerId.valueOf(spec.getMembers(0).getNodeId()), 10000);
                    if (!transfer.isSuccess()) throw new ClusterException("FAILED", "迁移前 Leader 转移失败");
                }
                var changed = client.admin().setConfiguration(SetConfigurationRequest.Arguments.newBuilder()
                        .setMode(SetConfigurationRequest.Mode.COMPARE_AND_SET).setServersInCurrentConf(voters).setListenersInCurrentConf(listeners)
                        .setServersInNewConf(spec.getMembersList().stream().map(member -> raftPeer(member, false)).toList())
                        .setListenersInNewConf(spec.getLearnersList().stream().map(member -> raftPeer(member, true)).toList()).build());
                if (!changed.isSuccess()) throw new ClusterException("FAILED", "Raft 成员变更未成功确认：" + changed.getException());
            }
        }
    }

    /** 分片 Leader 看到的成员、是否在成员变更中、各成员已复制到的日志位置。 */
    private ByteString membership(RaftGroupId id, org.apache.ratis.server.RaftServer.Division division) throws IOException {
        var json = new com.fasterxml.jackson.databind.ObjectMapper().createObjectNode();
        var conf = division.getRaftConf();
        var voters = json.putArray("voters");
        conf.getCurrentPeers().forEach(peer -> voters.add(peer.getId().toString()));
        var listeners = json.putArray("listeners");
        conf.getCurrentPeers(org.apache.ratis.proto.RaftProtos.RaftPeerRole.LISTENER).forEach(peer -> listeners.add(peer.getId().toString()));
        long committed = division.getRaftLog().getLastCommittedIndex();
        boolean transitional = !conf.getPreviousPeers().isEmpty()
                || !conf.getPreviousPeers(org.apache.ratis.proto.RaftProtos.RaftPeerRole.LISTENER).isEmpty()
                || conf.getLogEntryIndex() > committed;
        json.put("transitional", transitional).put("commitIndex", committed);
        var match = json.putObject("match");
        try {
            var followers = division.getInfo().getRoleInfoProto().getLeaderInfo().getFollowerInfoList();
            long[] indices = division.getInfo().getFollowerMatchIndices();
            if (indices != null && indices.length == followers.size())
                for (int i = 0; i < indices.length; i++) match.put(followers.get(i).getId().getId().toStringUtf8(), indices[i]);
        } catch (RuntimeException ignored) { /* 进度只用于显示 */ }
        // 新副本没有日志时 Leader 发的是这份快照；页面用它和新副本已收字节算快照传输进度。
        if (division.getStateMachine() instanceof RocksStateMachine machine) json.put("snapshotBytes", machine.latestSnapshotBytes());
        Reconfiguration job = reconfigurations.get(id);
        json.put("configuring", job != null && !job.finished);
        if (job != null) json.put("configureTask", job.taskId).put("error", job.error);
        return ByteString.copyFrom(new com.fasterxml.jackson.databind.ObjectMapper().writeValueAsBytes(json));
    }

    /**
     * 取消副本任务时卸下本节点上新加的副本。只接受回滚中（或已回滚）的任务，且本节点必须是这次新增、原来不在的成员；
     * 是否还是投票成员由控制器先在分片 Leader 上确认。
     */
    private void abandonReplica(RpcRequest request) throws IOException {
        DataGroupSpec spec = DataGroupSpec.parseFrom(request.getBody());
        ByteString bytes = gateway.get(0, 0, TransactionEngine.text("tasks/replica/" + spec.getControlTaskId()));
        if (spec.getControlTaskId().isBlank() || bytes == null) throw new ClusterException("STALE_CONTROLLER", "没有对应的副本任务");
        ReplicaTask task = ReplicaTask.parseFrom(bytes);
        if (!java.util.Set.of("ROLLING_BACK", "CANCELED").contains(task.getStage()))
            throw new ClusterException("STALE_CONTROLLER", "只有回滚中的副本任务才能卸下新副本");
        if (task.getBefore().getGraphId() != spec.getGraphId() || task.getBefore().getPartId() != spec.getPartId())
            throw new ClusterException("INVALID_ARGUMENT", "副本任务和分片不一致");
        boolean original = task.getBefore().getMembersList().stream().anyMatch(member -> member.getNodeId().equals(config.nodeId()));
        boolean added = task.getAfter().getMembersList().stream().anyMatch(member -> member.getNodeId().equals(config.nodeId()));
        if (original || !added) throw new ClusterException("INVALID_ARGUMENT", "本节点不是这次新增的副本，拒绝卸下");
        var id = GroupIds.data(config.clusterId(), spec.getGraphId(), spec.getPartId());
        synchronized (node) {
            if (!node.hosts(id) && !node.dataDirectoryPresent(id)) return;
            var active = gateway.get(0, 0, ReplicaBootstrap.activeKey(spec.getGraphId(), spec.getPartId()));
            var route = gateway.get(0, 0, StorageGateway.groupKey(spec.getGraphId(), spec.getPartId()));
            if (active != null && !active.toStringUtf8().equals(spec.getControlTaskId())
                    || route != null && DataGroupSpec.parseFrom(route).getMembersList().stream()
                            .anyMatch(member -> member.getNodeId().equals(config.nodeId()))) {
                throw new ClusterException("STALE_CONTROLLER", "后续副本任务或当前拓扑已接管该分片");
            }
            node.detachDataGroup(id);
        }
        dropCleanup.wake();
    }

    private void verifyConfigurationTask(DataGroupSpec requested) {
        ByteString bytes = gateway.get(0, 0, TransactionEngine.text("tasks/replica/" + requested.getControlTaskId()));
        if (bytes == null) throw new ClusterException("STALE_CONTROLLER", "成员变更没有持久化任务");
        try {
            ReplicaTask task = ReplicaTask.parseFrom(bytes);
            DataGroupSpec desired = requested.toBuilder().clearControlTaskId().build();
            boolean staging = !requested.getLearnersList().isEmpty();
            if (staging) {
                if (!task.getStage().equals("CREATED") || !desired.getMembersList().equals(task.getBefore().getMembersList())) {
                    throw new ClusterException("STALE_CONTROLLER", "learner 命令的任务阶段已结束，拒绝回退成员配置");
                }
            } else if (task.getStage().equals("ROLLING_BACK")) {
                if (!desired.equals(task.getBefore().toBuilder().clearLearners().build())) throw new ClusterException("STALE_CONTROLLER", "回滚命令必须恢复任务开始前的成员");
            } else if (!task.getStage().equals("CATCHING_UP") || !desired.equals(task.getAfter())) {
                throw new ClusterException("STALE_CONTROLLER", "提升或移除命令与任务阶段不一致");
            }
        } catch (com.google.protobuf.InvalidProtocolBufferException ex) { throw new ClusterException("CORRUPT_DATA", "成员变更任务损坏", ex); }
    }

    /** 超过 30 分钟没有心跳的导入会话，删除各分片上的暂存文件。 */
    private void expireImports() {
        if (closed.get()) return;
        long now = System.currentTimeMillis();
        for (RocksStateMachine machine : node.importMachines()) {
            try { machine.expireImports(now); }
            catch (Exception ex) { org.slf4j.LoggerFactory.getLogger(StorageServer.class).debug("导入暂存清理等待重试：{}", ex.toString()); }
        }
    }

    /** 正在接收的快照超过这么久没有新数据，视为 Leader 已放弃这次尝试。 */
    static final long SNAPSHOT_TEMP_IDLE_MS = TimeUnit.MINUTES.toMillis(10);

    /** 快照安装失败后 Ratis 不清理接收目录，Leader 每次重发都会多一份；每分钟只留正在写的那一份。 */
    private void purgeSnapshotTemps() {
        replicaBootstrap.expireManifests();
        if (closed.get()) return;
        for (RocksStateMachine machine : node.importMachines()) {
            try { machine.expireReadViews(); machine.purgeSnapshotTemps(SNAPSHOT_TEMP_IDLE_MS); }
            catch (Exception ex) { org.slf4j.LoggerFactory.getLogger(StorageServer.class).warn("快照接收残留清理失败，下一分钟重试：{}", ex.toString()); }
        }
    }

    private void recoverTransactions() {
        if (closed.get()) return;
        boolean purgeDue = System.currentTimeMillis() - lastIdempotencyCleanup > TimeUnit.MINUTES.toMillis(5);
        var leaders = new ArrayList<org.apache.ratis.protocol.RaftGroupId>();
        try {
            for (var groupId : node.server().getGroupIds()) {
                if (node.server().getDivision(groupId).getInfo().isLeader()) leaders.add(groupId);
            }
        } catch (Exception ex) {
            org.slf4j.LoggerFactory.getLogger(StorageServer.class).debug("事务恢复等待下次重试：{}", ex.toString());
            return;
        }
        if (leaders.isEmpty()) {
            if (purgeDue) lastIdempotencyCleanup = System.currentTimeMillis();
            return;
        }
        var done = new CountDownLatch(leaders.size());
        for (var groupId : leaders) {
            try {
                recoveryWorkers.execute(() -> {
                    try { recoverGroup(groupId, purgeDue); }
                    catch (Exception ex) { org.slf4j.LoggerFactory.getLogger(StorageServer.class).debug("分片事务恢复等待下次重试：{}", ex.toString()); }
                    finally { done.countDown(); }
                });
            } catch (RejectedExecutionException ex) { done.countDown(); }
        }
        try { done.await(); }
        catch (InterruptedException ex) { Thread.currentThread().interrupt(); return; }
        if (purgeDue) lastIdempotencyCleanup = System.currentTimeMillis();
    }

    private void recoverGroup(org.apache.ratis.protocol.RaftGroupId groupId, boolean purgeDue) throws Exception {
        if (Boolean.getBoolean("cengyan.indexed_transaction_maintenance")) {
            var pass = processTransactionIndex(groupId, true, 128, Long.MAX_VALUE);
            pendingVisited.add(pass.visited());
            pendingResolved.add(pass.reclaimed());
            pendingFailed.add(pass.failed());
        } else recoverLegacyTransactions(groupId);
        recoverDeletes(groupId);
        if (purgeDue) cleanupIdempotency(groupId);
    }

    private static final int TRANSACTION_INDEX_PAGES_PER_ROUND = 8;
    private record MaintenanceIndex(RaftGroupId group, ByteString prefix) { }
    private final java.util.concurrent.ConcurrentMap<MaintenanceIndex, ByteString> transactionPositions = new java.util.concurrent.ConcurrentHashMap<>();
    private final java.util.concurrent.atomic.LongAdder transactionIndexPages = new java.util.concurrent.atomic.LongAdder();
    private final java.util.concurrent.atomic.LongAdder legacyTransactionRecoveryPages = new java.util.concurrent.atomic.LongAdder();
    private final java.util.concurrent.atomic.LongAdder pendingVisited = new java.util.concurrent.atomic.LongAdder();
    private final java.util.concurrent.atomic.LongAdder pendingResolved = new java.util.concurrent.atomic.LongAdder();
    private final java.util.concurrent.atomic.LongAdder pendingFailed = new java.util.concurrent.atomic.LongAdder();
    private final java.util.concurrent.atomic.LongAdder reclaimVisited = new java.util.concurrent.atomic.LongAdder();
    private final java.util.concurrent.atomic.LongAdder reclaimCompleted = new java.util.concurrent.atomic.LongAdder();
    private final java.util.concurrent.atomic.LongAdder reclaimDeferred = new java.util.concurrent.atomic.LongAdder();
    private final java.util.concurrent.atomic.LongAdder reclaimFailed = new java.util.concurrent.atomic.LongAdder();
    private final java.util.concurrent.atomic.LongAdder throttledShardPasses = new java.util.concurrent.atomic.LongAdder();
    private final ConcurrentMap<RaftGroupId, DueLag> dueLag = new ConcurrentHashMap<>();
    private record DueLag(long decidedAtMs, long sampledAtMs) { }
    private volatile long lastReclaimAtMs, lastReclaimDurationMs;
    private String lastReclaimedGroup = "";

    private void advanceTransactionJob() {
        if (closed.get() || preparedRestart != null || !Boolean.getBoolean("cengyan.indexed_transaction_maintenance")) return;
        try {
            var metadata = node.server().getDivision(GroupIds.metadata(config.clusterId()));
            if (!metadata.getInfo().isLeaderReady()) return;
            long term = metadata.getInfo().getCurrentTerm();
            try (var guard = StorageGateway.controller(term,
                    () -> metadata.getInfo().isLeaderReady() && metadata.getInfo().getCurrentTerm() == term)) {
                transactionJobs.tick();
            }
        } catch (Exception ex) {
            if (!closed.get()) log.debug("手动事务回收等待下次推进：{}", ex.toString());
        }
    }

    private long reclaimDeadline() {
        return System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(reclaimBudgetMs);
    }

    private void reclaimTransactions() {
        if (closed.get() || preparedRestart != null || !Boolean.getBoolean("cengyan.indexed_transaction_maintenance")
                || !reclaimPermit.tryAcquire()) return;
        long start = System.nanoTime();
        try {
            RaftGroupId metadata = GroupIds.metadata(config.clusterId());
            List<RaftGroupId> leaders = new ArrayList<>();
            for (RaftGroupId group : node.server().getGroupIds()) {
                if (group.equals(metadata)) continue;
                try {
                    if (node.server().getDivision(group).getInfo().isLeaderReady()) leaders.add(group);
                } catch (IOException ignored) { /* The local shard was removed during routing enumeration. */ }
            }
            leaders.sort(Comparator.comparing(RaftGroupId::toString));
            dueLag.keySet().retainAll(leaders);
            transactionPositions.keySet().removeIf(key -> !leaders.contains(key.group()) && !key.group().equals(metadata));
            int next = 0;
            while (next < leaders.size() && leaders.get(next).toString().compareTo(lastReclaimedGroup) <= 0) next++;
            long deadline = reclaimDeadline();
            for (int i = 0; i < leaders.size() && !closed.get() && System.nanoTime() < deadline; i++) {
                RaftGroupId group = leaders.get((next + i) % leaders.size());
                lastReclaimedGroup = group.toString();
                try { reclaimGroup(group, deadline, false); }
                catch (InterruptedException ex) { Thread.currentThread().interrupt(); return; }
                catch (Exception ex) {
                    reclaimFailed.increment();
                    log.debug("分片事务回收等待下次重试 group={}: {}", group, ex.toString());
                }
            }
        } finally {
            lastReclaimDurationMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);
            lastReclaimAtMs = System.currentTimeMillis();
            reclaimPermit.release();
        }
    }

    private TransactionMaintenanceJobs.Pass reclaimGroup(RaftGroupId group, long deadline, boolean manual) throws Exception {
        var diskBusy = hostMetrics.current().diskBusy();
        boolean pressure = !dataRequests.getQueue().isEmpty() || !writers.getQueue().isEmpty()
                || !writeParticipants.getQueue().isEmpty() || diskBusy != null && diskBusy >= 0.65;
        int limit = pressure ? Math.max(1, reclaimBatchSize / 4) : reclaimBatchSize;
        if (pressure) throttledShardPasses.increment();
        boolean indexed;
        if (manual) {
            indexed = TransactionEngine.TX_INDEX_COMPLETE.equals(maintenanceGet(group, TransactionEngine.indexProgressKey(false)));
        } else {
            int pages = pressure ? 1 : TRANSACTION_INDEX_PAGES_PER_ROUND;
            indexed = advanceTransactionIndex(group, TransactionEngine.indexProgressKey(false), false, pages, deadline);
            if (indexed && System.nanoTime() < deadline) {
                ByteString key = TransactionEngine.indexProgressKey(true);
                if (Boolean.getBoolean("cengyan.transaction_terminal_archive")) {
                    advanceTransactionIndex(group, key, true, pages, deadline);
                } else {
                    ByteString progress = maintenanceGet(group, key);
                    if (progress != null) maintenanceWrite(group, StorageGateway.batch("maintenance.tx-unindex-archive/" + java.util.UUID.randomUUID())
                            .addConditions(StorageGateway.condition(key, progress))
                            .addMutations(Mutation.newBuilder().setKey(key).setDelete(true)));
                }
            }
        }
        var pass = processTransactionIndex(group, false, limit, deadline);
        reclaimVisited.add(pass.visited());
        reclaimCompleted.add(pass.reclaimed());
        reclaimDeferred.add(pass.deferred());
        reclaimFailed.add(pass.failed());
        return new TransactionMaintenanceJobs.Pass(pass.visited(), pass.reclaimed(), pass.deferred(), pass.failed(),
                !indexed || pass.moreCandidates());
    }

    private void appendTransactionMaintenanceMetrics(ObjectNode metrics) {
        long now = System.currentTimeMillis(), oldestLag = 0;
        int sampled = 0;
        for (DueLag lag : dueLag.values()) {
            if (now - lag.sampledAtMs() > reclaimIntervalMs + reclaimIntervalMs + reclaimBudgetMs) continue;
            sampled++;
            if (lag.decidedAtMs() > 0) oldestLag = Math.max(oldestLag, versions.collectThrough(now) - lag.decidedAtMs());
        }
        metrics.put("reclaimIntervalMs", reclaimIntervalMs).put("reclaimBatchSize", reclaimBatchSize)
                .put("reclaimBudgetMs", reclaimBudgetMs).put("pendingVisited", pendingVisited.sum())
                .put("pendingResolved", pendingResolved.sum()).put("pendingFailed", pendingFailed.sum())
                .put("reclaimVisited", reclaimVisited.sum()).put("reclaimCompleted", reclaimCompleted.sum())
                .put("reclaimDeferred", reclaimDeferred.sum()).put("reclaimFailed", reclaimFailed.sum())
                .put("throttledShardPasses", throttledShardPasses.sum()).put("lastReclaimAtMs", lastReclaimAtMs)
                .put("lastReclaimDurationMs", lastReclaimDurationMs).put("dueShardsSampled", sampled);
        if (sampled > 0) metrics.put("oldestDueLagMs", oldestLag);
    }

    private ByteString maintenanceRead(RaftGroupId group, ReadKey key) throws Exception {
        var command = RaftClientRequest.newBuilder().setClientId(clientId).setServerId(node.server().getId()).setGroupId(group)
                .setCallId(calls.incrementAndGet()).setType(RaftClientRequest.readRequestType()).setTimeoutMs(5000)
                .setMessage(RocksStateMachine.message(key.toByteArray())).build();
        var reply = node.server().submitClientRequestAsync(command).get(5, TimeUnit.SECONDS);
        if (!reply.isSuccess()) throw new IOException("分片已失去事务维护读权限");
        return ByteString.copyFrom(reply.getMessage().getContent().toByteArray());
    }

    private ByteString maintenanceGet(RaftGroupId group, ByteString key) throws Exception {
        var value = StoredValue.parseFrom(maintenanceRead(group, ReadKey.newBuilder().setKey(key).build()));
        return value.getFound() ? value.getValue() : null;
    }

    private boolean maintenanceWrite(RaftGroupId group, WriteBatch.Builder batch) throws Exception {
        var command = RaftClientRequest.newBuilder().setClientId(clientId).setServerId(node.server().getId()).setGroupId(group)
                .setCallId(calls.incrementAndGet()).setType(RaftClientRequest.writeRequestType()).setTimeoutMs(5000)
                .setMessage(RocksStateMachine.message(batch.build().toByteArray())).build();
        var reply = node.server().submitClientRequestAsync(command).get(5, TimeUnit.SECONDS);
        if (!reply.isSuccess()) throw new IOException("分片已失去事务维护写权限");
        String code = BatchResult.parseFrom(reply.getMessage().getContent().toByteArray()).getCode();
        if (code.equals("WRITE_CONFLICT")) return false;
        if (!code.equals("OK")) throw new IOException("事务维护写入失败：" + code);
        return true;
    }

    private ScanPage transactionIndexPage(RaftGroupId group, ByteString prefix, ByteString after, int limit, boolean history) throws Exception {
        var read = ReadKey.newBuilder().setKey(prefix).setScan(true).setResumeTransactionIndex(true)
                .setAfterKey(after).setLimit(limit).setMaxBytes(1024 * 1024).setTransactionSummaries(history).build();
        var page = ScanPage.parseFrom(maintenanceRead(group, read));
        if (!page.getCursorId().isEmpty()) {
            try { maintenanceRead(group, ReadKey.newBuilder().setCloseCursor(true).setCursorId(page.getCursorId()).build()); }
            catch (Exception ignored) { /* The replica also expires abandoned cursors. */ }
        }
        return page;
    }

    private boolean advanceTransactionIndex(RaftGroupId group, ByteString key, boolean terminalOnly, int pages, long deadline) throws Exception {
        ByteString progress = maintenanceGet(group, key);
        for (int i = 0; i < pages && !closed.get() && System.nanoTime() < deadline; i++) {
            if (TransactionEngine.TX_INDEX_COMPLETE.equals(progress)) return true;
            var page = transactionIndexPage(group, TransactionEngine.TX_PREFIX, progress == null ? ByteString.EMPTY : progress, 256, true);
            var batch = StorageGateway.batch("maintenance.tx-index/" + java.util.UUID.randomUUID())
                    .addConditions(StorageGateway.condition(key, progress));
            for (var item : page.getEntriesList()) {
                var record = TransactionRecord.parseFrom(item.getValue());
                if (record.getFinalized() ? record.getDecidedAtMs() > 0 : !terminalOnly) {
                    batch.addMutations(TransactionEngine.indexEntry(record));
                }
            }
            var next = page.getMore() ? page.getLastKey() : TransactionEngine.TX_INDEX_COMPLETE;
            batch.addMutations(TransactionEngine.put(key, next));
            if (!maintenanceWrite(group, batch)) return false;
            progress = next;
            transactionIndexPages.increment();
        }
        return TransactionEngine.TX_INDEX_COMPLETE.equals(progress);
    }

    private TransactionMaintenanceJobs.Pass processTransactionIndex(RaftGroupId group, boolean pending, int limit, long deadline) throws Exception {
        if (closed.get() || System.nanoTime() >= deadline) return new TransactionMaintenanceJobs.Pass(0, 0, 0, 0, true);
        ByteString prefix = pending ? TransactionEngine.TX_PENDING_PREFIX : TransactionEngine.TX_DUE_PREFIX;
        var key = new MaintenanceIndex(group, prefix);
        var after = transactionPositions.getOrDefault(key, ByteString.EMPTY);
        var page = transactionIndexPage(group, prefix, after, limit + 1, false);
        transactionIndexPages.increment();
        long now = System.currentTimeMillis();
        long cutoff = versions.collectThrough(now);
        int visited = 0, complete = 0, deferred = 0, failed = 0;
        boolean more = page.getMore();
        for (var item : page.getEntriesList()) {
            if (!pending && dueTimestamp(item.getKey()) > cutoff) {
                more = false;
                break;
            }
            if (closed.get() || System.nanoTime() >= deadline || visited == limit) {
                more = true;
                break;
            }
            transactionPositions.put(key, item.getKey());
            visited++;
            try {
                String id = item.getValue().toStringUtf8();
                ByteString raw = maintenanceGet(group, TransactionEngine.transactionKey(id));
                TransactionRecord record = raw == null ? null : TransactionRecord.parseFrom(raw);
                boolean handled;
                if (record == null || pending == record.getFinalized()) {
                    handled = maintenanceWrite(group, StorageGateway.batch("maintenance.tx-unindex/" + java.util.UUID.randomUUID())
                            .addConditions(StorageGateway.condition(item.getKey(), item.getValue()))
                            .addMutations(Mutation.newBuilder().setKey(item.getKey()).setDelete(true)));
                } else if (pending && TransactionEngine.acquire(id)) {
                    try { handled = transactions.resume(record).getFinalized(); }
                    finally { TransactionEngine.release(id); }
                } else handled = !pending && versions.collect(record, now);
                if (handled) complete++;
                else deferred++;
            } catch (Exception ex) {
                if (ex instanceof InterruptedException interrupted) throw interrupted;
                failed++;
                log.debug("待办事务将在下一次遍历时重试：{}", ex.toString());
            }
        }
        if (!more) transactionPositions.remove(key);
        if (!pending && !closed.get() && System.nanoTime() < deadline) {
            var head = transactionIndexPage(group, prefix, ByteString.EMPTY, 1, false);
            long time = head.getEntriesCount() == 0 ? 0 : dueTimestamp(head.getEntries(0).getKey());
            dueLag.put(group, new DueLag(time, System.currentTimeMillis()));
            more |= time > 0 && time <= cutoff;
        }
        return new TransactionMaintenanceJobs.Pass(visited, complete, deferred, failed, more);
    }

    private static long dueTimestamp(ByteString key) {
        int start = TransactionEngine.TX_DUE_PREFIX.size();
        return Long.parseLong(key.substring(start, start + 19).toStringUtf8());
    }

    private void recoverLegacyTransactions(RaftGroupId groupId) throws Exception {
        var read = ReadKey.newBuilder().setKey(TransactionEngine.TX_PREFIX).setScan(true).setLimit(100).setMaxBytes(7 * 1024 * 1024).build();
        ByteString after = ByteString.EMPTY;
        String cursor = "";
        do {
            if (closed.get()) return;
            var request = RaftClientRequest.newBuilder().setClientId(clientId).setServerId(node.server().getId()).setGroupId(groupId)
                    .setCallId(calls.incrementAndGet()).setType(RaftClientRequest.readRequestType()).setTimeoutMs(5000)
                    .setMessage(RocksStateMachine.message(read.toBuilder().setAfterKey(after).setCursorId(cursor).build().toByteArray())).build();
            var reply = node.server().submitClientRequestAsync(request).get(5, TimeUnit.SECONDS);
            if (!reply.isSuccess()) break;
            ScanPage page = ScanPage.parseFrom(reply.getMessage().getContent().toByteArray());
            legacyTransactionRecoveryPages.increment();
            for (var row : page.getEntriesList()) {
                TransactionRecord record = TransactionRecord.parseFrom(row.getValue());
                if (!record.getFinalized() && TransactionEngine.acquire(record.getPlan().getTransactionId())) {
                    try { transactions.resume(record); }
                    finally { TransactionEngine.release(record.getPlan().getTransactionId()); }
                }
                else if (record.getPlan().getParticipantsCount() > 0) versions.collect(record, System.currentTimeMillis());
            }
            if (!page.getMore()) break;
            after = page.getLastKey();
            cursor = page.getCursorId();
        } while (!closed.get());
        ByteString gcAfter = ByteString.EMPTY;
        String gcCursor = "";
        do {
            if (closed.get()) return;
            var request = RaftClientRequest.newBuilder().setClientId(clientId).setServerId(node.server().getId()).setGroupId(groupId)
                    .setCallId(calls.incrementAndGet()).setType(RaftClientRequest.readRequestType()).setTimeoutMs(5000)
                    .setMessage(RocksStateMachine.message(ReadKey.newBuilder().setKey(TransactionEngine.TX_GC_PREFIX).setScan(true)
                            .setLimit(100).setMaxBytes(1024 * 1024).setAfterKey(gcAfter).setCursorId(gcCursor).build().toByteArray())).build();
            var reply = node.server().submitClientRequestAsync(request).get(5, TimeUnit.SECONDS);
            if (!reply.isSuccess()) break;
            ScanPage page = ScanPage.parseFrom(reply.getMessage().getContent().toByteArray());
            for (var row : page.getEntriesList()) versions.collect(TransactionRecord.parseFrom(row.getValue()), System.currentTimeMillis());
            if (!page.getMore()) break;
            gcAfter = page.getLastKey();
            gcCursor = page.getCursorId();
        } while (!closed.get());
    }

    private void recoverDeletes(RaftGroupId groupId) throws Exception {
        ByteString deleteAfter = ByteString.EMPTY;
        String deleteCursor = "";
        do {
            if (closed.get()) return;
            var request = RaftClientRequest.newBuilder().setClientId(clientId).setServerId(node.server().getId()).setGroupId(groupId)
                    .setCallId(calls.incrementAndGet()).setType(RaftClientRequest.readRequestType()).setTimeoutMs(5000)
                    .setMessage(RocksStateMachine.message(ReadKey.newBuilder().setKey(TransactionEngine.text("__delete/")).setScan(true)
                            .setLimit(100).setMaxBytes(4 * 1024 * 1024).setAfterKey(deleteAfter).setCursorId(deleteCursor).build().toByteArray())).build();
            var reply = node.server().submitClientRequestAsync(request).get(5, TimeUnit.SECONDS);
            if (!reply.isSuccess()) break;
            ScanPage page = ScanPage.parseFrom(reply.getMessage().getContent().toByteArray());
            for (var row : page.getEntriesList()) {
                DeleteTask task = DeleteTask.parseFrom(row.getValue());
                if (!task.getCompleted()) {
                    long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(Math.min(versionReadProtectionMs, 1_800_000));
                    try (var budget = StorageGateway.budget(Long.MAX_VALUE, closed::get, deadline)) {
                        new DistributedGraph(gateway).resumeDelete(task);
                    }
                }
            }
            if (!page.getMore()) break;
            deleteAfter = page.getLastKey();
            deleteCursor = page.getCursorId();
        } while (!closed.get());
    }
    private void cleanupIdempotency(org.apache.ratis.protocol.RaftGroupId groupId) throws Exception {
        ByteString after = ByteString.EMPTY; String cursor = "";
        final long cutoff = System.currentTimeMillis();
        do {
            ReadKey scan = ReadKey.newBuilder().setScan(true).setScanIdempotency(true).setAfterKey(after).setCursorId(cursor)
                    .setLimit(256).setMaxBytes(1024 * 1024).build();
            var request = RaftClientRequest.newBuilder().setClientId(clientId).setServerId(node.server().getId()).setGroupId(groupId)
                    .setCallId(calls.incrementAndGet()).setType(RaftClientRequest.readRequestType()).setTimeoutMs(5000)
                    .setMessage(RocksStateMachine.message(scan.toByteArray())).build();
            var reply = node.server().submitClientRequestAsync(request).get(5, TimeUnit.SECONDS);
            if (!reply.isSuccess()) return;
            ScanPage page = ScanPage.parseFrom(reply.getMessage().getContent().toByteArray());
            var purge = StorageGateway.batch("maintenance.purge/" + java.util.UUID.randomUUID()).setPurgeBeforeMs(cutoff);
            for (var item : page.getEntriesList()) {
                IdempotencyRecord record = IdempotencyRecord.parseFrom(item.getValue());
                String id = item.getKey().toStringUtf8();
                // 活跃事务的子操作不得因 TTL 清掉。事务记录清理另有生命周期，当前保守保留其子操作。
                if (record.getExpiresAtMs() <= cutoff && !id.startsWith("tx.") && !id.startsWith("schema.") && !id.startsWith("delete.")) purge.addPurgeRequestIds(id);
            }
            if (purge.getPurgeRequestIdsCount() > 0) {
                var command = RaftClientRequest.newBuilder().setClientId(clientId).setServerId(node.server().getId()).setGroupId(groupId)
                        .setCallId(calls.incrementAndGet()).setType(RaftClientRequest.writeRequestType()).setTimeoutMs(5000)
                        .setMessage(RocksStateMachine.message(purge.build().toByteArray())).build();
                var removed = node.server().submitClientRequestAsync(command).get(5, TimeUnit.SECONDS);
                if (!removed.isSuccess()) return;
            }
            if (!page.getMore()) break; after = page.getLastKey(); cursor = page.getCursorId();
        } while (!closed.get());
    }

    private void addGroup(RpcRequest request) throws IOException {
        var spec = DataGroupSpec.parseFrom(request.getBody());
        var group = raftGroup(spec);
        try { node.addGroup(group); }
        catch (IllegalArgumentException ex) {
            if (!staleReplica(spec)) throw ex;
            node.detachDataGroup(group.getGroupId());
            dropCleanup.wake();
            node.addGroup(group);
        }
    }

    private RaftGroup raftGroup(DataGroupSpec spec) {
        if (spec.getMembersCount() < 1) throw new IllegalArgumentException("Data Group 成员不能为空");
        var peers = new ArrayList<RaftPeer>();
        var ids = new java.util.HashSet<String>();
        var raftAddresses = new java.util.HashSet<java.net.InetSocketAddress>();
        var rpcAddresses = new java.util.HashSet<java.net.InetSocketAddress>();
        var allNodes = new java.util.ArrayList<>(spec.getMembersList()); allNodes.addAll(spec.getLearnersList());
        for (var member : allNodes) {
            if (!config.clusterId().equals(member.getClusterId()) || member.getRole() != NodeRole.STORAGE
                    || !member.getNodeId().matches("[A-Za-z0-9_-]+") || !ids.add(member.getNodeId())) throw new IllegalArgumentException("Data Group 成员无效");
            var raft = new java.net.InetSocketAddress(member.getRaft().getHost(), member.getRaft().getPort());
            var address = new java.net.InetSocketAddress(member.getRpc().getHost(), member.getRpc().getPort());
            if (raft.getPort() < 1 || address.getPort() < 1 || member.getRaft().getHost().isBlank()
                    || member.getRpc().getHost().isBlank() || !raftAddresses.add(raft) || !rpcAddresses.add(address)) {
                throw new IllegalArgumentException("成员地址无效或重复");
            }
            if (member.getNodeId().equals(config.nodeId())
                    && (!raft.equals(config.raftAddress()) || !address.equals(config.rpcAddress()))) {
                throw new IllegalArgumentException("本节点 Data Group 地址与实际配置不一致");
            }
            peers.add(raftPeer(member, spec.getLearnersList().contains(member)));
        }
        if (!ids.contains(config.nodeId())) throw new IllegalArgumentException("Data Group 不包含本节点");
        return RaftGroup.valueOf(GroupIds.data(config.clusterId(), spec.getGraphId(), spec.getPartId()), peers);
    }

    /** 新增副本任务（还在加入阶段）要把本节点加进来，而本节点不在任务开始前的成员里。 */
    private boolean staleReplica(DataGroupSpec spec) {
        if (spec.getControlTaskId().isBlank()) return false;
        ByteString bytes = gateway.get(0, 0, TransactionEngine.text("tasks/replica/" + spec.getControlTaskId()));
        if (bytes == null) return false;
        try {
            ReplicaTask task = ReplicaTask.parseFrom(bytes);
            return task.getStage().equals("CREATED") && task.getBefore().getGraphId() == spec.getGraphId() && task.getBefore().getPartId() == spec.getPartId()
                    && task.getBefore().getMembersList().stream().noneMatch(m -> m.getNodeId().equals(config.nodeId()))
                    && task.getAfter().getMembersList().stream().anyMatch(m -> m.getNodeId().equals(config.nodeId()));
        } catch (com.google.protobuf.InvalidProtocolBufferException ex) { return false; }
    }

    /** 删掉节点后清掉排空、描述和离线标记，同名节点才能再次加入并接收副本。 */
    private void clearNodeMarkers(String nodeId) {
        for (String prefix : java.util.List.of("nodes/draining/", "nodes/descriptor/", "health/offline/")) {
            ByteString key = TransactionEngine.text(prefix + nodeId);
            ByteString current = gateway.get(0, 0, key);
            if (current == null) continue;
            try {
                gateway.write(0, 0, StorageGateway.batch("node.forget/" + nodeId + "/" + prefix)
                        .addConditions(StorageGateway.condition(key, current))
                        .addMutations(Mutation.newBuilder().setKey(key).setDelete(true)).build());
            } catch (ClusterException ex) {
                if (!ex.code().equals("WRITE_CONFLICT")) throw ex;
            }
        }
    }

    private void removeGroup(RpcRequest request) throws IOException {
        DataGroupSpec spec = DataGroupSpec.parseFrom(request.getBody());
        if (spec.getGraphId() <= 0 || spec.getPartId() < 0) throw new IllegalArgumentException("Data Group 身份无效");
        if (!dropCleanup.graphDropped(spec.getGraphId())) throw new ClusterException("GRAPH_STATE", "只能清理已经删除的图");
        // 只卸下 Group 并改名。清空文件由后台立刻继续，避免这次 RPC 被大目录拖超时。
        node.detachDataGroup(GroupIds.data(config.clusterId(), spec.getGraphId(), spec.getPartId()));
    }
    private static RaftPeer raftPeer(Node member, boolean learner) {
        return RaftPeer.newBuilder().setId(member.getNodeId())
                .setAddress(new java.net.InetSocketAddress(member.getRaft().getHost(), member.getRaft().getPort()))
                .setClientAddress(new java.net.InetSocketAddress(member.getRpc().getHost(), member.getRpc().getPort()))
                .setStartupRole(learner ? org.apache.ratis.proto.RaftProtos.RaftPeerRole.LISTENER : org.apache.ratis.proto.RaftProtos.RaftPeerRole.FOLLOWER).build();
    }

    private RpcResponse notLeader(DivisionInfo info, java.util.Collection<RaftPeer> peers) {
        var response = RpcResponse.newBuilder().setCode("NOT_LEADER").setMessage("请更新分片 Leader 路由");
        var leader = info.getLeaderId();
        var hint = LeaderHint.newBuilder().setTerm(info.getCurrentTerm());
        if (leader != null) {
            hint.setNodeId(leader.toString());
            for (var peer : peers) if (peer.getId().equals(leader) && peer.getClientAddress() != null) {
                var address = StorageConfig.endpoint(peer.getClientAddress());
                hint.setRpc(Endpoint.newBuilder().setHost(address.getHostString()).setPort(address.getPort()));
            }
        }
        return response.setLeaderHint(hint).build();
    }

    private static RpcResponse response(String code, String message, ByteString body) {
        return RpcResponse.newBuilder().setCode(code).setMessage(message).setBody(body).build();
    }

    public static void main(String[] args) throws Exception {
        if (args.length != 1) throw new IllegalArgumentException("用法：java -jar cengyan-storage.jar storage.properties");
        Path configFile = Path.of(args[0]).toAbsolutePath();
        String invocation = System.getenv().getOrDefault("INVOCATION_ID", "");
        StorageServer server = new StorageServer(StorageConfig.load(configFile), invocation,
                cleanPreviousInvocation(configFile, invocation));
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            try { server.close(); } catch (IOException ex) { System.err.println("Storage 关闭失败：" + ex.getMessage()); }
        }, "storage-shutdown"));
        new CountDownLatch(1).await();
    }

    private static String cleanPreviousInvocation(Path configFile, String invocation) {
        if (invocation.isEmpty()) return "";
        Path file = configFile.resolveSibling("storage-stop.result");
        try {
            if (!Files.isRegularFile(file, java.nio.file.LinkOption.NOFOLLOW_LINKS) || Files.size(file) > 256) return "";
            return cleanInvocation(Files.readString(file), invocation);
        } catch (IOException ex) {
            return "";
        }
    }

    static String cleanInvocation(String record, String current) {
        String[] values = record.strip().split(" ", -1);
        if (values.length != 4 || !values[0].matches("[0-9a-f]{32}") || values[0].equals(current)) return "";
        if ((values[1].equals("success") && (values[2].equals("exited") && values[3].equals("0")
                || values[2].equals("killed") && values[3].equals("TERM")))
                || ((values[1].equals("success") || values[1].equals("exit-code"))
                        && values[2].equals("exited") && values[3].equals("143"))) return values[0];
        return "";
    }

    private void requireMaintenance(String maintenanceId) {
        if (!maintenanceId.matches("[0-9a-f-]{36}") || !maintenanceGate.current(maintenanceId))
            throw new ClusterException("CLUSTER_MAINTENANCE", "计划重启需要当前维护会话");
    }

    private void awaitWriteDrain() throws InterruptedException {
        long limit = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
        while (java.util.stream.Stream.of(writers, writeParticipants, importRequests)
                .anyMatch(pool -> pool.getActiveCount() > 0 || !pool.getQueue().isEmpty())) {
            if (System.nanoTime() - limit >= 0) throw new ClusterException("BUSY", "写入或导入尚未排空");
            Thread.sleep(50);
        }
    }

    private PreparedRestart validRestart() {
        PreparedRestart prepared = preparedRestart;
        if (prepared == null || System.nanoTime() - prepared.deadline() >= 0) return null;
        try { return maintenanceGate.current(prepared.maintenanceId()) ? prepared : null; }
        catch (RuntimeException ex) {
            log.warn("无法确认计划重启维护状态 node={} cause={}", config.nodeId(), ex.toString());
            return null;
        }
    }

    @Override public void close() throws IOException {
        if (!closed.compareAndSet(false, true)) return;
        PreparedRestart planned = validRestart();
        if (planned != null) node.beginPlannedStop();
        hostMetrics.close();
        if (dropCleanup != null) dropCleanup.close();
        rpc.close();
        maintenance.shutdownNow();
        joining.shutdownNow();
        recovery.shutdownNow();
        recoveryWorkers.shutdownNow();
        reclaim.shutdownNow();
        topologyRecovery.shutdownNow();
        reconfigurations.values().forEach(Reconfiguration::cancel);
        reconfigurers.shutdownNow();
        topologyWorkers.shutdownNow();
        coordinators.shutdownNow();
        writers.shutdownNow();
        writeParticipants.shutdownNow();
        dataRequests.shutdownNow();
        replicaRequests.shutdownNow();
        metadataRequests.shutdownNow();
        importRequests.shutdownNow();
        opsRequests.shutdownNow();
        metricsRequests.shutdownNow();
        admission.shutdownNow();
        boolean workersStopped = true;
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
        try {
            var pools = java.util.List.of(maintenance, recovery, recoveryWorkers, reclaim, topologyRecovery, topologyWorkers,
                    coordinators, writers, writeParticipants, dataRequests, replicaRequests, metadataRequests,
                    importRequests, opsRequests, metricsRequests, admission);
            for (var pool : pools) {
                long wait = planned == null ? TimeUnit.SECONDS.toNanos(10) : Math.max(0, deadline - System.nanoTime());
                workersStopped &= pool.awaitTermination(wait, TimeUnit.NANOSECONDS);
            }
            if (planned != null) {
                workersStopped &= joining.awaitTermination(Math.max(0, deadline - System.nanoTime()), TimeUnit.NANOSECONDS);
                workersStopped &= reconfigurers.awaitTermination(Math.max(0, deadline - System.nanoTime()), TimeUnit.NANOSECONDS);
            }
        } catch (InterruptedException ex) { workersStopped = false; Thread.currentThread().interrupt(); }
        gateway.close();
        if (planned != null && !workersStopped) log.warn("计划停机后台任务未全部结束，将使用常规恢复 node={}", config.nodeId());
        if (planned == null || !workersStopped) node.close();
        else node.closePlanned(planned.maintenanceId(), maintenanceGate.bootId(), invocation, planned.applied());
    }

    private static ThreadPoolExecutor writePool(int threads, String name) {
        return new ThreadPoolExecutor(threads, threads, 0, TimeUnit.MILLISECONDS,
                new ArrayBlockingQueue<>(2048), task -> {
                    Thread thread = new Thread(task, name); thread.setDaemon(true); return thread;
                }, new ThreadPoolExecutor.AbortPolicy());
    }
}

