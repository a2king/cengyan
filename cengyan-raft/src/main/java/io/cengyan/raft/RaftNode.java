package io.cengyan.raft;

import org.apache.ratis.client.RaftClient;
import org.apache.ratis.conf.RaftProperties;
import org.apache.ratis.protocol.*;
import org.apache.ratis.retry.RetryPolicies;
import org.apache.ratis.server.RaftServer;
import org.apache.ratis.server.protocol.TermIndex;
import org.apache.ratis.server.storage.RaftStorage;
import org.apache.ratis.util.TimeDuration;
import java.io.IOException;
import java.nio.channels.FileChannel;
import java.nio.file.*;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Properties;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;

/** 一台机器的 Multi-Raft 宿主，不打开其它节点的数据目录。 */
public final class RaftNode implements AutoCloseable {
    private static final java.util.logging.Logger LOG = java.util.logging.Logger.getLogger(RaftNode.class.getName());
    private final String clusterId;
    private final Path storageRoot;
    private final RaftGroupId metadataGroupId;
    private final RaftServer server;
    private final RaftProperties properties;
    /** 客户端请求用的配置：节点间请求超时调大了，客户端仍按 Ratis 默认超时换节点重试。 */
    private final RaftProperties clientProperties;
    private final FileChannel ownerChannel;
    private final java.nio.channels.FileLock ownerLock;
    private final ConcurrentHashMap<RaftGroupId, RocksStateMachine> machines = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<RaftGroupId, Path> bootstrapCheckpoints = new ConcurrentHashMap<>();
    private final java.util.Set<RaftGroupId> electionsPaused = ConcurrentHashMap.newKeySet();
    private final java.util.concurrent.ExecutorService snapshotSealer = new java.util.concurrent.ThreadPoolExecutor(
            1, 1, 0, TimeUnit.MILLISECONDS, new java.util.concurrent.SynchronousQueue<>(), task -> {
                Thread thread = new Thread(task, "raft-snapshot-sealer");
                thread.setDaemon(true);
                return thread;
            });

    public RaftNode(String clusterId, String nodeId, String host, int port, Path directory,
                    RaftGroup bootstrapGroup, RaftSettings settings) throws IOException {
        this(clusterId, nodeId, host, port, directory, bootstrapGroup, settings, false);
    }
    public RaftNode(String clusterId, String nodeId, String host, int port, Path directory,
                    RaftGroup bootstrapGroup, RaftSettings settings, boolean metadataOnly) throws IOException {
        this(clusterId, nodeId, host, port, directory, bootstrapGroup, settings, metadataOnly, host);
    }

    /**
     * 创建 Raft 节点，host 用于成员通告，bindHost 只用于本地监听。
     * 两者分开后可以监听所有网卡，同时让其它节点连接固定的可达地址。
     */
    public RaftNode(String clusterId, String nodeId, String host, int port, Path directory,
                    RaftGroup bootstrapGroup, RaftSettings settings, boolean metadataOnly, String bindHost) throws IOException {
        this(clusterId, nodeId, host, port, directory, bootstrapGroup, settings, metadataOnly, bindHost, "");
    }

    public RaftNode(String clusterId, String nodeId, String host, int port, Path directory,
                    RaftGroup bootstrapGroup, RaftSettings settings, boolean metadataOnly, String bindHost,
                    String cleanPreviousInvocation) throws IOException {
        this.clusterId = clusterId;
        this.storageRoot = directory.toAbsolutePath().normalize();
        this.metadataGroupId = bootstrapGroup.getGroupId();
        if (clusterId == null || clusterId.isBlank() || nodeId == null || nodeId.isBlank()
                || host == null || host.isBlank() || bindHost == null || bindHost.isBlank() || port < 1 || port > 65535) {
            throw new IllegalArgumentException("Raft 节点身份或地址无效");
        }
        if (bootstrapGroup.getPeer(RaftPeerId.valueOf(nodeId)) == null) {
            throw new IllegalArgumentException("Bootstrap 成员不包含本节点");
        }
        Path root = storageRoot;
        verifyIdentity(root, clusterId, nodeId, bootstrapGroup.getGroupId());
        ownerChannel = FileChannel.open(root.resolve("storage-process.lock"), StandardOpenOption.CREATE, StandardOpenOption.WRITE);
        try {
            ownerLock = ownerChannel.tryLock();
            if (ownerLock == null) throw new IOException("Storage 数据目录已被其他进程使用");
        } catch (IOException | RuntimeException ex) { ownerChannel.close(); throw ex; }
        try {
        var restartReceipts = PlannedRestartReceipt.consume(root, cleanPreviousInvocation, clusterId, nodeId);
        // 上次进程没清完的已删除 Group，先改名再启动，避免 Ratis 把它重新打开。
        relocatePending(root);
        if (metadataOnly && Files.exists(root.resolve("raft"))) {
            // Storage owns this root. Metadata is retained; former Data groups are explicitly invalidated.
            try (var groups = Files.list(root.resolve("raft"))) {
                for (Path group : groups.toList()) {
                    String name = group.getFileName().toString();
                    if (name.equalsIgnoreCase(bootstrapGroup.getGroupId().getUuid().toString())) continue;
                    try { java.util.UUID.fromString(name); }
                    catch (IllegalArgumentException ignored) { continue; }
                    deleteDataDirectory(group);
                }
            }
        }
        properties = settings.properties(root.resolve("raft"), bindHost, port);
        clientProperties = new RaftProperties(properties);
        org.apache.ratis.client.RaftClientConfigKeys.Rpc.setRequestTimeout(clientProperties, RaftSettings.CLIENT_REQUEST_TIMEOUT);
        Properties operations = new Properties();
        if (Files.exists(root.resolve("operations.properties"))) {
            try (var input = Files.newInputStream(root.resolve("operations.properties"))) { operations.load(input); }
        }
        long snapshotRate = Long.parseLong(operations.getProperty("background_bytes_per_second", "67108864"));
        if (snapshotRate < 1) throw new IOException("快照带宽配置必须为正数");
        boolean asyncSnapshotSeal = Boolean.parseBoolean(operations.getProperty("async_snapshot_seal", "false"));
        server = RaftServer.newBuilder().setServerId(RaftPeerId.valueOf(nodeId))
                .setGroup(bootstrapGroup).setProperties(properties).setOption(RaftStorage.StartupOption.RECOVER)
                .setStateMachineRegistry(id -> {
                    if (metadataOnly && !id.equals(bootstrapGroup.getGroupId())) throw new IllegalStateException("重建模式禁止打开 Data Raft Group");
                    return machines.computeIfAbsent(id, ignored -> {
                        boolean data = !id.equals(metadataGroupId);
                        var receipt = data && bootstrapCheckpoints.get(id) == null
                                ? restartReceipts.get(id.getUuid().toString()) : null;
                        var machine = new RocksStateMachine(snapshotRate, bootstrapCheckpoints.get(id),
                                data && asyncSnapshotSeal ? snapshotSealer : null);
                        if (receipt != null) machine.plannedStartup(receipt, snapshotSealer);
                        return machine;
                    });
                }).build();
        try { server.start(); }
        catch (IOException | RuntimeException ex) {
            try { server.close(); } catch (IOException cleanup) { ex.addSuppressed(cleanup); }
            throw ex;
        }
        } catch (IOException | RuntimeException ex) { snapshotSealer.shutdownNow(); ownerLock.release(); ownerChannel.close(); throw ex; }
    }

    private static void verifyIdentity(Path directory, String cluster, String node, RaftGroupId controlGroup) throws IOException {
        Files.createDirectories(directory);
        Path identity = directory.resolve("node.properties");
        if (Files.exists(identity)) {
            Properties stored = new Properties();
            try (var input = Files.newInputStream(identity)) { stored.load(input); }
            if (!cluster.equals(stored.getProperty("cluster_id")) || !node.equals(stored.getProperty("node_id"))
                    || !controlGroup.getUuid().toString().equals(stored.getProperty("control_group"))) {
                throw new IOException("数据目录属于其它集群、节点或控制 Group，拒绝启动");
            }
            return;
        }
        Properties data = new Properties();
        data.setProperty("cluster_id", cluster);
        data.setProperty("node_id", node);
        data.setProperty("control_group", controlGroup.getUuid().toString());
        Path temp = Files.createTempFile(directory, "identity-", ".tmp");
        try {
            try (var output = Files.newOutputStream(temp)) { data.store(output, "Cengyan Raft node identity v1"); }
            try (var channel = FileChannel.open(temp, StandardOpenOption.WRITE)) { channel.force(true); }
            Files.move(temp, identity, StandardCopyOption.ATOMIC_MOVE);
        } finally { Files.deleteIfExists(temp); }
    }

    /** 管理 API 必须由 Metadata 中的持久化任务调用，不能自行决定副本归属。 */
    public synchronized void addGroup(RaftGroup group) throws IOException {
        for (var existing : server.getGroupIds()) {
            if (existing.equals(group.getGroupId())) {
                // 同一任务重试允许幂等返回，但不能用 addGroup 偷换已有 Group 成员。
                var actual = server.getDivision(existing).getRaftConf().getAllPeers();
                if (!new java.util.HashSet<>(actual).equals(new java.util.HashSet<>(group.getPeers()))) {
                    throw new IllegalArgumentException("已存在 Group 的成员不同，必须使用 Raft 成员变更协议");
                }
                return;
            }
        }
        try (var client = client(group)) {
            var reply = client.getGroupManagementApi(server.getId()).add(group, true);
            if (!reply.isSuccess()) throw new IOException("创建 Data Raft Group 失败：" + reply.getException());
        }
    }

    public synchronized void addGroupFromCheckpoint(RaftGroup group, Path checkpoint) throws IOException {
        RaftGroupId id = group.getGroupId();
        if (hosts(id) || dataDirectoryPresent(id)) throw new IOException("checkpoint 引导要求目标分片尚未创建");
        bootstrapCheckpoints.put(id, checkpoint);
        try { addGroup(group); }
        finally { bootstrapCheckpoints.remove(id); }
    }

    public long untrustedReplicaCount() {
        return machines.entrySet().stream().filter(entry -> !entry.getKey().equals(metadataGroupId)
                && entry.getValue().isUntrusted()).count();
    }

    public void pauseUntrustedElections() {
        machines.forEach((id, machine) -> {
            if (id.equals(metadataGroupId) || !machine.isUntrusted() || !electionsPaused.add(id)) return;
            try {
                var division = server.getDivision(id);
                try (var client = client(division.getGroup())) {
                    if (client.getLeaderElectionManagementApi(server.getId()).pause().isSuccess()) return;
                }
            } catch (IOException | RuntimeException ignored) {
                // 本地 RPC 未就绪时下一轮再试。状态机已拒绝读写。
            }
            electionsPaused.remove(id);
        });
    }

    public RaftClient client(RaftGroup group) {
        return RaftClient.newBuilder().setRaftGroup(group).setProperties(clientProperties)
                .setRetryPolicy(RetryPolicies.retryUpToMaximumCountWithFixedSleep(30,
                        TimeDuration.valueOf(100, TimeUnit.MILLISECONDS))).build();
    }

    /**
     * 成员变更用的客户端：Ratis 要先把新成员追平才确认，大分片可能要几十分钟。一直重试（同一请求号，服务端去重），
     * 由调用方关闭客户端来取消。
     */
    public RaftClient patientClient(RaftGroup group) {
        return RaftClient.newBuilder().setRaftGroup(group).setProperties(clientProperties)
                .setRetryPolicy(RetryPolicies.retryForeverWithSleep(TimeDuration.valueOf(1, TimeUnit.SECONDS))).build();
    }

    /** 先拒绝这个分片上新的导入和查询，再进入卸下。重复调用没有副作用。 */
    public void prepareDrop(RaftGroupId groupId) throws IOException {
        if (groupId == null) return;
        RocksStateMachine machine = machines.get(groupId);
        if (machine == null && hosts(groupId)) {
            var stateMachine = server.getDivision(groupId).getStateMachine();
            if (stateMachine instanceof RocksStateMachine rocks) machine = rocks;
        }
        if (machine != null) machine.beginDrop();
    }

    /**
     * 卸下本机 Data Group，并把目录改名为 {@code raft/dropped-<uuid>}。
     * 先拒绝新的导入和查询，再关闭状态机，等文件句柄放开后才改名。改名不等待清空文件。
     * 调用方必须已经把图标记为 DROPPED。整图删除不等 Schema 租约。
     * @return 等待后台删除的隔离目录；本机没有这份数据时为空
     */
    public synchronized Optional<Path> detachDataGroup(RaftGroupId groupId) throws IOException {
        if (groupId == null || groupId.equals(metadataGroupId) || groupId.equals(GroupIds.compute(clusterId))) {
            throw new IllegalArgumentException("拒绝删除 Metadata 或 Compute Group");
        }
        RocksStateMachine machine = machines.get(groupId);
        prepareDrop(groupId);
        if (machine == null && hosts(groupId)) {
            var stateMachine = server.getDivision(groupId).getStateMachine();
            if (stateMachine instanceof RocksStateMachine rocks) machine = rocks;
        }
        if (hosts(groupId)) {
            var division = server.getDivision(groupId);
            // 已被移出这个分片的节点，本地配置里没有自己；请求发给本机，所以总要带上本机。
            var peers = new ArrayList<>(division.getRaftConf().getAllPeers());
            if (peers.stream().noneMatch(peer -> peer.getId().equals(server.getId()))) peers.add(server.getPeer());
            var group = RaftGroup.valueOf(groupId, peers);
            try (var client = client(group)) {
                // 两个 false：关闭状态机并从 Server 摘除，不在这次调用里递归删文件。
                var reply = client.getGroupManagementApi(server.getId()).remove(groupId, false, false);
                if (!reply.isSuccess() && !String.valueOf(reply.getException()).contains("not found")) {
                    throw new IOException("卸载本地 Raft Group 失败：" + reply.getException());
                }
            }
        }
        if (!hosts(groupId)) {
            electionsPaused.remove(groupId);
            machines.remove(groupId);
            if (machine != null) {
                try { machine.close(); }
                catch (RuntimeException ignored) { /* Ratis 已经关闭过这份状态机。 */ }
            }
        }
        return quarantine(groupId);
    }

    public boolean hosts(RaftGroupId groupId) {
        return java.util.stream.StreamSupport.stream(server.getGroupIds().spliterator(), false).anyMatch(groupId::equals);
    }

    public boolean dataDirectoryPresent(RaftGroupId groupId) {
        return Files.exists(liveDirectory(groupId), LinkOption.NOFOLLOW_LINKS);
    }

    /** 已被改名、Ratis 不会在启动时重新打开的数据目录。 */
    public List<Path> quarantinedDirectories() throws IOException {
        Path raftRoot = raftRoot();
        if (!Files.isDirectory(raftRoot)) return List.of();
        List<Path> found = new ArrayList<>();
        try (var children = Files.list(raftRoot)) {
            for (Path child : children.toList()) {
                String name = child.getFileName().toString();
                if (!name.startsWith("dropped-") || Files.isSymbolicLink(child)) continue;
                Path normalized = child.toAbsolutePath().normalize();
                if (normalized.getParent().equals(raftRoot)) found.add(normalized);
            }
        }
        Path pending = storageRoot.resolve("drop-pending");
        if (Files.isDirectory(pending)) {
            try (var marks = Files.list(pending)) {
                for (Path mark : marks.toList()) {
                    if (Files.isSymbolicLink(mark)) continue;
                    String name = mark.getFileName().toString();
                    try { UUID.fromString(name); }
                    catch (IllegalArgumentException ex) { continue; }
                    Path live = raftRoot.resolve(name).normalize();
                    if (!raftRoot.equals(live.getParent()) || Files.isSymbolicLink(live) || !Files.isDirectory(live)) continue;
                    if (hosts(RaftGroupId.valueOf(UUID.fromString(name)))) continue;
                    found.add(live);
                }
            }
        }
        return found;
    }

    /** 立刻清空一个已关闭的隔离目录。{@code stop} 为真时保留剩余文件，下次继续。 */
    public void deleteQuarantined(Path directory, BooleanSupplier stop) throws IOException, InterruptedException {
        deleteQuarantined(directory, stop, Long.MAX_VALUE);
    }

    /**
     * 删除已卸载目录。删除文件只改元数据，不读写文件内容，所以默认不限速；
     * {@code bytesPerSecond > 0} 时按文件大小摊开删除，只用于开启了在线 discard、
     * 大文件 unlink 会引起 TRIM 尖峰的磁盘。{@code <= 0} 表示不限速。
     */
    public void deleteQuarantined(Path directory, BooleanSupplier stop, long bytesPerSecond) throws IOException, InterruptedException {
        Path raftRoot = raftRoot();
        Path target = directory.toAbsolutePath().normalize();
        if (target.getParent() == null || !target.getParent().equals(raftRoot)) throw new IOException("拒绝删除 Raft 根目录之外的路径");
        String name = target.getFileName().toString();
        if (!droppedName(name) && !pendingLive(name)) throw new IOException("拒绝删除非隔离目录");
        if (Files.isSymbolicLink(target)) throw new IOException("拒绝删除符号链接数据目录");
        if (!Files.exists(target, LinkOption.NOFOLLOW_LINKS)) {
            forgetPending(name);
            return;
        }
        boolean limited = bytesPerSecond > 0 && bytesPerSecond != Long.MAX_VALUE;
        deleteTree(target, stop == null ? () -> false : stop, limited ? new DeleteBudget(bytesPerSecond) : null);
        if (!Files.exists(target, LinkOption.NOFOLLOW_LINKS)) forgetPending(name);
    }

    public RaftServer server() { return server; }

    /** 本进程已经打开的分片状态机。导入心跳和暂存清理会逐个访问。 */
    public java.util.Collection<RocksStateMachine> importMachines() { return java.util.List.copyOf(machines.values()); }

    public Map<RaftGroupId, TermIndex> flushForPlannedRestart() throws IOException {
        var data = new java.util.HashMap<RaftGroupId, TermIndex>();
        for (var entry : machines.entrySet()) {
            TermIndex applied = entry.getValue().flushForPlannedRestart();
            if (!entry.getKey().equals(metadataGroupId)) data.put(entry.getKey(), applied);
        }
        return Map.copyOf(data);
    }

    public void sealDeferredSnapshots() { machines.values().forEach(RocksStateMachine::sealDeferredSnapshot); }

    private Optional<Path> quarantine(RaftGroupId groupId) throws IOException {
        Path raftRoot = raftRoot();
        Path live = liveDirectory(groupId);
        if (!live.startsWith(raftRoot) || !raftRoot.equals(live.getParent())) throw new IOException("拒绝隔离 Raft 根目录之外的路径");
        if (!Files.exists(live, LinkOption.NOFOLLOW_LINKS)) return Optional.empty();
        if (Files.isSymbolicLink(live)) throw new IOException("拒绝隔离符号链接数据目录");
        Path target = raftRoot.resolve("dropped-" + groupId.getUuid()).normalize();
        if (!raftRoot.equals(target.getParent())) throw new IOException("拒绝隔离 Raft 根目录之外的路径");
        if (Files.exists(target, LinkOption.NOFOLLOW_LINKS)) {
            target = raftRoot.resolve("dropped-" + groupId.getUuid() + "-" + System.nanoTime()).normalize();
            if (!raftRoot.equals(target.getParent())) throw new IOException("拒绝隔离 Raft 根目录之外的路径");
        }
        // 同一个 raft 目录内改名只改目录项。Windows 在句柄还没放开时会拒绝改名，
        // 这时留下标记，由后台直接清空原目录；下次启动也会先把这个目录挪走。
        rememberPending(groupId.getUuid());
        try {
            Files.move(live, target);
        } catch (FileAlreadyExistsException ex) {
            target = raftRoot.resolve("dropped-" + groupId.getUuid() + "-" + System.nanoTime()).normalize();
            if (!raftRoot.equals(target.getParent())) throw new IOException("拒绝隔离 Raft 根目录之外的路径");
            try { Files.move(live, target); }
            catch (IOException again) { return Optional.of(live); }
        } catch (IOException ex) {
            if (!Files.exists(live, LinkOption.NOFOLLOW_LINKS)) {
                forgetPending(groupId.getUuid().toString());
                return Optional.empty();
            }
            return Optional.of(live);
        }
        forgetPending(groupId.getUuid().toString());
        return Optional.of(target);
    }

    private void rememberPending(UUID uuid) throws IOException {
        Path dir = storageRoot.resolve("drop-pending");
        Files.createDirectories(dir);
        Path mark = dir.resolve(uuid.toString()).normalize();
        if (!dir.toAbsolutePath().normalize().equals(mark.getParent())) throw new IOException("拒绝写出隔离标记");
        if (!Files.exists(mark, LinkOption.NOFOLLOW_LINKS)) Files.write(mark, new byte[0], StandardOpenOption.CREATE_NEW);
    }

    private void forgetPending(String directoryName) {
        String body = directoryName.startsWith("dropped-") ? directoryName.substring("dropped-".length()) : directoryName;
        if (body.length() < 36) return;
        String id = body.substring(0, 36);
        try { UUID.fromString(id); }
        catch (IllegalArgumentException ex) { return; }
        try { Files.deleteIfExists(storageRoot.resolve("drop-pending").resolve(id)); }
        catch (IOException ignored) { /* 标记留着，下次启动还会再处理这个目录。 */ }
    }

    private boolean pendingLive(String name) {
        UUID id;
        try { id = UUID.fromString(name); }
        catch (IllegalArgumentException ex) { return false; }
        Path mark = storageRoot.resolve("drop-pending").resolve(id.toString());
        return Files.exists(mark, LinkOption.NOFOLLOW_LINKS) && !Files.isSymbolicLink(mark) && !hosts(RaftGroupId.valueOf(id));
    }

    private static boolean droppedName(String name) { return name.startsWith("dropped-"); }

    private static void relocatePending(Path root) throws IOException {
        Path pending = root.resolve("drop-pending");
        if (!Files.isDirectory(pending)) return;
        Path raft = root.resolve("raft");
        try (var marks = Files.list(pending)) {
            for (Path mark : marks.toList()) {
                if (Files.isSymbolicLink(mark)) continue;
                String name = mark.getFileName().toString();
                try { UUID.fromString(name); }
                catch (IllegalArgumentException ex) { continue; }
                Path live = raft.resolve(name);
                if (!Files.exists(live, LinkOption.NOFOLLOW_LINKS)) {
                    Files.deleteIfExists(mark);
                    continue;
                }
                if (Files.isSymbolicLink(live)) throw new IOException("拒绝隔离符号链接数据目录");
                Path target = raft.resolve("dropped-" + name);
                if (Files.exists(target, LinkOption.NOFOLLOW_LINKS)) target = raft.resolve("dropped-" + name + "-" + System.nanoTime());
                try {
                    Files.move(live, target);
                    Files.deleteIfExists(mark);
                } catch (IOException ignored) { /* 后台会按文件继续清空，标记保留到目录消失。 */ }
            }
        }
    }

    private Path liveDirectory(RaftGroupId groupId) {
        return raftRoot().resolve(groupId.getUuid().toString()).normalize();
    }

    private Path raftRoot() { return storageRoot.resolve("raft").toAbsolutePath().normalize(); }

    private static final class DeleteBudget {
        private final long bytesPerSecond;
        private final long startedAt = System.nanoTime();
        private long bytes;
        DeleteBudget(long bytesPerSecond) { this.bytesPerSecond = bytesPerSecond; }
        synchronized void add(long count) throws InterruptedException {
            long next = Math.addExact(bytes, Math.max(0, count));
            // 用 double 计算目标时刻：按整数 next * 1e9 计算，超过约 9.2 GB 就会溢出。
            long expectedNanos = (long) ((double) next * 1_000_000_000L / bytesPerSecond);
            long wait = expectedNanos - (System.nanoTime() - startedAt);
            if (wait > 0) TimeUnit.NANOSECONDS.sleep(wait);
            bytes = next;
        }
    }

    private static void deleteTree(Path path, BooleanSupplier stop, DeleteBudget budget) throws IOException, InterruptedException {
        if (stop.getAsBoolean() || Thread.currentThread().isInterrupted()) throw new InterruptedException();
        if (Files.isSymbolicLink(path)) {
            Files.deleteIfExists(path);
            return;
        }
        if (Files.isDirectory(path)) {
            List<Path> children;
            try (var listed = Files.list(path)) { children = listed.toList(); }
            for (Path child : children) deleteTree(child, stop, budget);
            if (stop.getAsBoolean()) throw new InterruptedException();
            Files.deleteIfExists(path);
            return;
        }
        if (budget != null) {
            long size = 0;
            try { if (Files.isRegularFile(path, LinkOption.NOFOLLOW_LINKS)) size = Files.size(path); }
            catch (IOException ignored) { }
            budget.add(size);
        }
        Files.deleteIfExists(path);
    }

    private static void deleteDataDirectory(Path root) throws IOException {
        if (Files.isSymbolicLink(root)) throw new IOException("拒绝删除符号链接数据目录");
        try (var files = Files.walk(root)) {
            for (Path file : files.sorted(java.util.Comparator.reverseOrder()).toList()) Files.delete(file);
        }
    }
    @Override public void close() throws IOException {
        closePlanned("", "", "", Map.of());
    }

    public void beginPlannedStop() {
        machines.forEach((group, machine) -> {
            if (!group.equals(metadataGroupId)) machine.beginPlannedStop();
        });
    }

    public void closePlanned(String maintenance, String boot, String invocation,
                             Map<RaftGroupId, TermIndex> prepared) throws IOException {
        var participants = new java.util.HashMap<RaftGroupId, RocksStateMachine>();
        var logStarts = new java.util.HashMap<RaftGroupId, Long>();
        if (!maintenance.isEmpty()) {
            machines.forEach((group, machine) -> {
                if (group.equals(metadataGroupId)) return;
                participants.put(group, machine);
                machine.beginPlannedStop();
                try { logStarts.put(group, server.getDivision(group).getRaftLog().getStartIndex()); }
                catch (IOException ex) { /* fall back for this group */ }
            });
        }
        boolean stopped = false;
        try {
            server.close();
            stopped = true;
        }
        finally {
            snapshotSealer.shutdownNow();
            try {
                while (!snapshotSealer.isTerminated()) snapshotSealer.awaitTermination(1, TimeUnit.SECONDS);
                if (stopped && !invocation.isEmpty() && participants.keySet().equals(prepared.keySet())) {
                    writeRestartReceipt(maintenance, boot, invocation, prepared, participants, logStarts);
                }
            } catch (InterruptedException ex) { Thread.currentThread().interrupt(); }
            finally { if (ownerLock.isValid()) ownerLock.release(); ownerChannel.close(); }
        }
    }

    private void writeRestartReceipt(String maintenance, String boot, String invocation,
                                     Map<RaftGroupId, TermIndex> prepared,
                                     Map<RaftGroupId, RocksStateMachine> participants,
                                     Map<RaftGroupId, Long> logStarts) throws IOException {
        if (participants.isEmpty()) return;
        var groups = new java.util.HashMap<RaftGroupId, PlannedRestartReceipt.Group>();
        for (var entry : participants.entrySet()) {
            RaftGroupId id = entry.getKey();
            var machine = entry.getValue();
            TermIndex applied = machine.closedPosition();
            TermIndex flushed = prepared.get(id);
            if (applied == null || applied.getIndex() < flushed.getIndex()
                    || (applied.getIndex() == flushed.getIndex() && !applied.equals(flushed))) return;
            var snapshot = machine.getStateMachineStorage().getLatestSnapshot();
            if (snapshot == null || snapshot.getIndex() > applied.getIndex()
                    || (snapshot.getIndex() == applied.getIndex() && !snapshot.getTermIndex().equals(applied))
                    || (snapshot.getIndex() < applied.getIndex() && !coversNextIndex(logStarts.get(id), snapshot.getIndex()))) continue;
            Path current = storageRoot.resolve("raft").resolve(id.getUuid().toString()).resolve("current");
            try {
                groups.put(id, new PlannedRestartReceipt.Group(applied, snapshot.getTermIndex(),
                        PlannedRestartReceipt.snapshotFiles(snapshot), PlannedRestartReceipt.logFiles(current)));
            } catch (IOException ex) {
                LOG.warning("记录分片重启凭证失败 " + id + "：" + ex.getMessage());
            }
        }
        if (!groups.isEmpty()) PlannedRestartReceipt.write(storageRoot, invocation, clusterId, server.getId().toString(),
                maintenance, boot, groups);
    }

    private static boolean coversNextIndex(Long logStart, long snapshotIndex) {
        return logStart != null && logStart >= 0 && logStart <= snapshotIndex + 1;
    }
}
