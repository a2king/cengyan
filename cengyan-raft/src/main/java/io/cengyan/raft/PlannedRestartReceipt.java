package io.cengyan.raft;

import org.apache.ratis.protocol.RaftGroupId;
import org.apache.ratis.server.protocol.TermIndex;
import org.apache.ratis.statemachine.SnapshotInfo;

import java.io.IOException;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.nio.file.attribute.BasicFileAttributes;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.*;

/** Local, one-use proof of a planned shutdown. It is supplementary to Raft and RocksDB recovery. */
final class PlannedRestartReceipt {
    private static final String FILE = "planned-restart.properties";
    private static final long MAX_AGE_MS = 20 * 60_000L;

    record Group(TermIndex applied, TermIndex snapshot, String files, String logFiles) { }

    private PlannedRestartReceipt() { }

    static Map<String, Group> consume(Path root, String cleanInvocation, String cluster, String node) {
        Path file = root.resolve(FILE);
        if (!Files.isRegularFile(file, LinkOption.NOFOLLOW_LINKS)) return Map.of();
        Path consumed = root.resolve("planned-restart.consumed");
        try { Files.move(file, consumed, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING); }
        catch (IOException ex) { return Map.of(); }
        Properties p = new Properties();
        try {
            try (var in = Files.newInputStream(consumed)) { p.load(in); }
        } catch (IOException | IllegalArgumentException ex) {
            return Map.of();
        } finally {
            try { Files.deleteIfExists(consumed); } catch (IOException ignored) { }
        }
        if (cleanInvocation.isBlank() || !cleanInvocation.equals(p.getProperty("invocation"))
                || !cluster.equals(p.getProperty("cluster")) || !node.equals(p.getProperty("node"))
                || p.getProperty("maintenance", "").isBlank() || p.getProperty("boot", "").isBlank()) return Map.of();
        try {
            long age = System.currentTimeMillis() - Long.parseLong(p.getProperty("closedAt"));
            if (age < 0 || age > MAX_AGE_MS) return Map.of();
            Map<String, Group> groups = new HashMap<>();
            for (String key : p.stringPropertyNames()) {
                if (!key.startsWith("group.")) continue;
                String[] fields = p.getProperty(key).split(" ", -1);
                if (fields.length != 6) return Map.of();
                groups.put(key.substring("group.".length()), new Group(
                        TermIndex.valueOf(Long.parseLong(fields[0]), Long.parseLong(fields[1])),
                        TermIndex.valueOf(Long.parseLong(fields[2]), Long.parseLong(fields[3])), fields[4], fields[5]));
            }
            return Map.copyOf(groups);
        } catch (IllegalArgumentException | NullPointerException ex) { return Map.of(); }
    }

    static void write(Path root, String invocation, String cluster, String node, String maintenance, String boot,
                      Map<RaftGroupId, Group> groups) throws IOException {
        Properties p = new Properties();
        p.setProperty("invocation", invocation);
        p.setProperty("cluster", cluster);
        p.setProperty("node", node);
        p.setProperty("maintenance", maintenance);
        p.setProperty("boot", boot);
        p.setProperty("closedAt", Long.toString(System.currentTimeMillis()));
        groups.forEach((id, g) -> p.setProperty("group." + id.getUuid(), String.join(" ",
                Long.toString(g.applied().getTerm()), Long.toString(g.applied().getIndex()),
                Long.toString(g.snapshot().getTerm()), Long.toString(g.snapshot().getIndex()), g.files(), g.logFiles())));
        Path tmp = Files.createTempFile(root, "planned-restart-", ".tmp");
        try {
            try (var out = Files.newOutputStream(tmp)) { p.store(out, "Planned Storage restart"); }
            try (var channel = FileChannel.open(tmp, StandardOpenOption.WRITE)) { channel.force(true); }
            Files.move(tmp, root.resolve(FILE), StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
        } finally { Files.deleteIfExists(tmp); }
    }

    static String snapshotFiles(SnapshotInfo snapshot) throws IOException {
        var digest = digest();
        var files = snapshot.getFiles().stream().sorted(Comparator.comparing(f -> f.getPath().getFileName().toString())).toList();
        for (var file : files) {
            Path path = file.getPath();
            var attributes = Files.readAttributes(path, BasicFileAttributes.class, LinkOption.NOFOLLOW_LINKS);
            if (!attributes.isRegularFile() || attributes.size() != file.getFileSize()) throw new IOException("快照文件状态异常：" + path);
            add(digest, path.getFileName() + "\0" + attributes.size() + "\0" + attributes.lastModifiedTime() + "\0" + file.getFileDigest());
        }
        return HexFormat.of().formatHex(digest.digest());
    }

    static String logFiles(Path current) throws IOException {
        var digest = digest();
        try (var children = Files.list(current)) {
            for (Path file : children.filter(p -> p.getFileName().toString().startsWith("log_")).sorted().toList()) {
                var attributes = Files.readAttributes(file, BasicFileAttributes.class, LinkOption.NOFOLLOW_LINKS);
                if (!attributes.isRegularFile()) throw new IOException("Raft 日志路径异常");
                add(digest, file.getFileName() + "\0" + attributes.size() + "\0" + attributes.lastModifiedTime());
            }
        }
        return HexFormat.of().formatHex(digest.digest());
    }

    private static MessageDigest digest() {
        try { return MessageDigest.getInstance("SHA-256"); }
        catch (NoSuchAlgorithmException ex) { throw new IllegalStateException(ex); }
    }

    private static void add(MessageDigest digest, String entry) {
        digest.update(entry.getBytes(StandardCharsets.UTF_8));
        digest.update((byte) 0);
    }
}
