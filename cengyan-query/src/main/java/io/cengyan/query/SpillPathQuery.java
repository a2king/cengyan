package io.cengyan.query;

import com.google.protobuf.ByteString;
import io.cengyan.CengyanException;
import io.cengyan.ErrorCode;
import io.cengyan.distributed.ClusterException;
import io.cengyan.distributed.EntityCodec;
import io.cengyan.distributed.TransactionEngine;
import io.cengyan.parser.Expr;
import io.cengyan.parser.Stmt;
import io.cengyan.protocol.proto.ClusterProtocol.*;

import java.io.*;
import java.nio.file.Path;
import java.util.*;
import java.util.function.Function;

/** 有界 WALK 查询的路径计数及带持股比例的路径聚合。 */
final class SpillPathQuery {
    private static final int BATCH = 128;
    private static final int PATH_LIMIT = 100_000;

    enum Output { START, START_ID, END, END_ID, NODES, EDGES, SUM, COUNT }
    record Weight(String property, boolean castToDouble) {}
    record Column(String name, Output output) {}
    record Order(Output output, boolean descending) {}
    record Plan(Stmt.NodePat start, Stmt.NodePat end, Stmt.EdgePat edge, HopPruning.Shape where, int min, int max,
                Weight weight, Stmt.Tail tail, List<Column> columns, List<Order> order, boolean pathCount) {
        boolean returns(Output output) { return columns.stream().anyMatch(column -> column.output() == output); }
    }

    static Plan plan(Stmt.Select select) {
        var tail = select.tail();
        if (tail == null || tail.distinct() || tail.star() || tail.finish()
                || select.clauses().isEmpty() || !(select.clauses().getFirst() instanceof Stmt.Clause.Match match)
                || match.optional() || "DIFFERENT_EDGES".equals(match.matchMode()) || match.patterns().size() != 1) return null;
        var pattern = match.patterns().getFirst();
        if (pattern.search() != null || !pattern.union().isEmpty()
                || pattern.mode() != null && !pattern.mode().equalsIgnoreCase("WALK") || pattern.elements().size() != 3
                || !(pattern.elements().get(0) instanceof Stmt.Element.Node from)
                || !(pattern.elements().get(1) instanceof Stmt.Element.Rel link)
                || !(pattern.elements().get(2) instanceof Stmt.Element.Node to)) return null;
        var start = from.node();
        var end = to.node();
        var edge = link.edge();
        Expr inlineId = inlineStartId(start);
        if (start.variable() == null || start.variable().equals(end.variable())
                || !simpleNode(start) && inlineId == null || !simpleNode(end) || edge.typeName() == null
                || edge.direction() == Stmt.EdgePat.Direction.ANY || edge.where() != null
                || !edge.properties().isEmpty() || edge.rank() != null
                || edge.variable() != null && (edge.variable().equals(start.variable()) || edge.variable().equals(end.variable()))
                || pattern.pathVariable() != null && (pattern.pathVariable().equals(start.variable())
                    || pattern.pathVariable().equals(end.variable()) || pattern.pathVariable().equals(edge.variable()))) return null;
        if (inlineId != null && match.where() != null) return null;
        var where = inlineId == null ? HopPruning.analyze(match.where(), start.variable(), edge.variable())
                : new HopPruning.Shape(inlineId, List.of());
        int min = edge.minHop() == null ? 1 : edge.minHop();
        int max = edge.maxHop() == null ? 1 : edge.maxHop();
        if (where == null || min < 0 || max < min || max > 32) return null;
        var count = plainCount(select, pattern.pathVariable());
        if (select.clauses().size() == 1 && count != null) {
            return new Plan(start, end, edge, where, min, max, null, tail, List.of(count), List.of(), true);
        }
        if (inlineId != null || end.variable() == null) return null;
        String path = pattern.pathVariable();
        Stmt.Clause.Let let = null;
        Weight weight = null;
        if (select.clauses().size() > 1) {
            if (select.clauses().size() != 2 || !(select.clauses().get(1) instanceof Stmt.Clause.Let binding)
                    || path == null || binding.name().equals(start.variable()) || binding.name().equals(end.variable())
                    || binding.name().equals(path) || binding.name().equals(edge.variable())) return null;
            let = binding;
            weight = weight(let.value(), path);
            if (weight == null) return null;
        }
        if (tail.limit() != null && !constant(tail.limit()) || tail.skip() != null && !constant(tail.skip())) return null;
        var columns = new ArrayList<Column>();
        var aliases = new HashMap<String, Output>();
        var outputs = EnumSet.noneOf(Output.class);
        for (var item : tail.items()) {
            Output output = output(item.expr(), start.variable(), end.variable(), path, let == null ? null : let.name());
            String name = columnName(item);
            if (output == null || aliases.putIfAbsent(name, output) != null) return null;
            columns.add(new Column(name, output));
            outputs.add(output);
        }
        if ((!outputs.contains(Output.END) && !outputs.contains(Output.END_ID))
                || (weight != null && !outputs.contains(Output.SUM))
                || Collections.disjoint(outputs, EnumSet.of(Output.SUM, Output.COUNT, Output.NODES, Output.EDGES))
                || !RemoteQueryEngine.groupsMatch(tail.items(), tail.groupBy())) return null;
        if (tail.postFilter() != null && !groupFilter(tail.postFilter(), aliases)) return null;
        var order = new ArrayList<Order>();
        for (var sort : tail.orderBy()) {
            Output key = null;
            for (int i = 0; i < tail.items().size(); i++) {
                if (tail.items().get(i).expr().equals(sort.expr())) { key = columns.get(i).output(); break; }
            }
            if (key == null && sort.expr() instanceof Expr.Variable v) key = aliases.get(v.name());
            if (!scalarGroup(key)) return null;
            order.add(new Order(key, sort.descending()));
        }
        return new Plan(start, end, edge, where, min, max, weight, tail, List.copyOf(columns), List.copyOf(order), false);
    }

    static Column plainCount(Stmt statement) {
        return plainCount(statement, null);
    }

    private static Column plainCount(Stmt statement, String path) {
        if (!(statement instanceof Stmt.Select select)) return null;
        var tail = select.tail();
        if (tail == null || tail.distinct() || tail.star() || tail.finish() || tail.items().size() != 1
                || !tail.groupBy().isEmpty() || tail.postFilter() != null || !tail.orderBy().isEmpty()
                || tail.skip() != null || tail.limit() != null) return null;
        var item = tail.items().getFirst();
        if (!countStar(item.expr()) && (path == null || !call(item.expr(), "count", path))) return null;
        return new Column(columnName(item), Output.COUNT);
    }

    private static String columnName(Stmt.Item item) { return item.alias() == null ? item.text() : item.alias(); }

    private static Output output(Expr expr, String start, String end, String path, String weight) {
        if (variable(expr, start)) return Output.START;
        if (call(expr, "id", start)) return Output.START_ID;
        if (variable(expr, end)) return Output.END;
        if (call(expr, "id", end)) return Output.END_ID;
        if (path != null && collect(expr, "nodes", path)) return Output.NODES;
        if (path != null && collect(expr, "relationships", path)) return Output.EDGES;
        if (weight != null && call(expr, "sum", weight)) return Output.SUM;
        return countStar(expr) ? Output.COUNT : null;
    }

    private static boolean simpleNode(Stmt.NodePat node) {
        return node.where() == null && node.properties().isEmpty()
                && (node.label() == null || node.label() instanceof Stmt.Label.One);
    }

    private static Expr inlineStartId(Stmt.NodePat node) {
        if (node.where() != null || node.label() != null && !(node.label() instanceof Stmt.Label.One)
                || node.properties().size() != 1) return null;
        var prop = node.properties().getFirst();
        return prop.name().equals("id") && constant(prop.value()) ? prop.value() : null;
    }

    private static boolean constant(Expr expr) { return expr instanceof Expr.Literal || expr instanceof Expr.Param; }
    private static boolean variable(Expr expr, String name) { return expr instanceof Expr.Variable v && v.name().equals(name); }
    private static boolean countStar(Expr expr) {
        if (!(expr instanceof Expr.Call fn) || !fn.name().equalsIgnoreCase("count") || fn.args().size() != 1) return false;
        var argument = fn.args().getFirst();
        return variable(argument, "*") || argument instanceof Expr.Literal literal && "*".equals(literal.value());
    }
    private static boolean call(Expr expr, String name, String var) {
        return expr instanceof Expr.Call fn && fn.name().equalsIgnoreCase(name) && fn.args().size() == 1
                && variable(fn.args().getFirst(), var);
    }
    private static boolean collect(Expr expr, String name, String path) {
        return expr instanceof Expr.Call fn && fn.name().equalsIgnoreCase("collect_list") && fn.args().size() == 1
                && call(fn.args().getFirst(), name, path);
    }
    private static boolean scalarGroup(Output output) {
        return output == Output.SUM || output == Output.COUNT || output == Output.START_ID || output == Output.END_ID;
    }

    private static boolean groupFilter(Expr expr, Map<String, Output> aliases) {
        if (!(expr instanceof Expr.Binary compare)) return false;
        if (compare.op().equals("AND") || compare.op().equals("OR")) {
            return groupFilter(compare.left(), aliases) && groupFilter(compare.right(), aliases);
        }
        return Set.of("=", "<", ">", "<=", ">=", "<>").contains(compare.op())
                && (compare.left() instanceof Expr.Variable v && scalarGroup(aliases.get(v.name())) && constant(compare.right())
                    || compare.right() instanceof Expr.Variable right && scalarGroup(aliases.get(right.name())) && constant(compare.left()));
    }

    private static Weight weight(Expr expr, String path) {
        if (!(expr instanceof Expr.Reduce reduce) || !call(reduce.collection(), "relationships", path)
                || !(reduce.initial() instanceof Expr.Literal start) || !(start.value() instanceof Double first) || first != 1
                || !(reduce.body() instanceof Expr.Binary product) || !product.op().equals("*")
                || !variable(product.left(), reduce.accumulator()) || !(product.right() instanceof Expr.Call coalesce)
                || !coalesce.name().equalsIgnoreCase("coalesce") || coalesce.args().size() != 2
                || !(coalesce.args().getLast() instanceof Expr.Literal fallback) || !(fallback.value() instanceof Double zero)
                || zero != 0) return null;
        Expr input = coalesce.args().getFirst();
        boolean castToDouble = input instanceof Expr.Cast cast && cast.type().equalsIgnoreCase("DOUBLE");
        if (castToDouble) input = ((Expr.Cast) input).value();
        return input instanceof Expr.Prop property && property.variable().equals(reduce.item())
                ? new Weight(property.field(), castToDouble) : null;
    }

    // 链的最后一项是当前顶点。前面的引用仅在输出需要节点或边明细时保留。
    private record State(long[] chain, double score, boolean invalidWeight) {}
    private record Match(ByteString key, long end, long sequence, double score, long path, long paths) {}
    private record Group(Value id, long end, long first, long sequence, double score, long paths) {}
    private record Details(Store paths, Store offsets, boolean nodes, boolean edges) {}

    private static final SpillSorter.Codec<Match> MATCH = new SpillSorter.Codec<>() {
        @Override public Match read(DataInputStream in) throws IOException {
            var key = ByteString.copyFrom(readBytes(in));
            return new Match(key, in.readLong(), in.readLong(), in.readDouble(), in.readLong(), in.readLong());
        }
        @Override public void write(DataOutputStream out, Match value) throws IOException {
            out.writeInt(value.key().size());
            value.key().writeTo(out);
            out.writeLong(value.end());
            out.writeLong(value.sequence());
            out.writeDouble(value.score());
            out.writeLong(value.path());
            out.writeLong(value.paths());
        }
    };
    private static final SpillSorter.Codec<Group> GROUP = new SpillSorter.Codec<>() {
        @Override public Group read(DataInputStream in) throws IOException {
            var id = Value.parseFrom(readBytes(in));
            return new Group(id, in.readLong(), in.readLong(), in.readLong(), in.readDouble(), in.readLong());
        }
        @Override public void write(DataOutputStream out, Group value) throws IOException {
            out.writeInt(value.id().getSerializedSize());
            out.write(value.id().toByteArray());
            out.writeLong(value.end());
            out.writeLong(value.first());
            out.writeLong(value.sequence());
            out.writeDouble(value.score());
            out.writeLong(value.paths());
        }
    };

    private final GraphDefinition graph;
    private final RemoteQueryEngine.Reads reads;
    private final TransactionEngine.QueryScope scope;
    private final int threads;
    private final long memory;
    private final Runnable check;
    private final Function<Entity, Map<String, Object>> body;

    SpillPathQuery(GraphDefinition graph, RemoteQueryEngine.Reads reads, TransactionEngine.QueryScope scope, int threads,
                   long memory, Runnable check, Function<Entity, Map<String, Object>> body) {
        this.graph = graph;
        this.reads = reads;
        this.scope = scope;
        this.threads = threads;
        this.memory = memory;
        this.check = check;
        this.body = body;
    }

    QueryResult execute(Plan plan, HopPruning pruning, ExprEval eval, Path directory, long disk, Column countResult) {
        var columns = countResult == null ? plan.columns().stream().map(Column::name).toList() : List.of(countResult.name());
        Object id = eval.eval(plan.where().startId());
        var start = id == null ? null : reads.node(graph, type(plan.start()), EntityCodec.value(id), scope);
        if (start == null) return new QueryResult(columns, plan.pathCount() || countResult != null ? countRow(0) : List.of(), 0);
        try {
            if (plan.pathCount()) {
                long[] paths = {0};
                countByDepth(plan, pruning, start, (end, count) -> paths[0] = Math.addExact(paths[0], count));
                return new QueryResult(columns, countRow(paths[0]), 0);
            }
            return new QueryResult(columns, group(plan, pruning, start, eval, directory, disk, countResult != null), 0);
        } catch (IOException ex) {
            throw new ClusterException("QUERY_TEMP_IO", "查询落盘读写失败：" + ex.getMessage(), ex);
        }
    }

    private List<List<Object>> group(Plan plan, HopPruning pruning, Entity start, ExprEval eval, Path directory, long disk,
                                     boolean countGroups) throws IOException {
        boolean nodes = !countGroups && plan.returns(Output.NODES);
        boolean edges = !countGroups && plan.returns(Output.EDGES);
        boolean keepEnd = !countGroups && plan.returns(Output.END);
        try (var workspace = new SpillWorkspace(directory, disk);
             var entities = new Store(workspace);
             var paths = nodes || edges ? new Store(workspace) : null;
             var offsets = nodes || edges ? new Store(workspace) : null) {
            var details = new Details(paths, offsets, nodes, edges);
            var sorter = new SpillSorter<>(workspace, MATCH,
                    Comparator.comparing(Match::key, ByteString.unsignedLexicographicalComparator())
                            .thenComparingLong(Match::sequence), memory / 8, check);
            if (plan.weight() == null && paths == null) {
                var refs = new Cache<Entity, Long>(memory / 12);
                long[] sequence = {0};
                countByDepth(plan, pruning, start, (end, count) -> {
                    long offset = keepEnd ? ref(end, refs, entities, false) : 0;
                    addMatch(sorter, end, offset, sequence[0]++, 0, 0, count);
                });
            } else {
                enumerate(plan, pruning, start, workspace, entities, details, sorter, nodes || keepEnd);
            }
            return results(plan, start, eval, workspace, entities, details, sorter, countGroups);
        }
    }

    private static List<List<Object>> countRow(long count) { return List.of(List.of(count)); }

    @FunctionalInterface
    private interface CountVisitor { void accept(Entity end, long count) throws IOException; }

    private void countByDepth(Plan p, HopPruning pruning, Entity start, CountVisitor visitor) throws IOException {
        int minimum = pruning.minimum(p.min());
        if (minimum > p.max()) return;
        var cache = new Lookup(p);
        cache.nodes.put(start.getId(), start, size(start));
        Map<Value, Long> frontier = Map.of(start.getId(), 1L);
        long frontierBytes = countEntryBytes(start.getId());
        if (minimum == 0 && accepts(p, start)) visitor.accept(start, 1);
        for (int hop = 1; hop <= p.max() && !frontier.isEmpty(); hop++) {
            var next = new LinkedHashMap<Value, Long>();
            long nextBytes = 0;
            for (var batch : batches(frontier.keySet())) {
                var adjacency = cache.edges(batch, pruning, hop - 1);
                for (Value vertex : batch) {
                    check.run();
                    for (Entity edge : adjacency.get(vertex)) {
                        Value target = endpoint(edge, vertex);
                        Long previous = next.get(target);
                        if (previous == null) {
                            nextBytes += countEntryBytes(target);
                            guard(nextBytes + frontierBytes);
                        }
                        long paths = frontier.get(vertex);
                        next.put(target, previous == null ? paths : Math.addExact(previous, paths));
                    }
                }
            }
            for (var batch : batches(next.keySet())) {
                var found = cache.nodes(batch);
                for (Value id : batch) {
                    var node = found.get(id);
                    if (node == null) {
                        next.remove(id);
                        nextBytes -= countEntryBytes(id);
                    } else if (hop >= minimum && accepts(p, node)) visitor.accept(node, next.get(id));
                }
            }
            frontier = next;
            frontierBytes = nextBytes;
        }
    }

    private static long countEntryBytes(Value id) { return 160L + id.getSerializedSize() * 3L; }

    private void enumerate(Plan p, HopPruning pruning, Entity start, SpillWorkspace workspace, Store entities, Details details,
                           SpillSorter<Match> sorter, boolean keepVertices) throws IOException {
        int minimum = pruning.minimum(p.min());
        if (minimum > p.max()) return;
        var lookup = new Lookup(p);
        var refs = new Cache<Entity, Long>(memory / 12);
        var decoded = new Cache<Long, Entity>(memory / 12);
        lookup.nodes.put(start.getId(), start, size(start));
        long root = ref(start, refs, entities, !keepVertices);
        decoded.put(root, start, size(start));
        Path frontier = workspace.file();
        try (var out = workspace.output(frontier)) { writeState(out, new State(new long[]{root}, 1, false)); }
        long sequence = 0;
        for (int depth = 0; depth <= p.max(); depth++) {
            Path next = depth < p.max() ? workspace.file() : null;
            long continued = 0;
            try (var input = workspace.input(frontier); var output = next == null ? null : workspace.output(next)) {
                while (input.available() > 0) {
                    check.run();
                    var states = new ArrayList<State>(BATCH);
                    var vertices = new ArrayList<Entity>(BATCH);
                    var keys = new LinkedHashSet<Value>();
                    while (states.size() < BATCH && input.available() > 0) {
                        var state = readState(input);
                        long ref = state.chain()[state.chain().length - 1];
                        var end = decoded.get(ref);
                        if (end == null) {
                            end = Entity.parseFrom(entities.get(ref));
                            decoded.put(ref, end, size(end));
                        }
                        states.add(state);
                        vertices.add(end);
                        keys.add(end.getId());
                    }
                    guard(vertices.stream().mapToLong(SpillPathQuery::size).sum());
                    var adjacency = output == null ? Map.<Value,List<Entity>>of() : lookup.edges(keys, pruning, depth);
                    var targetIds = new LinkedHashSet<Value>();
                    adjacency.forEach((vertex, edges) -> {
                        for (Entity edge : edges) targetIds.add(endpoint(edge, vertex));
                    });
                    var found = lookup.nodes(targetIds);
                    for (int i = 0; i < states.size(); i++) {
                        var state = states.get(i);
                        var end = vertices.get(i);
                        long endRef = state.chain()[state.chain().length - 1];
                        if (depth >= minimum && accepts(p, end)) {
                            if (sequence == PATH_LIMIT) throw new ClusterException("PATH_LIMIT_EXCEEDED", "路径数量超过安全上限");
                            if (state.invalidWeight()) throw weightError(p.weight());
                            long path = details.paths() == null ? 0 : details.paths().add(encodeState(state));
                            addMatch(sorter, end, endRef, sequence++, state.score(), path, 1);
                        }
                        if (output == null) continue;
                        for (Entity edge : adjacency.get(end.getId())) {
                            Entity target = found.get(endpoint(edge, end.getId()));
                            if (target == null) continue;
                            long targetRef = ref(target, refs, entities, !keepVertices);
                            long edgeRef = details.edges() ? ref(edge, refs, entities, false) : 0;
                            long[] chain = extend(state, details, targetRef, edgeRef);
                            double score = state.score();
                            boolean invalid = state.invalidWeight();
                            if (p.weight() != null && !invalid) {
                                try { score *= weight(edge, p.weight()); }
                                catch (CengyanException ex) { invalid = true; }
                            }
                            writeState(output, new State(chain, score, invalid));
                            if (++continued > 1_000_000) throw new ClusterException("PATH_LIMIT_EXCEEDED", "路径展开中间状态超过安全上限");
                        }
                    }
                }
            }
            workspace.delete(frontier);
            if (next == null) break;
            if (continued == 0) { workspace.delete(next); break; }
            frontier = next;
        }
    }

    private static void addMatch(SpillSorter<Match> sorter, Entity end, long ref, long sequence, double score,
                                 long detail, long paths) throws IOException {
        var key = end.getId().toByteString();
        sorter.add(new Match(key, ref, sequence, score, detail, paths), 144L + key.size());
    }

    private static long[] extend(State state, Details details, long target, long edge) {
        if (!details.nodes() && !details.edges()) return new long[]{target};
        int length = state.chain().length + (details.nodes() && details.edges() ? 2 : 1);
        long[] chain = Arrays.copyOf(state.chain(), length);
        if (details.edges()) chain[length - 2] = edge;
        chain[length - 1] = target;
        return chain;
    }

    private static long ref(Entity entity, Cache<Entity, Long> refs, Store entities, boolean compact) throws IOException {
        Long found = refs.get(entity);
        if (found != null) return found;
        Entity stored = compact ? Entity.newBuilder().setId(entity.getId()).setType(entity.getType()).setNode(true).build() : entity;
        long offset = entities.add(stored.toByteArray());
        refs.put(entity, offset, size(entity) + 32);
        return offset;
    }

    private List<List<Object>> results(Plan p, Entity start, ExprEval eval, SpillWorkspace workspace, Store entities,
                                       Details details, SpillSorter<Match> input, boolean countGroups) throws IOException {
        var rank = countGroups ? null : new SpillSorter<>(workspace, GROUP, rankOrder(p.order()), memory / 8, check);
        final class Aggregator {
            Match first;
            long offset;
            long paths;
            long matched;
            double score;
            void flush() throws IOException {
                if (first == null) return;
                var id = Value.parseFrom(first.key());
                if (p.tail().postFilter() != null) {
                    var slots = new HashMap<String, ExprEval.Slot>();
                    for (var column : p.columns()) {
                        if (scalarGroup(column.output())) slots.put(column.name(), ExprEval.Slot.scalar(switch (column.output()) {
                            case START_ID -> EntityCodec.object(start.getId());
                            case END_ID -> EntityCodec.object(id);
                            case SUM -> score;
                            case COUNT -> paths;
                            default -> throw new IllegalStateException();
                        }));
                    }
                    eval.slots(slots);
                    if (!eval.isTrue(p.tail().postFilter())) return;
                }
                matched++;
                if (rank != null) rank.add(new Group(id, first.end(), offset, first.sequence(), score, paths), 128L + id.getSerializedSize() * 3L);
            }
            void add(Match row) throws IOException {
                if (first == null || !row.key().equals(first.key())) {
                    flush();
                    first = row;
                    if (details.offsets() != null) offset = details.offsets().position();
                    paths = 0;
                    score = 0;
                }
                paths = Math.addExact(paths, row.paths());
                score += row.score();
                if (details.offsets() != null) details.offsets().addLong(row.path());
            }
        }
        var aggregate = new Aggregator();
        input.visit(aggregate::add);
        aggregate.flush();
        eval.slots(Map.of());
        long skip = p.tail().skip() == null ? 0 : ((Number) eval.eval(p.tail().skip())).longValue();
        long limit = p.tail().limit() == null ? Long.MAX_VALUE : ((Number) eval.eval(p.tail().limit())).longValue();
        if (skip < 0 || limit < 0) throw new ClusterException("SYNTAX", "LIMIT 或 SKIP 超出范围");
        if (countGroups) return countRow(Math.min(limit, Math.max(0, aggregate.matched - skip)));
        if (limit == 0 || skip >= aggregate.matched) return List.of();

        var startBody = p.returns(Output.START) ? body.apply(start) : null;
        boolean endEntity = p.returns(Output.END);
        List<List<Object>> output = new ArrayList<>();
        long[] seen = {0};
        var budget = new ResultBudget();
        if (startBody != null) budget.add(size(start) * 2);
        rank.visit(group -> {
            if (seen[0]++ < skip || output.size() >= limit) return;
            budget.add(64L + p.columns().size() * 32L + group.id().getSerializedSize() * 3L);
            var end = endEntity ? resultEntity(entities, group.end(), budget) : null;
            var nodes = details.nodes() ? new ArrayList<List<Object>>() : null;
            var edges = details.edges() ? new ArrayList<List<Object>>() : null;
            if (details.paths() != null) {
                for (long i = 0; i < group.paths(); i++) {
                    check.run();
                    budget.add(64);
                    long[] chain = decodeState(details.paths().get(details.offsets().getLong(group.first() + i * 8L))).chain();
                    if (nodes != null) nodes.add(pathEntities(entities, chain, 0, chain.length, edges == null ? 1 : 2, budget));
                    if (edges != null) edges.add(pathEntities(entities, chain, nodes == null ? 0 : 1, chain.length - 1,
                            nodes == null ? 1 : 2, budget));
                }
            }
            List<Object> row = new ArrayList<>(p.columns().size());
            for (var column : p.columns()) row.add(switch (column.output()) {
                case START -> startBody;
                case START_ID -> EntityCodec.object(start.getId());
                case END -> end;
                case END_ID -> EntityCodec.object(group.id());
                case NODES -> nodes;
                case EDGES -> edges;
                case SUM -> group.score();
                case COUNT -> group.paths();
            });
            output.add(row);
        });
        return output;
    }

    private List<Object> pathEntities(Store entities, long[] chain, int from, int end, int step, ResultBudget budget) throws IOException {
        var path = new ArrayList<Object>();
        for (int i = from; i < end; i += step) path.add(resultEntity(entities, chain[i], budget));
        return path;
    }

    private Map<String, Object> resultEntity(Store entities, long ref, ResultBudget budget) throws IOException {
        var entity = Entity.parseFrom(entities.get(ref));
        budget.add(size(entity) * 2);
        return body.apply(entity);
    }

    private final class ResultBudget {
        long retained;
        void add(long bytes) {
            retained += bytes;
            if (retained > memory / 2) throw new ClusterException("QUERY_MEMORY_EXCEEDED", "路径聚合结果超过查询内存预算");
        }
    }

    private static Comparator<Group> rankOrder(List<Order> order) {
        return (left, right) -> {
            for (var key : order) {
                int cmp = switch (key.output()) {
                    case START_ID -> 0;
                    case END_ID -> compareId(left.id(), right.id());
                    case SUM -> Double.compare(left.score(), right.score());
                    case COUNT -> Long.compare(left.paths(), right.paths());
                    default -> throw new IllegalStateException();
                };
                if (cmp != 0) return key.descending() ? -cmp : cmp;
            }
            return Long.compare(left.sequence(), right.sequence());
        };
    }

    private static int compareId(Value left, Value right) {
        if (left.hasIntValue() && right.hasIntValue()) return Long.compare(left.getIntValue(), right.getIntValue());
        var bytes = ByteString.unsignedLexicographicalComparator();
        return bytes.compare(left.getStringValueBytes(), right.getStringValueBytes());
    }

    private static State readState(DataInputStream input) throws IOException {
        int size = input.readUnsignedByte();
        if (size == 0 || size > 65) throw new IOException("路径临时文件记录长度异常");
        var chain = new long[size];
        for (int i = 0; i < size; i++) chain[i] = input.readLong();
        return new State(chain, input.readDouble(), input.readBoolean());
    }

    private static void writeState(DataOutputStream output, State state) throws IOException {
        output.writeByte(state.chain().length);
        for (long ref : state.chain()) output.writeLong(ref);
        output.writeDouble(state.score());
        output.writeBoolean(state.invalidWeight());
    }

    private static byte[] encodeState(State state) throws IOException {
        var bytes = new ByteArrayOutputStream(10 + state.chain().length * 8);
        try (var output = new DataOutputStream(bytes)) { writeState(output, state); }
        return bytes.toByteArray();
    }

    private static State decodeState(byte[] bytes) throws IOException {
        try (var input = new DataInputStream(new ByteArrayInputStream(bytes))) { return readState(input); }
    }

    private static byte[] readBytes(DataInputStream input) throws IOException {
        int length = input.readInt();
        if (length < 0 || length > input.available()) throw new IOException("临时排序记录长度异常");
        return input.readNBytes(length);
    }

    private static String type(Stmt.NodePat node) {
        if (node.typeName() != null) return node.typeName();
        return node.label() instanceof Stmt.Label.One name ? name.name() : "";
    }
    private static boolean accepts(Plan plan, Entity entity) { return type(plan.end()).isEmpty() || type(plan.end()).equals(entity.getType()); }
    private static Value endpoint(Entity edge, Value vertex) {
        return edge.getSource().equals(vertex) ? edge.getTarget() : edge.getSource();
    }
    private static long size(Entity entity) { return entity == null ? 96 : 128L + entity.getSerializedSize() * 3L; }
    private static double weight(Entity edge, Weight weight) {
        Object value = EntityCodec.object(edge.getPropertiesOrDefault(weight.property(), Value.getDefaultInstance()));
        if (value == null) return 0;
        if (weight.castToDouble()) value = ExprEval.cast(value, "DOUBLE");
        if (!(value instanceof Number number)) throw weightError(weight);
        return number.doubleValue();
    }

    private static CengyanException weightError(Weight weight) {
        return new CengyanException(ErrorCode.TYPE_MISMATCH, weight.castToDouble() ? "不能转换成 DOUBLE" : "算术运算需要数字");
    }

    private static List<List<Value>> batches(Collection<Value> values) {
        var batches = new ArrayList<List<Value>>();
        List<Value> batch = new ArrayList<>();
        for (Value value : values) {
            if (batch.size() == BATCH) { batches.add(batch); batch = new ArrayList<>(); }
            batch.add(value);
        }
        if (!batch.isEmpty()) batches.add(batch);
        return batches;
    }

    private void guard(long bytes) {
        if (bytes > memory / 8) throw new ClusterException("QUERY_MEMORY_EXCEEDED", "路径执行缓冲超过查询内存预算");
    }

    private final class Lookup {
        final Plan plan;
        final Cache<Value, Entity> nodes = new Cache<>(memory / 10);
        final Cache<Value, List<Entity>> adjacent = new Cache<>(memory / 10);
        Lookup(Plan plan) { this.plan = plan; }

        Map<Value, Entity> nodes(Collection<Value> ids) {
            var result = new LinkedHashMap<Value, Entity>();
            var fresh = new LinkedHashSet<Value>();
            for (Value id : ids) {
                if (nodes.contains(id)) result.put(id, nodes.get(id));
                else fresh.add(id);
            }
            long retained = result.values().stream().mapToLong(SpillPathQuery::size).sum();
            for (var batch : batches(fresh)) {
                var fetched = reads.nodes(graph, batch, scope);
                for (Value id : batch) {
                    var entity = fetched.get(id);
                    retained += size(entity) + id.getSerializedSize();
                    guard(retained);
                    nodes.put(id, entity, size(entity) + id.getSerializedSize());
                    result.put(id, entity);
                }
            }
            return result;
        }

        Map<Value, List<Entity>> edges(Collection<Value> ids, HopPruning pruning, int depth) {
            var result = new LinkedHashMap<Value, List<Entity>>();
            var fresh = new ArrayList<Value>();
            for (Value id : ids) {
                var cached = adjacent.get(id);
                if (cached == null) fresh.add(id);
                else result.put(id, cached);
            }
            if (!fresh.isEmpty()) {
                var fetched = reads.neighborsMany(graph, fresh, plan.edge().direction() == Stmt.EdgePat.Direction.OUT,
                        plan.edge().typeNames().getFirst(), scope, threads);
                for (Value id : fresh) {
                    var unique = new LinkedHashMap<Value, Entity>();
                    for (Entity edge : fetched.getOrDefault(id, List.of())) unique.putIfAbsent(edge.getId(), edge);
                    var edges = List.copyOf(unique.values());
                    adjacent.put(id, edges, edges.stream().mapToLong(SpillPathQuery::size).sum() + 96);
                    result.put(id, edges);
                }
            }
            if (pruning.active(depth)) result.replaceAll((id, edges) -> pruning.filter(depth, edges, check));
            guard(result.values().stream().flatMap(Collection::stream).mapToLong(SpillPathQuery::size).sum());
            return result;
        }
    }

    private static final class Cache<K,V> {
        private record Entry<V>(V value, long size) {}
        final long limit;
        long bytes;
        final LinkedHashMap<K, Entry<V>> entries = new LinkedHashMap<>(16, 0.75f, true);
        Cache(long limit) { this.limit = limit; }
        boolean contains(K key) { return entries.containsKey(key); }
        V get(K key) { var entry = entries.get(key); return entry == null ? null : entry.value(); }
        void put(K key, V value, long size) {
            if (size > limit) return;
            var before = entries.put(key, new Entry<>(value, size));
            bytes += size - (before == null ? 0 : before.size());
            while (bytes > limit) bytes -= entries.pollFirstEntry().getValue().size();
        }
    }

    private static final class Store implements AutoCloseable {
        final RandomAccessFile file;
        final DataOutputStream output;
        long position;
        Store(SpillWorkspace workspace) throws IOException {
            Path path = workspace.file();
            output = workspace.output(path);
            try { file = new RandomAccessFile(path.toFile(), "r"); }
            catch (IOException ex) {
                try { output.close(); } catch (IOException failure) { ex.addSuppressed(failure); }
                throw ex;
            }
        }
        long position() { return position; }
        long add(byte[] item) throws IOException {
            long offset = position;
            output.writeInt(item.length);
            output.write(item);
            position += item.length + 4;
            return offset;
        }
        byte[] get(long offset) throws IOException {
            output.flush();
            file.seek(offset);
            int length = file.readInt();
            if (length < 0 || length > position - offset - 4) throw new IOException("临时记录长度异常");
            var item = new byte[length];
            file.readFully(item);
            return item;
        }
        void addLong(long item) throws IOException {
            output.writeLong(item);
            position += 8;
        }
        long getLong(long offset) throws IOException { output.flush(); file.seek(offset); return file.readLong(); }
        @Override public void close() throws IOException {
            try { output.close(); } finally { file.close(); }
        }
    }
}
