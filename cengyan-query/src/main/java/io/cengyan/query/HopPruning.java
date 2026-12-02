package io.cengyan.query;

import io.cengyan.CengyanException;
import io.cengyan.ErrorCode;
import io.cengyan.distributed.EntityCodec;
import io.cengyan.parser.Expr;
import io.cengyan.parser.Stmt;
import io.cengyan.protocol.proto.ClusterProtocol.Entity;
import io.cengyan.protocol.proto.ClusterProtocol.GraphDefinition;
import io.cengyan.protocol.proto.ClusterProtocol.Value;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/** 固定起点上的可提前判定的边列表谓词。下标从模式起点算起。 */
final class HopPruning {
    static final HopPruning NONE = new HopPruning(Map.of(), 0);

    private record Predicate(int step, String property, String op, Expr threshold, boolean optional) {}
    private record EdgeProperty(Expr.Index index, String name, int step) {}
    private record Check(String property, String op, Number threshold) {
        boolean passes(Entity edge) {
            Object value = EntityCodec.object(edge.getPropertiesOrDefault(property, Value.getDefaultInstance()));
            if (value == null) return false;
            if (!(value instanceof Number number)) {
                throw new CengyanException(ErrorCode.TYPE_MISMATCH, "这两边的类型不能比较");
            }
            int comparison = number instanceof Double || threshold instanceof Double
                    ? Double.compare(number.doubleValue(), threshold.doubleValue())
                    : Long.compare(number.longValue(), threshold.longValue());
            return switch (op) {
                case ">" -> comparison > 0;
                case ">=" -> comparison >= 0;
                case "<" -> comparison < 0;
                case "<=" -> comparison <= 0;
                case "=" -> comparison == 0;
                case "<>" -> comparison != 0;
                default -> throw new IllegalStateException("未知的逐跳比较运算符");
            };
        }
    }

    record Shape(Expr startId, List<Predicate> predicates) {
        HopPruning bind(GraphDefinition graph, Stmt.EdgePat edge, ExprEval eval) {
            if (predicates.isEmpty()) return NONE;
            if (edge.direction() == Stmt.EdgePat.Direction.ANY || edge.typeName() == null || edge.where() != null
                    || edge.rank() != null || !edge.properties().isEmpty()) return null;
            var type = EntityCodec.type(graph, false, edge.typeName());
            if (type == null) return null;
            Map<Integer, List<Check>> checks = new HashMap<>();
            int minimum = 0;
            for (var predicate : predicates) {
                // 只对类型确定且比较本身不会抛错的属性提前过滤。
                if (type.getPropertiesList().stream().noneMatch(property -> property.getName().equals(predicate.property())
                        && numericType(property.getType()))) return null;
                Object threshold;
                try { threshold = eval.eval(predicate.threshold()); }
                catch (CengyanException ex) { return null; }
                if (!(threshold instanceof Long || threshold instanceof Integer || threshold instanceof Double)) return null;
                checks.computeIfAbsent(predicate.step(), ignored -> new ArrayList<>())
                        .add(new Check(predicate.property(), predicate.op(), (Number) threshold));
                if (!predicate.optional()) minimum = Math.max(minimum, predicate.step() + 1);
            }
            return new HopPruning(checks, minimum);
        }
    }

    static Shape analyze(Expr where, String start, String edge) {
        if (where == null || start == null) return null;
        var terms = new ArrayList<Expr>();
        conjuncts(where, terms);
        Expr id = null;
        var predicates = new ArrayList<Predicate>();
        for (Expr term : terms) {
            if (term instanceof Expr.Binary comparison && comparison.op().equals("=")) {
                Expr anchor = isId(comparison.left(), start) ? comparison.right()
                        : isId(comparison.right(), start) ? comparison.left() : null;
                if (anchor != null && constant(anchor)) {
                    if (id != null) return null;
                    id = anchor;
                    continue;
                }
            }
            var predicate = predicate(term, edge);
            if (predicate == null) return null;
            predicates.add(predicate);
        }
        return id == null ? null : new Shape(id, List.copyOf(predicates));
    }

    private static void conjuncts(Expr expr, List<Expr> terms) {
        if (expr instanceof Expr.Binary and && and.op().equals("AND")) {
            conjuncts(and.left(), terms);
            conjuncts(and.right(), terms);
        } else terms.add(expr);
    }

    private static Predicate predicate(Expr expr, String edge) {
        if (expr instanceof Expr.Binary or && or.op().equals("OR")) {
            if (or.left() instanceof Expr.IsNull missing && !missing.negated()) return compare(or.right(), edge, missing.value());
            if (or.right() instanceof Expr.IsNull missing && !missing.negated()) return compare(or.left(), edge, missing.value());
            return null;
        }
        return compare(expr, edge, null);
    }

    private static Predicate compare(Expr expr, String edge, Expr missing) {
        if (!(expr instanceof Expr.Binary pair)) return null;
        String op = pair.op();
        String reverse = switch (op) {
            case ">" -> "<";
            case ">=" -> "<=";
            case "<" -> ">";
            case "<=" -> ">=";
            case "=", "<>" -> op;
            default -> null;
        };
        if (reverse == null) return null;
        EdgeProperty property = property(pair.left(), edge);
        Expr threshold = pair.right();
        if (property == null) {
            property = property(pair.right(), edge);
            threshold = pair.left();
            op = reverse;
        }
        if (property == null || !constant(threshold) || missing != null && !property.index().equals(missing)) return null;
        return new Predicate(property.step(), property.name(), op, threshold, missing != null);
    }

    private static EdgeProperty property(Expr expr, String edge) {
        if (!(expr instanceof Expr.Field field) || !(field.value() instanceof Expr.Index index) || index.end() != null
                || !(index.value() instanceof Expr.Variable variable) || !variable.name().equals(edge)
                || !(index.start() instanceof Expr.Literal literal) || !(literal.value() instanceof Long step)
                || step < 0 || step >= 32 || List.of("id", "type", "src", "dst", "properties").contains(field.name())) return null;
        return new EdgeProperty(index, field.name(), step.intValue());
    }

    private static boolean isId(Expr expr, String start) {
        return expr instanceof Expr.Call call && call.name().equalsIgnoreCase("id") && call.args().size() == 1
                && call.args().getFirst() instanceof Expr.Variable variable && variable.name().equals(start);
    }

    private static boolean constant(Expr expr) { return expr instanceof Expr.Literal || expr instanceof Expr.Param; }

    private static boolean numericType(String type) {
        return type.equalsIgnoreCase("DOUBLE") || type.equalsIgnoreCase("INT") || type.equalsIgnoreCase("INT64");
    }

    private final Map<Integer, List<Check>> steps;
    private final int minimum;

    private HopPruning(Map<Integer, List<Check>> steps, int minimum) {
        this.steps = steps;
        this.minimum = minimum;
    }

    int minimum(int requested) { return Math.max(requested, minimum); }

    boolean active(int depth) { return steps.containsKey(depth); }

    List<Entity> filter(int depth, List<Entity> edges, Runnable checkCanceled) {
        var checks = steps.get(depth);
        if (checks == null) return edges;
        var kept = new ArrayList<Entity>();
        candidates:
        for (var edge : edges) {
            checkCanceled.run();
            for (var check : checks) if (!check.passes(edge)) continue candidates;
            kept.add(edge);
        }
        return kept;
    }
}
