package configloom.template;

import configloom.catalog.Definition;
import configloom.Json;
import configloom.Metrics;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;

public final class ReferenceEvaluator {
    public record Value(Object data, List<String> trace, int depth) {}

    private static final int MAX_DEPTH = 64;
    private static final int MAX_TRACE = 1024;
    private static final int MAX_TEXT = 64 * 1024;
    private static final int MAX_DOCUMENT_TRACE = 256 * 1024;

    private final ReferenceGraph graph;
    private final Metrics metrics;
    private final Map<String, Value> values = new TreeMap<>();
    private final List<String> chain = new ArrayList<>();
    private final Set<String> visiting = new HashSet<>();

    public ReferenceEvaluator(ReferenceGraph graph, Metrics metrics) {
        this.graph = graph;
        this.metrics = metrics;
    }

    public Map<String, Value> all() {
        int entries = 0;
        for (var entry : graph.nodes().entrySet()) {
            if (entry.getValue().definition().kind() == Definition.Kind.MASK) continue;
            Value value = visit(entry.getKey());
            entries += value.trace().size();
            if (entries > MAX_DOCUMENT_TRACE) {
                throw error("GRAPH_BUDGET", entry.getKey(), "document provenance budget exceeded");
            }
        }
        return Collections.unmodifiableMap(new TreeMap<>(values));
    }

    private Value visit(String key) {
        Value cached = values.get(key);
        if (cached != null) {
            if (chain.size() + cached.depth() > MAX_DEPTH) {
                throw error("GRAPH_BUDGET", key, "reference depth exceeded");
            }
            return cached;
        }
        metrics.increment(Metrics.Count.GRAPH_VISITS);
        var node = graph.nodes().get(key);
        if (node == null) throw error("MISSING_REFERENCE", key, "reference names an absent key");
        if (node.definition().kind() == Definition.Kind.MASK) {
            throw error("MASKED_REFERENCE", key, "reference names a masked key");
        }
        if (visiting.contains(key)) throw error("REFERENCE_CYCLE", key, "reference graph has a cycle");
        if (chain.size() >= MAX_DEPTH) throw error("GRAPH_BUDGET", key, "reference depth exceeded");
        chain.add(key);
        visiting.add(key);
        try {
            Value value = node.template() == null ? new Value(node.definition().value(), List.of(), 1)
                    : template(key, node.template());
            values.put(key, value);
            return value;
        } finally {
            chain.removeLast();
            visiting.remove(key);
        }
    }

    private Value template(String key, TemplateParser.Parsed parsed) {
        int depth = 1;
        var trace = new LinkedHashSet<String>();
        var text = new StringBuilder();
        for (var part : parsed.parts()) {
            if (part instanceof TemplateParser.Text literal) {
                text.append(literal.value());
            } else if (part instanceof TemplateParser.Reference reference) {
                var value = visit(reference.key());
                Object data = value.data();
                if (data instanceof Map<?, ?> || data instanceof List<?>) {
                    throw error("NON_SCALAR_REFERENCE", reference.key(), "only scalar references are supported");
                }
                trace.add(reference.key());
                trace.addAll(value.trace());
                depth = Math.max(depth, 1 + value.depth());
                if (trace.size() > MAX_TRACE) throw error("GRAPH_BUDGET", key, "reference provenance budget exceeded");
                if (parsed.wholeReference()) return new Value(data, List.copyOf(trace), depth);
                text.append(data instanceof String str ? str : Json.stringify(data));
            }
            if (text.length() > MAX_TEXT) throw error("GRAPH_BUDGET", key, "rendered template exceeds character limit");
        }
        return new Value(text.toString(), List.copyOf(trace), depth);
    }

    private TemplateProblem error(String code, String key, String message) {
        var path = new ArrayList<>(chain);
        if (path.isEmpty() || !path.getLast().equals(key) || code.equals("REFERENCE_CYCLE")) path.add(key);
        return new TemplateProblem(code, key, path, message);
    }
}
