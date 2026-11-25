package configloom.template;

import configloom.catalog.Definition;
import configloom.Metrics;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

public final class ReferenceGraph {
    public record Node(Definition definition, TemplateParser.Parsed template) {
        public List<String> dependencies() {
            return template == null ? List.of() : template.dependencies();
        }
    }

    private static final int MAX_KEYS = 4096;
    private static final int MAX_EDGES = 16_384;
    private final Map<String, Node> nodes;
    private final Map<String, List<String>> dependents;

    private ReferenceGraph(Map<String, Node> nodes, Map<String, List<String>> dependents) {
        this.nodes = Collections.unmodifiableMap(nodes);
        this.dependents = Collections.unmodifiableMap(dependents);
    }

    public static ReferenceGraph bind(Map<String, Definition> winners, Metrics metrics) {
        if (winners.size() > MAX_KEYS) {
            throw new TemplateProblem("GRAPH_BUDGET", null, List.of(), "too many winning keys");
        }
        var nodes = new TreeMap<String, Node>();
        var reverse = new TreeMap<String, List<String>>();
        int edges = 0;
        for (var entry : new TreeMap<>(winners).entrySet()) {
            String key = entry.getKey();
            Definition definition = entry.getValue();
            var parsed = definition.kind() == Definition.Kind.TEMPLATE
                    ? TemplateParser.parse(key, (String) definition.value()) : null;
            Node node = new Node(definition, parsed);
            nodes.put(key, node);
            edges += node.dependencies().size();
            if (edges > MAX_EDGES) {
                throw new TemplateProblem("GRAPH_BUDGET", key, List.of(key), "too many reference edges");
            }
            for (String dependency : node.dependencies()) {
                reverse.computeIfAbsent(dependency, ignored -> new ArrayList<>()).add(key);
            }
        }
        reverse.replaceAll((key, entries) -> List.copyOf(entries));
        metrics.add(Metrics.Count.GRAPH_EDGES, edges);
        return new ReferenceGraph(nodes, reverse);
    }

    public Map<String, Node> nodes() {
        return nodes;
    }

    public Map<String, List<String>> dependents() {
        return dependents;
    }
}
