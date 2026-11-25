package configloom.resolve;

import configloom.catalog.ContextKey;
import configloom.catalog.Definition;
import configloom.catalog.LayerSet;
import configloom.catalog.Scope;
import configloom.Metrics;

import java.util.Collections;
import java.util.Map;
import java.util.TreeMap;

public final class OverlayResolver {
    public record Winner(Scope scope, Definition definition) {}

    private final Metrics metrics;

    public OverlayResolver(Metrics metrics) {
        this.metrics = metrics;
    }

    public Map<String, Winner> merge(LayerSet layers, ContextKey context) {
        if (!layers.tenant().equals(context.tenant())) {
            throw new IllegalArgumentException("material belongs to another tenant");
        }
        var winners = new TreeMap<String, Winner>();
        read(winners, layers, Scope.tenant());
        read(winners, layers, Scope.environment(context.environment()));
        read(winners, layers, Scope.application(context));
        return Collections.unmodifiableMap(winners);
    }

    private void read(Map<String, Winner> winners, LayerSet layers, Scope scope) {
        Map<String, Definition> layer = layers.layer(scope);
        metrics.add(Metrics.Count.OVERLAY_DEFINITIONS, layer.size());
        layer.forEach((key, definition) -> winners.put(key, new Winner(scope, definition)));
    }
}
