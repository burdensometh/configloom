package configloom.resolve;

import configloom.catalog.ContextKey;
import configloom.catalog.Definition;
import configloom.catalog.LayerSet;
import configloom.Boundary;
import configloom.Metrics;
import configloom.template.ReferenceEvaluator;
import configloom.template.ReferenceGraph;

import java.io.IOException;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

public final class DocumentResolver {
    private final OverlayResolver overlay;
    private final Metrics metrics;
    private final Boundary boundary;
    private final int byteLimit;

    public DocumentResolver(Metrics metrics, Boundary boundary, int byteLimit) {
        this.overlay = new OverlayResolver(metrics);
        this.metrics = metrics;
        this.boundary = boundary;
        this.byteLimit = byteLimit;
    }

    public EffectiveDocument resolve(LayerSet material, ContextKey context, long revision) throws IOException {
        metrics.increment(Metrics.Count.CONTEXT_EVALUATIONS);
        var winners = overlay.merge(material, context);
        boundary.at(Boundary.Point.AFTER_OVERLAY);
        Map<String, Definition> definitions = new TreeMap<>();
        winners.forEach((name, winner) -> definitions.put(name, winner.definition()));
        var graph = ReferenceGraph.bind(definitions, metrics);
        var values = new ReferenceEvaluator(graph).all();
        var fields = new TreeMap<String, EffectiveDocument.Field>();
        winners.forEach((key, winner) -> {
            var source = ref(key, winner);
            if (winner.definition().kind() == Definition.Kind.MASK) {
                fields.put(key, new EffectiveDocument.Field(true, null, new Origin(source, List.of())));
                return;
            }
            var resolved = values.get(key);
            var references = resolved.trace().stream().map(name -> ref(name, winners.get(name))).toList();
            var fallbacks = resolved.fallbacks().stream()
                    .map(fallback -> new Origin.FallbackRef(fallback.key(), fallback.reason(),
                            fallback.reason() == ReferenceEvaluator.FallbackReason.MASKED
                                    ? ref(fallback.key(), winners.get(fallback.key())) : null))
                    .toList();
            fields.put(key, new EffectiveDocument.Field(false, resolved.data(),
                    new Origin(source, references, fallbacks)));
        });
        return new EffectiveDocument(context, revision, fields, byteLimit);
    }

    private static Origin.DefinitionRef ref(String key, OverlayResolver.Winner winner) {
        return new Origin.DefinitionRef(key, winner.scope(), winner.definition().digest(), winner.definition().kind());
    }
}
