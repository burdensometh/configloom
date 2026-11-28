package configloom.release;

import configloom.catalog.ContextCatalog;
import configloom.catalog.ContextKey;
import configloom.catalog.LayerSet;
import configloom.Json;
import configloom.Metrics;
import configloom.Problem;
import configloom.resolve.DocumentResolver;
import configloom.template.TemplateProblem;

import java.io.IOException;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

public final class ReleaseValidator {
    private static final int MAX_REPORTED = 32;

    public record Issue(Map<String, Object> context, Map<String, Object> explanation) {
        public Map<String, Object> json() {
            return Json.object("context", context, "explanation", explanation);
        }
    }

    public record Summary(int contexts, int evaluated, int invalid, List<Issue> issues) {
        public boolean valid() {
            return invalid == 0;
        }

        public Map<String, Object> json() {
            return Json.object("valid", valid(), "contexts", contexts, "evaluated", evaluated,
                    "invalid", invalid, "issues", issues.stream().map(Issue::json).toList());
        }
    }

    private final DocumentResolver resolver;
    private final ContextCatalog catalog;
    private final Metrics metrics;

    public ReleaseValidator(DocumentResolver resolver, ContextCatalog catalog, Metrics metrics) {
        this.resolver = resolver;
        this.catalog = catalog;
        this.metrics = metrics;
    }

    public Summary check(LayerSet material, long revision) throws IOException {
        return check(catalog.contexts(material.tenant()), material, revision);
    }

    public Summary check(LayerSet previous, LayerSet candidate, long revision) throws IOException {
        List<ContextKey> affected = Impact.affected(catalog, previous, candidate);
        Summary summary = check(affected, candidate, revision);
        metrics.add(Metrics.Count.CANDIDATE_SKIPPED, summary.contexts() - summary.evaluated());
        return summary;
    }

    private Summary check(List<ContextKey> targets, LayerSet material, long revision) throws IOException {
        var contexts = catalog.contexts(material.tenant());
        Set<ContextKey> selected = new HashSet<>(targets);
        var errors = new ArrayList<Issue>();
        int invalid = 0;
        int evaluated = 0;
        for (var context : contexts) {
            if (!selected.contains(context)) continue;
            evaluated++;
            metrics.increment(Metrics.Count.CANDIDATE_CONTEXTS);
            Map<String, Object> detail = null;
            try {
                resolver.resolve(material, context, revision);
            } catch (TemplateProblem failure) {
                detail = failure.json();
            } catch (Problem failure) {
                if (failure.status() != 422) throw failure;
                detail = failure.body();
            }
            if (detail != null) {
                invalid++;
                if (errors.size() < MAX_REPORTED) errors.add(new Issue(context.json(), detail));
            }
        }
        return new Summary(contexts.size(), evaluated, invalid, List.copyOf(errors));
    }
}
