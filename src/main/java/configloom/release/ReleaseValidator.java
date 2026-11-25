package configloom.release;

import configloom.catalog.ContextCatalog;
import configloom.catalog.LayerSet;
import configloom.Json;
import configloom.Metrics;
import configloom.Problem;
import configloom.resolve.DocumentResolver;
import configloom.template.TemplateProblem;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

public final class ReleaseValidator {
    private static final int MAX_REPORTED = 32;

    public record Issue(Map<String, Object> context, Map<String, Object> explanation) {
        public Map<String, Object> json() {
            return Json.object("context", context, "explanation", explanation);
        }
    }

    public record Summary(int contexts, int invalid, List<Issue> issues) {
        public boolean valid() {
            return invalid == 0;
        }

        public Map<String, Object> json() {
            return Json.object("valid", valid(), "contexts", contexts, "invalid", invalid,
                    "issues", issues.stream().map(Issue::json).toList());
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
        var contexts = catalog.contexts(material.tenant());
        var errors = new ArrayList<Issue>();
        int invalid = 0;
        for (var context : contexts) {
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
        return new Summary(contexts.size(), invalid, List.copyOf(errors));
    }
}
