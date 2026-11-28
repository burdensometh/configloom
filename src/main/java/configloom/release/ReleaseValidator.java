package configloom.release;

import configloom.catalog.ContextCatalog;
import configloom.catalog.LayerSet;
import configloom.Json;
import configloom.Metrics;
import configloom.Problem;
import configloom.contract.Contract;
import configloom.contract.ContractRef;
import configloom.resolve.DocumentResolver;
import configloom.resolve.EffectiveDocument;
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

    public record Summary(int contexts, int invalid, int contractViolations, ContractRef contract, List<Issue> issues) {
        public boolean valid() {
            return invalid == 0;
        }

        public Map<String, Object> json() {
            return Json.object("valid", valid(), "contexts", contexts, "invalid", invalid,
                    "contractViolations", contractViolations,
                    "contract", contract == null ? null : contract.json(),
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

    /**
     * Resolves every registered context once and applies both template resolution and the
     * given contract (when non-null) to the final evaluated document of each context.
     */
    public Summary check(LayerSet material, long revision, Contract contract) throws IOException {
        var contexts = catalog.contexts(material.tenant());
        var errors = new ArrayList<Issue>();
        int invalid = 0;
        int contractViolations = 0;
        for (var context : contexts) {
            metrics.increment(Metrics.Count.CANDIDATE_CONTEXTS);
            var details = new ArrayList<Map<String, Object>>();
            EffectiveDocument document = null;
            try {
                document = resolver.resolve(material, context, revision);
            } catch (TemplateProblem failure) {
                details.add(failure.json());
            } catch (Problem failure) {
                if (failure.status() != 422) throw failure;
                details.add(failure.body());
            }
            if (document != null && contract != null) {
                for (var violation : contract.violations(document)) {
                    contractViolations++;
                    details.add(violation.json());
                }
            }
            if (!details.isEmpty()) {
                invalid++;
                for (var detail : details) {
                    if (errors.size() < MAX_REPORTED) errors.add(new Issue(context.json(), detail));
                }
            }
        }
        return new Summary(contexts.size(), invalid, contractViolations,
                contract == null ? null : contract.ref(), List.copyOf(errors));
    }
}
