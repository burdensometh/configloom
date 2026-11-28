package configloom.resolve;

import configloom.catalog.Definition;
import configloom.catalog.Scope;
import configloom.Json;
import configloom.template.ReferenceEvaluator;

import java.util.List;
import java.util.Map;

public record Origin(DefinitionRef winner, List<DefinitionRef> dependencies, List<FallbackRef> fallbacks) {
    public record DefinitionRef(String key, Scope scope, String digest, Definition.Kind kind) {
        public Map<String, Object> json() {
            return Json.object("key", key, "scope", scope.json(), "definition", digest, "kind", kind.name());
        }
    }

    /** A reference that could not be read, so its declared fallback scalar was selected. */
    public record FallbackRef(String key, ReferenceEvaluator.FallbackReason reason, DefinitionRef definition) {
        public Map<String, Object> json() {
            var body = new java.util.LinkedHashMap<String, Object>();
            body.put("key", key);
            body.put("reason", reason.name());
            if (definition != null) body.put("definition", definition.json());
            return body;
        }
    }

    public Origin {
        dependencies = List.copyOf(dependencies);
        fallbacks = List.copyOf(fallbacks);
    }

    public Origin(DefinitionRef winner, List<DefinitionRef> dependencies) {
        this(winner, dependencies, List.of());
    }

    public Map<String, Object> json() {
        var body = new java.util.LinkedHashMap<String, Object>();
        body.put("winner", winner.json());
        body.put("dependencies", dependencies.stream().map(DefinitionRef::json).toList());
        if (!fallbacks.isEmpty()) {
            body.put("fallbacks", fallbacks.stream().map(FallbackRef::json).toList());
        }
        return body;
    }
}
