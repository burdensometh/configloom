package configloom.resolve;

import configloom.catalog.Definition;
import configloom.catalog.Scope;
import configloom.Json;

import java.util.List;
import java.util.Map;

public record Origin(DefinitionRef winner, List<DefinitionRef> dependencies) {
    public record DefinitionRef(String key, Scope scope, String digest, Definition.Kind kind) {
        public Map<String, Object> json() {
            return Json.object("key", key, "scope", scope.json(), "definition", digest, "kind", kind.name());
        }
    }

    public Origin {
        dependencies = List.copyOf(dependencies);
    }

    public Map<String, Object> json() {
        return Json.object("winner", winner.json(), "dependencies", dependencies.stream().map(DefinitionRef::json).toList());
    }
}
