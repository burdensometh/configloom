package configloom.template;

import configloom.Json;
import configloom.catalog.Definition;
import configloom.catalog.Names;

import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;

/**
 * Codec for the explicitly identified compiled template representation. A compiled template is
 * stored as a definition value object {"compiled":1,"source":...,"parts":[...]} that keeps the
 * original template text next to its parsed parts. Definition identity is computed from the
 * canonical text form, so the same template has the same digest in either representation.
 */
public final class CompiledTemplate {
    private CompiledTemplate() {}

    public static Definition compile(String key, String source) {
        var parsed = TemplateParser.parse(key, source);
        var parts = new ArrayList<Object>(parsed.parts().size());
        for (TemplateParser.Part part : parsed.parts()) {
            if (part instanceof TemplateParser.Text text) {
                parts.add(Json.object("text", text.value()));
            } else if (part instanceof TemplateParser.Reference reference) {
                parts.add(Json.object("ref", reference.key()));
            }
        }
        return new Definition(Definition.Kind.TEMPLATE,
                Json.object("compiled", 1, "source", source, "parts", List.copyOf(parts)));
    }

    public static TemplateParser.Parsed parse(String key, Definition definition) {
        Object value = definition.value();
        if (value instanceof String text) return TemplateParser.parse(key, text);
        String source = Definition.compiledSource(value);
        var parts = new ArrayList<TemplateParser.Part>();
        var dependencies = new LinkedHashSet<String>();
        for (Object item : Json.array(Json.map(value).get("parts"))) {
            TemplateParser.Part part = decode(key, item);
            if (part instanceof TemplateParser.Reference reference) dependencies.add(reference.key());
            parts.add(part);
        }
        var parsed = new TemplateParser.Parsed(List.copyOf(parts), List.copyOf(dependencies),
                parts.size() == 1 && parts.getFirst() instanceof TemplateParser.Reference);
        if (!TemplateParser.parse(key, source).parts().equals(parsed.parts())) {
            throw new TemplateProblem("TEMPLATE_COMPILED", key, List.of(key),
                    "compiled template parts do not match their source");
        }
        return parsed;
    }

    private static TemplateParser.Part decode(String key, Object item) {
        try {
            Map<String, Object> entry = Json.map(item);
            if (entry.size() == 1 && entry.containsKey("text")) {
                return new TemplateParser.Text(Json.string(entry.get("text")));
            }
            if (entry.size() == 1 && entry.containsKey("ref")) {
                return new TemplateParser.Reference(Names.key(Json.string(entry.get("ref"))));
            }
            throw new IllegalArgumentException("part must hold exactly one text or ref field");
        } catch (IllegalArgumentException malformed) {
            throw new TemplateProblem("TEMPLATE_COMPILED", key, List.of(key),
                    "compiled template part is invalid: " + malformed.getMessage());
        }
    }
}
