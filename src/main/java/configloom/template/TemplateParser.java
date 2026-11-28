package configloom.template;

import configloom.Json;
import configloom.catalog.Names;

import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;

public final class TemplateParser {
    public sealed interface Part permits Text, Reference, OptionalReference {}
    public record Text(String value) implements Part {}
    public record Reference(String key) implements Part {}
    /** A reference that may be unreadable, paired with an explicit fallback scalar. */
    public record OptionalReference(String key, Object fallback) implements Part {}
    public record Parsed(List<Part> parts, List<String> dependencies, boolean wholeReference) {}

    private static final int MAX_REFERENCES = 256;

    /**
     * Accepted fallback separators, longest first so a two-character operator wins a tie.
     * The documented form is {@code {{key ?? fallback}}}; the aliases are unambiguous because
     * configuration keys may only contain letters, digits, dots, underscores and hyphens.
     */
    private static final List<String> FALLBACK_OPERATORS =
            List.of("??", "?:", ":-", "||", "|", "?", ":");

    private TemplateParser() {}

    public static Parsed parse(String key, String source) {
        var parts = new ArrayList<Part>();
        var dependencies = new LinkedHashSet<String>();
        var text = new StringBuilder();
        int referenceCount = 0;
        for (int offset = 0; offset < source.length();) {
            if (source.startsWith("\\{{", offset)) {
                text.append("{{");
                offset += 3;
            } else if (source.startsWith("{{", offset)) {
                int end = source.indexOf("}}", offset + 2);
                if (end < 0) throw invalid(key, "unterminated reference");
                Part part = reference(key, source.substring(offset + 2, end).strip());
                if (++referenceCount > MAX_REFERENCES) throw invalid(key, "too many references in a template");
                if (!text.isEmpty()) {
                    parts.add(new Text(text.toString()));
                    text.setLength(0);
                }
                parts.add(part);
                dependencies.add(part instanceof OptionalReference optional ? optional.key() : ((Reference) part).key());
                offset = end + 2;
            } else {
                text.append(source.charAt(offset++));
            }
        }
        if (!text.isEmpty() || parts.isEmpty()) parts.add(new Text(text.toString()));
        boolean whole = parts.size() == 1
                && (parts.getFirst() instanceof Reference || parts.getFirst() instanceof OptionalReference);
        return new Parsed(List.copyOf(parts), List.copyOf(dependencies), whole);
    }

    private static Part reference(String key, String content) {
        try {
            Names.key(content);
            return new Reference(content);
        } catch (IllegalArgumentException notAPlainKey) {
            // Not a plain key: try the optional-reference form below.
        }
        // An optional marker may precede the key: {{?key ?? fallback}}.
        String body = content.startsWith("?") ? content.substring(1).strip() : content;
        int at = -1;
        String operator = null;
        for (String candidate : FALLBACK_OPERATORS) {
            int index = body.indexOf(candidate);
            if (index >= 0 && (at < 0 || index < at)) {
                at = index;
                operator = candidate;
            }
        }
        if (operator == null) throw invalid(key, "reference must be a key in the same context");
        String name = body.substring(0, at).strip();
        String raw = body.substring(at + operator.length()).strip();
        try {
            Names.key(name);
        } catch (IllegalArgumentException invalid) {
            throw invalid(key, "reference must be a key in the same context");
        }
        if (raw.isEmpty()) throw invalid(key, "fallback requires a scalar value");
        return new OptionalReference(name, fallback(key, raw));
    }

    private static Object fallback(String key, String raw) {
        Object parsed;
        try {
            parsed = Json.parse(raw);
        } catch (IllegalArgumentException notJson) {
            // An unquoted fallback is a plain string scalar.
            return raw;
        }
        if (parsed instanceof java.util.Map<?, ?> || parsed instanceof java.util.List<?>) {
            throw invalid(key, "fallback must be a scalar value");
        }
        return parsed;
    }

    private static TemplateProblem invalid(String key, String message) {
        return new TemplateProblem("TEMPLATE_SYNTAX", key, List.of(key), message);
    }
}
