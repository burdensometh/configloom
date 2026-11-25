package configloom.template;

import configloom.catalog.Names;

import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;

public final class TemplateParser {
    public sealed interface Part permits Text, Reference {}
    public record Text(String value) implements Part {}
    public record Reference(String key) implements Part {}
    public record Parsed(List<Part> parts, List<String> dependencies, boolean wholeReference) {}

    private static final int MAX_REFERENCES = 256;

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
                String reference = source.substring(offset + 2, end).strip();
                try {
                    Names.key(reference);
                } catch (IllegalArgumentException invalid) {
                    throw invalid(key, "reference must be a key in the same context");
                }
                if (++referenceCount > MAX_REFERENCES) throw invalid(key, "too many references in a template");
                if (!text.isEmpty()) {
                    parts.add(new Text(text.toString()));
                    text.setLength(0);
                }
                parts.add(new Reference(reference));
                dependencies.add(reference);
                offset = end + 2;
            } else {
                text.append(source.charAt(offset++));
            }
        }
        if (!text.isEmpty() || parts.isEmpty()) parts.add(new Text(text.toString()));
        return new Parsed(List.copyOf(parts), List.copyOf(dependencies),
                parts.size() == 1 && parts.getFirst() instanceof Reference);
    }

    private static TemplateProblem invalid(String key, String message) {
        return new TemplateProblem("TEMPLATE_SYNTAX", key, List.of(key), message);
    }
}
