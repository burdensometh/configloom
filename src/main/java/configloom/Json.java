package configloom;

import java.math.BigDecimal;
import java.nio.ByteBuffer;
import java.nio.charset.CodingErrorAction;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

public final class Json {
    private static final int MAX_DEPTH = 64;
    private static final int MAX_NUMBER = 512;
    private static final int MAX_NUMBER_TOKEN = 1100;

    private Json() {}

    public static Object parse(byte[] utf8) {
        try {
            return parse(StandardCharsets.UTF_8.newDecoder()
                    .onMalformedInput(CodingErrorAction.REPORT)
                    .onUnmappableCharacter(CodingErrorAction.REPORT)
                    .decode(ByteBuffer.wrap(utf8)).toString());
        } catch (java.nio.charset.CharacterCodingException error) {
            throw new IllegalArgumentException("invalid UTF-8", error);
        }
    }

    public static Object parse(String input) {
        var parser = new Parser(input);
        Object value = parser.value(0);
        parser.whitespace();
        if (parser.more()) {
            throw parser.error("trailing content");
        }
        return value;
    }

    public static byte[] bytes(Object value) {
        return stringify(value).getBytes(StandardCharsets.UTF_8);
    }

    public static String stringify(Object value) {
        var text = new StringBuilder();
        write(text, value, 0);
        return text.toString();
    }

    public static String digest(Object value) {
        return digestBytes(bytes(value));
    }

    public static String digestBytes(byte[] value) {
        try {
            return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(value));
        } catch (NoSuchAlgorithmException impossible) {
            throw new IllegalStateException(impossible);
        }
    }

    public static Object freeze(Object value) {
        return parse(bytes(value));
    }

    public static Map<String, Object> object(Object... pairs) {
        var result = new LinkedHashMap<String, Object>();
        for (int i = 0; i < pairs.length; i += 2) {
            result.put((String) pairs[i], pairs[i + 1]);
        }
        return Collections.unmodifiableMap(result);
    }

    public static Map<String, Object> map(Object value) {
        if (!(value instanceof Map<?, ?> source)) {
            throw new IllegalArgumentException("expected JSON object");
        }
        var result = new LinkedHashMap<String, Object>();
        for (var entry : source.entrySet()) {
            if (!(entry.getKey() instanceof String key)) {
                throw new IllegalArgumentException("expected JSON object key");
            }
            result.put(key, entry.getValue());
        }
        return Collections.unmodifiableMap(result);
    }

    public static List<?> array(Object value) {
        if (!(value instanceof List<?> list)) {
            throw new IllegalArgumentException("expected JSON array");
        }
        return list;
    }

    public static String string(Object value) {
        if (!(value instanceof String str)) {
            throw new IllegalArgumentException("expected JSON string");
        }
        return str;
    }

    public static long integer(Object value) {
        try {
            if (value instanceof BigDecimal decimal) {
                return decimal.longValueExact();
            }
            if (value instanceof Integer i) {
                return i.longValue();
            }
            if (value instanceof Long l) {
                return l;
            }
        } catch (ArithmeticException error) {
            throw new IllegalArgumentException("integer outside signed 64-bit range", error);
        }
        throw new IllegalArgumentException("expected JSON integer");
    }

    public static boolean bool(Object value) {
        if (!(value instanceof Boolean flag)) {
            throw new IllegalArgumentException("expected JSON boolean");
        }
        return flag;
    }

    public static Object required(Map<String, Object> data, String key) {
        if (!data.containsKey(key)) {
            throw new IllegalArgumentException("missing field " + key);
        }
        return data.get(key);
    }

    public static void fields(Map<String, Object> data, String... permitted) {
        var keys = java.util.Set.of(permitted);
        for (String key : data.keySet()) {
            if (!keys.contains(key)) {
                throw new IllegalArgumentException("unknown field " + key);
            }
        }
    }

    private static void write(StringBuilder text, Object value, int depth) {
        if (depth > MAX_DEPTH) {
            throw new IllegalArgumentException("JSON nesting limit exceeded");
        }
        switch (value) {
            case null -> text.append("null");
            case String s -> quote(text, s);
            case Boolean b -> text.append(b);
            case Integer i -> text.append(i);
            case Long l -> text.append(l);
            case BigDecimal n -> text.append(canonical(n));
            case Map<?, ?> m -> {
                var ordered = new TreeMap<>(map(m));
                text.append('{');
                boolean comma = false;
                for (var entry : ordered.entrySet()) {
                    if (comma) text.append(',');
                    comma = true;
                    quote(text, entry.getKey());
                    text.append(':');
                    write(text, entry.getValue(), depth + 1);
                }
                text.append('}');
            }
            case List<?> list -> {
                text.append('[');
                boolean comma = false;
                for (Object item : list) {
                    if (comma) text.append(',');
                    comma = true;
                    write(text, item, depth + 1);
                }
                text.append(']');
            }
            default -> throw new IllegalArgumentException("not a supported JSON value");
        }
    }

    private static String canonical(BigDecimal number) {
        BigDecimal compact = number.stripTrailingZeros();
        if (compact.precision() > MAX_NUMBER || Math.abs((long) compact.scale()) > MAX_NUMBER) {
            throw new IllegalArgumentException("JSON number outside precision or scale bounds");
        }
        return compact.toPlainString();
    }

    private static void quote(StringBuilder output, String s) {
        output.append('"');
        for (int i = 0; i < s.length(); i++) {
            char ch = s.charAt(i);
            switch (ch) {
                case '"' -> output.append("\\\"");
                case '\\' -> output.append("\\\\");
                case '\n' -> output.append("\\n");
                case '\r' -> output.append("\\r");
                case '\t' -> output.append("\\t");
                case '\b' -> output.append("\\b");
                case '\f' -> output.append("\\f");
                default -> {
                    if (ch < 32) {
                        output.append("\\u00").append(HexFormat.of().toHexDigits((byte) ch));
                    } else if (Character.isHighSurrogate(ch)) {
                        if (i + 1 == s.length() || !Character.isLowSurrogate(s.charAt(i + 1))) {
                            throw new IllegalArgumentException("isolated JSON high surrogate");
                        }
                        output.append(ch).append(s.charAt(++i));
                    } else if (Character.isLowSurrogate(ch)) {
                        throw new IllegalArgumentException("isolated JSON low surrogate");
                    } else {
                        output.append(ch);
                    }
                }
            }
        }
        output.append('"');
    }

    private static final class Parser {
        private final String input;
        private int i;

        Parser(String input) {
            this.input = input;
        }

        Object value(int depth) {
            if (depth > MAX_DEPTH) throw error("JSON nesting limit exceeded");
            whitespace();
            if (!more()) throw error("missing value");
            return switch (input.charAt(i)) {
                case '{' -> objectValue(depth + 1);
                case '[' -> listValue(depth + 1);
                case '"' -> text();
                case 't' -> literal("true", true);
                case 'f' -> literal("false", false);
                case 'n' -> literal("null", null);
                default -> number();
            };
        }

        private Map<String, Object> objectValue(int depth) {
            i++;
            var fields = new LinkedHashMap<String, Object>();
            whitespace();
            if (take('}')) return Collections.unmodifiableMap(fields);
            do {
                whitespace();
                String key = text();
                if (fields.containsKey(key)) throw error("duplicate object key " + key);
                whitespace();
                expect(':');
                fields.put(key, value(depth));
                whitespace();
                if (take('}')) return Collections.unmodifiableMap(fields);
            } while (take(','));
            throw error("expected object separator");
        }

        private List<Object> listValue(int depth) {
            i++;
            var values = new ArrayList<Object>();
            whitespace();
            if (take(']')) return Collections.unmodifiableList(values);
            do {
                values.add(value(depth));
                whitespace();
                if (take(']')) return Collections.unmodifiableList(values);
            } while (take(','));
            throw error("expected array separator");
        }

        private String text() {
            expect('"');
            var out = new StringBuilder();
            while (more()) {
                char ch = input.charAt(i++);
                if (ch == '"') {
                    String s = out.toString();
                    for (int j = 0; j < s.length(); j++) {
                        char part = s.charAt(j);
                        if (Character.isHighSurrogate(part)) {
                            if (++j >= s.length() || !Character.isLowSurrogate(s.charAt(j))) {
                                throw error("isolated high surrogate");
                            }
                        } else if (Character.isLowSurrogate(part)) {
                            throw error("isolated low surrogate");
                        }
                    }
                    return s;
                }
                if (ch < 32) throw error("control character in string");
                out.append(ch == '\\' ? escape() : ch);
            }
            throw error("unterminated string");
        }

        private char escape() {
            if (!more()) throw error("unfinished escape");
            return switch (input.charAt(i++)) {
                case '"', '\\', '/' -> input.charAt(i - 1);
                case 'b' -> '\b';
                case 'f' -> '\f';
                case 'n' -> '\n';
                case 'r' -> '\r';
                case 't' -> '\t';
                case 'u' -> unicode();
                default -> throw error("unknown string escape");
            };
        }

        private char unicode() {
            int value = 0;
            for (int digit = 0; digit < 4; digit++) {
                if (!more()) throw error("short unicode escape");
                int hex = Character.digit(input.charAt(i++), 16);
                if (hex < 0 || input.charAt(i - 1) > 127) throw error("invalid unicode escape");
                value = (value << 4) | hex;
            }
            return (char) value;
        }

        private BigDecimal number() {
            int first = i;
            take('-');
            if (!take('0')) digits();
            if (take('.')) digits();
            if (take('e') || take('E')) {
                if (!take('+')) take('-');
                digits();
            }
            if (i - first > MAX_NUMBER_TOKEN) throw error("number token exceeds bounds");
            try {
                BigDecimal number = new BigDecimal(input.substring(first, i)).stripTrailingZeros();
                canonical(number);
                return number;
            } catch (NumberFormatException bad) {
                throw error("invalid number");
            }
        }

        private void digits() {
            int first = i;
            while (more() && input.charAt(i) >= '0' && input.charAt(i) <= '9') i++;
            if (i == first) throw error("expected digit");
        }

        private Object literal(String word, Object value) {
            if (!input.startsWith(word, i)) throw error("invalid literal");
            i += word.length();
            return value;
        }

        private void expect(char expected) {
            if (!take(expected)) throw error("expected " + expected);
        }

        private boolean take(char expected) {
            if (!more() || input.charAt(i) != expected) return false;
            i++;
            return true;
        }

        private void whitespace() {
            while (more()) {
                char ch = input.charAt(i);
                if (ch != ' ' && ch != '\n' && ch != '\r' && ch != '\t') return;
                i++;
            }
        }

        private boolean more() {
            return i < input.length();
        }

        private IllegalArgumentException error(String message) {
            return new IllegalArgumentException(message + " at character " + i);
        }
    }
}
