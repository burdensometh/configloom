package configloom.catalog;

import java.util.regex.Pattern;

public final class Names {
    private static final Pattern ID = Pattern.compile("[A-Za-z0-9][A-Za-z0-9_-]{0,63}");
    private static final Pattern KEY = Pattern.compile("[A-Za-z0-9_-]+(?:\\.[A-Za-z0-9_-]+)*");
    private static final Pattern DIGEST = Pattern.compile("[0-9a-f]{64}");

    private Names() {}

    public static String id(String value, String label) {
        if (value == null || !ID.matcher(value).matches()) {
            throw new IllegalArgumentException("invalid " + label);
        }
        return value;
    }

    public static String key(String value) {
        if (value == null || value.length() > 160 || !KEY.matcher(value).matches()) {
            throw new IllegalArgumentException("invalid configuration key");
        }
        return value;
    }

    public static String digest(String value) {
        if (value == null || !DIGEST.matcher(value).matches()) {
            throw new IllegalArgumentException("expected SHA-256 digest");
        }
        return value;
    }
}
