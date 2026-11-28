package configloom.observe;

import java.util.Locale;

/**
 * How a subscription turns tenant activations into offers for one context.
 *
 * <p>{@link #COALESCE} is the original v1 behaviour: always offer the current head document and
 * let intermediate activations collapse into it. {@link #CATCH_UP} walks activations in order from
 * a known revision so a reconciling client can observe every effective document change.</p>
 */
public enum SubscriptionMode {
    COALESCE("coalesce"),
    CATCH_UP("catch-up");

    private final String wireName;

    SubscriptionMode(String wireName) {
        this.wireName = wireName;
    }

    public String wireName() {
        return wireName;
    }

    public static SubscriptionMode parse(String value) {
        String normalized = value.toLowerCase(Locale.ROOT);
        return switch (normalized) {
            case "coalesce" -> COALESCE;
            case "catch-up", "catchup" -> CATCH_UP;
            default -> throw new IllegalArgumentException("unknown subscription mode " + value);
        };
    }

    public static SubscriptionMode parseOrDefault(String value) {
        return value == null ? COALESCE : parse(value);
    }
}
