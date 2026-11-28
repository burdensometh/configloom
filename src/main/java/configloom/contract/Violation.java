package configloom.contract;

import configloom.Json;

import java.util.Map;

/**
 * One broken rule. The source identifies the winning definition (or mask) behind the
 * offending value; it is null when the key has no definition in the evaluated context.
 */
public record Violation(String code, ContractRule rule, Map<String, Object> source, Object actual) {
    public static final String MISSING_KEY = "MISSING_KEY";
    public static final String UNEXPECTED_KEY = "UNEXPECTED_KEY";
    public static final String TYPE_MISMATCH = "TYPE_MISMATCH";
    public static final String OUT_OF_RANGE = "OUT_OF_RANGE";

    public Map<String, Object> json() {
        return Json.object("code", code, "key", rule.key(), "rule", rule.json(),
                "source", source, "actual", actual);
    }
}
