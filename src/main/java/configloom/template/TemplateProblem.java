package configloom.template;

import configloom.Json;

import java.util.List;
import java.util.Map;

public final class TemplateProblem extends RuntimeException {
    private final String code;
    private final String key;
    private final List<String> chain;

    public TemplateProblem(String code, String key, List<String> chain, String message) {
        super(message);
        this.code = code;
        this.key = key;
        this.chain = List.copyOf(chain);
    }

    public Map<String, Object> json() {
        return Json.object("code", code, "key", key, "chain", chain, "message", getMessage());
    }
}
