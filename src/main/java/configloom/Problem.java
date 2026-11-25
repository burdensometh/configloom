package configloom;

import java.util.Map;

public final class Problem extends RuntimeException {
    private final int status;
    private final String code;
    private final Object detail;

    public Problem(int status, String code, String message) {
        this(status, code, message, null);
    }

    public Problem(int status, String code, String message, Object detail) {
        super(message);
        this.status = status;
        this.code = code;
        this.detail = detail;
    }

    public int status() {
        return status;
    }

    public String code() {
        return code;
    }

    public Object detail() {
        return detail;
    }

    public Map<String, Object> body() {
        return Json.object("code", code, "message", getMessage(), "detail", detail);
    }

    public static Problem missing(String code, String message) {
        return new Problem(404, code, message);
    }

    public static Problem conflict(String code, String message) {
        return new Problem(409, code, message);
    }
}
