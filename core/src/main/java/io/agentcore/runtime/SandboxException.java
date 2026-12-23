package io.agentcore.runtime;

import com.fasterxml.jackson.databind.JsonNode;
import io.agentcore.AgentCoreException;
import java.util.regex.Pattern;

/** A tool failure. An OutcomeUnknown operation may already have executed. */
public final class SandboxException extends AgentCoreException {
    private final String code;
    private final String retryAfter;

    SandboxException(String code, String message, Integer status) {
        this(code, message, status, null, null);
    }

    SandboxException(String code, String message, Integer status, String retryAfter, JsonNode error) {
        super("Sandbox", status, null, upstreamCode(error), message + reason(error), null);
        this.code = code;
        this.retryAfter = retryAfter;
    }

    /** InvalidArgument, NotForwarded, OperationFailed or OutcomeUnknown. */
    public String code() { return code; }
    public String retryAfter() { return retryAfter; }
    public String upstreamCode() { return serviceCode(); }

    private static String upstreamCode(JsonNode error) {
        if (error == null) return null;
        var value = error.hasNonNull("code") ? error.get("code") : error.path("Code");
        if (value.isIntegralNumber() && value.canConvertToLong()) return value.asText();
        String code = value.textValue();
        return code != null && code.matches("[\\w.-]{1,64}") && code.equals(safeMessage(code)) ? code : null;
    }

    // envd may quote the full shell command. Only expose a recognized cause, never the original text.
    private static final Pattern REASON = Pattern.compile(
        "(?i)\\b(?:permission denied|access denied|forbidden|unauthorized|invalid signature|too many requests|"
        + "deadline exceeded|timed out|upload pending|no such file or directory|not enough disk space|"
        + "no space left on device|is a directory|not a directory|already exists|not found|does not exist|"
        + "too many open files|connection reset by peer|connection refused|broken pipe|operation not permitted|"
        + "read-only file system|resource temporarily unavailable|ENOENT|EACCES)\\b");

    private static String reason(JsonNode error) {
        if (error == null) return "";
        String message = error.hasNonNull("message") ? error.get("message").asText() : error.path("Message").asText();
        if (message.matches("(?s)cwd '.*' does not exist")) return ": Working directory does not exist";
        if (message.matches("(?s)path '.*' does not exist")) return ": Path does not exist";
        String detail = message.replaceFirst("(?s)^error (?:starting process|creating std\\w+ pipe for command) '.*': ", "");
        var reason = REASON.matcher(detail);
        return reason.find() ? ": " + reason.group() : "";
    }
}
