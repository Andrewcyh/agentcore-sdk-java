package io.agentcore.runtime;

import com.sun.net.httpserver.HttpHandler;
import com.sun.net.httpserver.HttpServer;
import io.agentcore.Json;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.ByteBuffer;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import reactor.core.publisher.Mono;
import reactor.test.StepVerifier;
import static java.nio.charset.StandardCharsets.UTF_8;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(10)
class SandboxFailureTest {
    private final AtomicInteger requests = new AtomicInteger();
    private HttpServer server;
    private Sandbox sandbox;
    private String address;

    @BeforeEach void start() throws IOException {
        server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        address = "http://127.0.0.1:" + server.getAddress().getPort();
        sandbox = new Sandbox("session", "env", address);
    }

    @AfterEach void stop() { server.stop(0); }

    private void serve(HttpHandler handler) {
        server.createContext("/", exchange -> {
            requests.incrementAndGet();
            exchange.getRequestBody().readAllBytes();
            try { handler.handle(exchange); } finally { exchange.close(); }
        });
        server.start();
    }

    private void respond(int status, String body) {
        serve(exchange -> {
            byte[] bytes = body.getBytes(UTF_8);
            exchange.sendResponseHeaders(status, bytes.length);
            exchange.getResponseBody().write(bytes);
        });
    }

    private SandboxException failure(Mono<?> operation, String code, Integer status) {
        var error = assertThrows(SandboxException.class, operation::block);
        assertEquals(code, error.code());
        assertEquals(status, error.status());
        assertFalse(error.toString().contains("PRIVATE"));
        assertNull(error.getCause());
        assertEquals(1, requests.get());
        return error;
    }

    @Test void validatesTargetAndArgumentsBeforeSending() {
        var missing = assertThrows(IllegalArgumentException.class, () -> new Sandbox("session", "env", ""));
        assertTrue(missing.getMessage().contains("available only in the AgentCore cloud runtime"));
        assertThrows(IllegalArgumentException.class, () -> new Sandbox("session", "env", "https://user:pass@host"));
        assertThrows(SandboxException.class, () -> new Sandbox("", "env", address));
        assertThrows(SandboxException.class, () -> new Sandbox("session", "", address));
        assertEquals("InvalidArgument", assertThrows(SandboxException.class,
            () -> sandbox.filesystem().read("relative")).code());
        assertThrows(SandboxException.class, () -> sandbox.filesystem().rename("/a", "b"));
        assertThrows(SandboxException.class, () -> sandbox.commands().run("pwd", new Sandbox.RunOptions(null, -1)));
    }

    @ParameterizedTest @ValueSource(ints = {403, 429, 503, 504})
    void explicitDispatchDecisionTakesPrecedence(int status) {
        serve(exchange -> {
            exchange.getResponseHeaders().set("X-Tool-Dispatch", "not-forwarded");
            exchange.getResponseHeaders().set("Retry-After", "3");
            exchange.sendResponseHeaders(status, 0);
            exchange.getResponseBody().write(Json.write(Map.of("Code", "RateLimited",
                "Message", "Too many requests, PRIVATE")).getBytes(UTF_8));
        });
        var error = failure(sandbox.commands().run("pwd"), "NotForwarded", status);
        assertEquals("3", error.retryAfter());
        assertEquals("RateLimited", error.upstreamCode());
        assertTrue(error.getMessage().contains("Too many requests"));
    }

    @ParameterizedTest @ValueSource(ints = {408, 429, 503})
    void uncertainMutationIsNotRetried(int status) {
        respond(status, "{\"code\":\"backend_error\"}");
        var error = failure(sandbox.filesystem().remove("/output"), "OutcomeUnknown", status);
        assertEquals("backend_error", error.upstreamCode());
        assertNull(error.retryAfter());
    }

    @Test void retainsOnlySafeStructuredErrorFields() {
        respond(403, Json.write(Map.of("error", Map.of("code", "AccessDenied", "message",
            "Access denied, Authorization: Bearer PRIVATE https://example.org/?signature=PRIVATE",
            "command", "echo PRIVATE"))));
        var error = failure(sandbox.filesystem().read("/file"), "OperationFailed", 403);
        assertEquals("AccessDenied", error.upstreamCode());
        assertTrue(error.getMessage().contains("Access denied"));
        assertFalse(error.getMessage().contains("Authorization"));
    }

    @Test void numericFileErrorCodeIsIndependentOfHttpStatus() {
        respond(404, Json.write(Map.of("code", 2, "message", "path '/PRIVATE' does not exist")));
        var error = failure(sandbox.filesystem().read("/file"), "OperationFailed", 404);
        assertEquals("2", error.upstreamCode());
        assertTrue(error.getMessage().contains("Path does not exist"));
    }

    @ParameterizedTest @ValueSource(strings = {"<html>PRIVATE</html>", "Bearer PRIVATE", "LTAIPRIVATE", "oversized"})
    void ignoresUntrustedAndOversizedDiagnostics(String value) {
        respond(403, value.startsWith("<") ? value : Json.write(Map.of("code", value,
            "message", "PRIVATE".repeat(value.equals("oversized") ? 2000 : 1))));
        assertNull(failure(sandbox.commands().run("echo PRIVATE"), "OperationFailed", 403).upstreamCode());
    }

    @Test void partialDownloadNeverBecomesAnErrorDetail() {
        respond(206, "{\"code\":\"PRIVATE_FILE_CONTENT\"}");
        assertNull(failure(sandbox.filesystem().read("/file"), "OperationFailed", 206).upstreamCode());
    }

    @Test void pendingUploadIsNotConfirmed() {
        serve(exchange -> {
            exchange.getResponseHeaders().set("X-Tool-Dispatch", "not-forwarded");
            exchange.sendResponseHeaders(202, 0);
            exchange.getResponseBody().write("{\"code\":\"Pending\",\"message\":\"Upload pending\"}".getBytes(UTF_8));
        });
        var error = failure(sandbox.filesystem().write("/file", new byte[0]), "OutcomeUnknown", 202);
        assertEquals("Pending", error.upstreamCode());
        assertTrue(error.getMessage().contains("Upload pending"));
    }

    @Test void doesNotFollowRedirects() {
        serve(exchange -> {
            exchange.getResponseHeaders().set("Location", address + "/other");
            exchange.sendResponseHeaders(307, -1);
        });
        failure(sandbox.filesystem().write("/file", new byte[0]), "OperationFailed", 307);
    }

    @Test void lostUploadResponseCannotConfirmExecution() {
        serve(exchange -> {});
        failure(sandbox.filesystem().write("/file", new byte[0]), "OutcomeUnknown", null);
    }

    @Test void missingEntryLeavesMoveUnconfirmed() {
        respond(200, "{}");
        failure(sandbox.filesystem().rename("/a", "/b"), "OutcomeUnknown", null);
    }

    @Test void missingEntryFailsStat() {
        respond(200, "{}");
        failure(sandbox.filesystem().stat("/a"), "OperationFailed", null);
    }

    @ParameterizedTest @ValueSource(ints = {200, 429})
    void timeoutWhileReadingKeepsReceivedStatusAndDispatchDecision(int status) {
        var release = new CountDownLatch(1);
        serve(exchange -> {
            if (status == 429) {
                exchange.getResponseHeaders().set("X-Tool-Dispatch", "not-forwarded");
                exchange.getResponseHeaders().set("Retry-After", "4");
            }
            exchange.sendResponseHeaders(status, 0);
            exchange.getResponseBody().flush();
            try { release.await(5, TimeUnit.SECONDS); } catch (InterruptedException e) { Thread.currentThread().interrupt(); }
        });
        try {
            var operation = sandbox.commands().run("pwd", new Sandbox.RunOptions(null, 500));
            var error = failure(operation, status == 429 ? "NotForwarded" : "OutcomeUnknown", status);
            assertEquals(status == 429 ? "4" : null, error.retryAfter());
        } finally { release.countDown(); }
    }

    private static byte[] frame(int flags, Object payload) {
        byte[] json = Json.write(payload).getBytes(UTF_8);
        return ByteBuffer.allocate(5 + json.length).put((byte) flags).putInt(json.length).put(json).array();
    }

    @ParameterizedTest @CsvSource(textBlock = """
        ENOENT, chdir /PRIVATE: no such file or directory, no such file or directory
        EACCES, error starting process '/bin/bash -l -c echo ENOENT PRIVATE': fork/exec /bin/bash: permission denied, permission denied
        invalid_argument, cwd '/PRIVATE' does not exist, Working directory does not exist
        internal, error creating stdout pipe for command 'echo PRIVATE': pipe2: too many open files, too many open files
        , spawn failed: no such file or directory, no such file or directory
        """)
    void startFailuresDoNotEchoCommandsOrInventCodes(String code, String message, String reason) {
        var error = code == null ? Map.of("message", message) : Map.of("code", code, "message", message);
        serve(exchange -> {
            exchange.sendResponseHeaders(200, 0);
            exchange.getResponseBody().write(frame(2, Map.of("error", error)));
        });
        var failure = failure(sandbox.commands().run("echo ENOENT PRIVATE"), "OperationFailed", 200);
        assertEquals(code, failure.upstreamCode());
        assertTrue(failure.getMessage().contains(reason));
        assertFalse(failure.serviceMessage().contains("ENOENT"));
    }

    @ParameterizedTest @ValueSource(strings = {"error", "missing exit", "invalid exit", "missing trailer", "truncated"})
    void startedCommandRequiresBothExitAndSuccessfulTrailer(String mode) {
        serve(exchange -> {
            exchange.sendResponseHeaders(200, 0);
            var out = exchange.getResponseBody();
            out.write(frame(0, Map.of("event", Map.of("start", Map.of()))));
            switch (mode) {
                case "error" -> out.write(frame(2, Map.of("error", Map.of("code", "unavailable"))));
                case "missing exit" -> out.write(frame(2, Map.of()));
                case "invalid exit" -> {
                    out.write(frame(0, Map.of("event", Map.of("end", Map.of("exitCode", "invalid")))));
                    out.write(frame(2, Map.of()));
                }
                case "missing trailer" -> out.write(frame(0, Map.of("event", Map.of("end", Map.of()))));
                case "truncated" -> out.write(new byte[]{2, 0, 0, 0, 3, '{'});
            }
        });
        var error = failure(sandbox.commands().run("pwd"), "OutcomeUnknown", 200);
        assertEquals(mode.equals("error") ? "unavailable" : null, error.upstreamCode());
    }

    @Test void cancellationBeforeDemandDoesNotSendAMutation() {
        serve(exchange -> exchange.sendResponseHeaders(201, -1));
        StepVerifier.create(sandbox.filesystem().write("/file", new byte[0]), 0).thenCancel().verify();
        assertEquals(0, requests.get());
    }

    @ParameterizedTest @ValueSource(strings = {"read", "write", "command"})
    void cancellationStopsAnInFlightRequest(String operation) throws InterruptedException {
        var started = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        serve(exchange -> {
            started.countDown();
            try { release.await(5, TimeUnit.SECONDS); } catch (InterruptedException e) { Thread.currentThread().interrupt(); }
        });
        var task = switch (operation) {
            case "read" -> sandbox.filesystem().read("/file");
            case "write" -> sandbox.filesystem().write("/file", new byte[0]);
            default -> sandbox.commands().run("pwd");
        };
        var future = task.toFuture();
        try {
            assertTrue(started.await(3, TimeUnit.SECONDS));
            assertTrue(future.cancel(true));
            assertEquals(1, requests.get());
        } finally { release.countDown(); }
    }
}
