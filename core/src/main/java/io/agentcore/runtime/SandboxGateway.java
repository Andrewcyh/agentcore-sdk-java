package io.agentcore.runtime;

import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.agentcore.controlplane.ControlPlane;
import java.io.IOException;
import java.io.InputStream;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Schedulers;

/** Tool requests use session routing only. Keep the dispatch headers even on HTTP errors. */
final class SandboxGateway {
    static final ObjectMapper JSON = new ObjectMapper().enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS);
    private static final HttpClient CLIENT = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(10))
        .followRedirects(HttpClient.Redirect.NEVER).build();
    private final String endpoint;
    private final String sessionId;
    private final String environmentId;

    SandboxGateway(String sessionId, String environmentId, String address) {
        if (sessionId == null || sessionId.isEmpty() || environmentId == null || environmentId.isEmpty())
            throw new SandboxException("InvalidArgument", "sessionId and environmentId are required", null);
        if (address == null || address.isBlank())
            throw new IllegalArgumentException("Tool Sandbox is available only in the AgentCore cloud runtime");
        endpoint = AgentConfig.httpUrl(address.trim()).toString().replaceFirst("/+$", "") + "/tools";
        // Match encodeURIComponent for the session header, including an already escaped ID.
        this.sessionId = ControlPlane.encode(sessionId).replace("%21", "!").replace("%27", "'")
            .replace("%28", "(").replace("%29", ")").replace("%7E", "~");
        this.environmentId = environmentId;
    }

    HttpRequest.Builder request(String route) {
        var uri = URI.create(endpoint + route);
        var builder = HttpRequest.newBuilder(uri).header("X-Session-Id", sessionId)
            .header("X-Environment-Id", environmentId);
        if ("http".equals(uri.getScheme())) builder.version(HttpClient.Version.HTTP_1_1);
        return builder;
    }

    interface Reader<T> {
        T read(HttpResponse<InputStream> response) throws IOException;
    }

    <T> Mono<T> send(HttpRequest.Builder builder, boolean mutation, Reader<T> reader) {
        return Mono.deferContextual(context -> {
            RequestContext request = context.getOrDefault(RequestContext.class, null);
            String channel = request == null ? null : request.headers().get("x-channel-type");
            return Mono.just(builder.copy().header("X-Channel-Type",
                channel == null || channel.isEmpty() ? "api" : channel).build());
        }).flatMap(request -> {
            long start = System.nanoTime();
            return Mono.usingWhen(open(request, mutation), response -> {
                int status = response.statusCode();
                var body = Mono.<T>create(sink -> {
                    try {
                        if (status >= 300) sink.error(failure(response, mutation));
                        else sink.success(reader.read(response));
                    } catch (IOException error) {
                        sink.error(error);
                    }
                }).subscribeOn(Schedulers.boundedElastic());
                // The JDK timeout ends at the headers. Use the remaining budget for the stream.
                if (request.timeout().isPresent())
                    body = body.timeout(request.timeout().get().minusNanos(System.nanoTime() - start));
                return body.onErrorMap(e -> !(e instanceof SandboxException),
                    e -> status >= 300 ? failure(response, mutation, null) : incomplete(mutation, status));
            }, response -> Mono.fromRunnable(() -> close(response)));
        });
    }

    private static Mono<HttpResponse<InputStream>> open(HttpRequest request, boolean mutation) {
        // The JDK wraps cancellation in CompletionException. Do not log it as a dropped transport error.
        return Mono.<HttpResponse<InputStream>>create(sink -> {
            var future = CLIENT.sendAsync(request, HttpResponse.BodyHandlers.ofInputStream());
            sink.onCancel(() -> future.cancel(true));
            future.whenComplete((response, error) -> {
                if (error == null) sink.success(response);
                else sink.error(incomplete(mutation, null));
            });
        }).doOnDiscard(HttpResponse.class, SandboxGateway::close);
    }

    private static void close(HttpResponse<?> response) {
        try { ((InputStream) response.body()).close(); } catch (IOException ignored) { }
    }

    private static SandboxException incomplete(boolean mutation, Integer status) {
        return new SandboxException(mutation ? "OutcomeUnknown" : "OperationFailed",
            "Could not complete the tool request", status);
    }

    static SandboxException failure(HttpResponse<InputStream> response, boolean mutation) {
        return failure(response, mutation, readError(response));
    }

    private static SandboxException failure(HttpResponse<InputStream> response, boolean mutation, JsonNode error) {
        int status = response.statusCode();
        if (status >= 300 && "not-forwarded".equals(response.headers().firstValue("X-Tool-Dispatch").orElse(null))) {
            return new SandboxException("NotForwarded", "Tool request was not executed", status,
                response.headers().firstValue("Retry-After").orElse(null), error);
        }
        boolean uncertain = mutation && (status < 300 || status == 408 || status == 429 || status >= 500);
        return new SandboxException(uncertain ? "OutcomeUnknown" : "OperationFailed",
            "Tool request returned HTTP " + status, status, null, error);
    }

    private static JsonNode readError(HttpResponse<InputStream> response) {
        // A partial download contains user data, even if the file happens to be JSON.
        if (response.statusCode() == 206) return null;
        try {
            byte[] bytes = response.body().readNBytes(8193);
            if (bytes.length > 8192) return null;
            var body = JSON.readTree(bytes);
            return body.path("error").isObject() ? body.get("error") : body;
        } catch (IOException ignored) {
            return null;
        }
    }
}
