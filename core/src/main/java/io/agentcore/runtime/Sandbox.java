package io.agentcore.runtime;

import com.fasterxml.jackson.databind.JsonNode;
import io.agentcore.Json;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.net.URLEncoder;
import java.net.http.HttpRequest;
import java.net.http.HttpRequest.BodyPublishers;
import java.net.http.HttpResponse;
import java.nio.ByteBuffer;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import reactor.core.publisher.Mono;
import static java.nio.charset.StandardCharsets.UTF_8;

/** Commands and files in a session's tool Sandbox, available only in the AgentCore cloud runtime. */
public final class Sandbox {
    /** A null cwd uses the default working directory. Zero selects the 30-second default timeout. */
    public record RunOptions(String cwd, int timeoutMs) {}
    public record CommandResult(String stdout, String stderr, int exitCode) {}
    /** Type is file, directory or symlink. */
    public record Entry(String name, String path, long size, String type) {}

    private final SandboxGateway gateway;
    private final Commands commands = new Commands();
    private final Filesystem filesystem = new Filesystem();

    public Sandbox(String sessionId, String environmentId) {
        this(sessionId, environmentId, System.getenv("AGENTCORE_RUNTIME_MANAGER_GATEWAY_ADDRESS"));
    }

    Sandbox(String sessionId, String environmentId, String gatewayAddress) {
        gateway = new SandboxGateway(sessionId, environmentId, gatewayAddress);
    }

    public Commands commands() { return commands; }
    public Filesystem filesystem() { return filesystem; }

    public final class Commands {
        private Commands() {}

        public Mono<CommandResult> run(String command) {
            return run(command, new RunOptions(null, 0));
        }

        /** Returns the command output and exit code even when the exit code is nonzero. */
        public Mono<CommandResult> run(String command, RunOptions options) {
            if (options.timeoutMs() < 0)
                throw new SandboxException("InvalidArgument", "timeoutMs must be nonnegative", null);
            int timeout = options.timeoutMs() == 0 ? 30_000 : options.timeoutMs();
            var process = new LinkedHashMap<String, Object>();
            process.put("cmd", "/bin/bash");
            process.put("args", List.of("-l", "-c", command));
            if (options.cwd() != null) process.put("cwd", options.cwd());
            byte[] json = Json.write(Map.of("process", process, "stdin", false)).getBytes(UTF_8);
            byte[] frame = ByteBuffer.allocate(5 + json.length).put((byte) 0).putInt(json.length).put(json).array();
            var request = gateway.request("/process.Process/Start").timeout(Duration.ofMillis(timeout))
                .header("Content-Type", "application/connect+json").header("Connect-Protocol-Version", "1")
                .header("Connect-Timeout-Ms", Integer.toString(timeout)).POST(BodyPublishers.ofByteArray(frame));
            return gateway.send(request, true, Commands::result);
        }

        // Connect frames carry a flag byte and a big-endian length. Exit and stream status are separate.
        private static CommandResult result(HttpResponse<InputStream> response) throws IOException {
            var input = new DataInputStream(response.body());
            var stdout = new ByteArrayOutputStream();
            var stderr = new ByteArrayOutputStream();
            boolean started = false;
            Integer exitCode = null;
            int status = response.statusCode();
            String incomplete = "Command stream ended without a confirmed result";
            for (int flags; (flags = input.read()) != -1;) {
                int length = input.readInt();
                byte[] bytes = input.readNBytes(length);
                if (bytes.length != length) break;
                var frame = SandboxGateway.JSON.readTree(bytes);
                if (flags == 2) {
                    if (frame.hasNonNull("error")) {
                        throw new SandboxException(started ? "OutcomeUnknown" : "OperationFailed",
                            started ? incomplete : "Sandbox rejected the command", status, null, frame.get("error"));
                    }
                    if (started && exitCode != null && frame.isObject() && input.read() == -1)
                        return new CommandResult(stdout.toString(UTF_8), stderr.toString(UTF_8), exitCode);
                    break;
                }
                var event = frame.path("event");
                if (flags != 0 || (!started && !event.path("start").isObject())) break;
                started = true;
                var data = event.path("data");
                if (data.hasNonNull("stdout")) stdout.writeBytes(data.get("stdout").binaryValue());
                if (data.hasNonNull("stderr")) stderr.writeBytes(data.get("stderr").binaryValue());
                if (event.path("end").isObject())
                    exitCode = Integer.parseInt(event.get("end").path("exitCode").asText("0"));
            }
            throw new SandboxException("OutcomeUnknown", incomplete, status);
        }
    }

    /** File operations use absolute paths inside the Sandbox. */
    public final class Filesystem {
        private Filesystem() {}

        public Mono<List<Entry>> list(String path) {
            return rpc("ListDir", Map.of("path", absolute(path), "depth", 1), false).map(reply -> {
                var entries = new ArrayList<Entry>();
                for (var item : reply.path("entries")) {
                    var entry = entry(item);
                    if (entry != null) entries.add(entry);
                }
                return List.copyOf(entries);
            });
        }

        public Mono<Entry> stat(String path) {
            return rpc("Stat", Map.of("path", absolute(path)), false).mapNotNull(reply -> entry(reply.path("entry")))
                .switchIfEmpty(Mono.error(() -> new SandboxException("OperationFailed", "Stat returned no file entry", null)));
        }

        public Mono<byte[]> read(String path) {
            return gateway.send(file(path).GET(), false, response -> {
                if (response.statusCode() != 200) throw SandboxGateway.failure(response, false);
                return response.body().readAllBytes();
            });
        }

        public Mono<Void> write(String path, byte[] data) {
            var request = file(path);
            String boundary = "agentcore-" + UUID.randomUUID();
            String filename = path.replace("\r", "%0D").replace("\n", "%0A").replace("\"", "%22");
            var body = BodyPublishers.concat(BodyPublishers.ofString("--" + boundary
                + "\r\nContent-Disposition: form-data; name=\"file\"; filename=\"" + filename
                + "\"\r\nContent-Type: application/octet-stream\r\n\r\n"),
                BodyPublishers.ofByteArray(data), BodyPublishers.ofString("\r\n--" + boundary + "--\r\n"));
            request.header("Content-Type", "multipart/form-data; boundary=" + boundary).POST(body);
            return gateway.send(request, true, response -> {
                if (response.statusCode() != 200 && response.statusCode() != 201)
                    throw SandboxGateway.failure(response, true);
                return null;
            });
        }

        public Mono<Void> mkdir(String path) {
            return rpc("MakeDir", Map.of("path", absolute(path)), true).then().onErrorComplete(
                e -> e instanceof SandboxException error && "OperationFailed".equals(error.code())
                    && Integer.valueOf(409).equals(error.status()) && "already_exists".equals(error.upstreamCode()));
        }

        public Mono<Void> remove(String path) {
            return rpc("Remove", Map.of("path", absolute(path)), true).then();
        }

        public Mono<Entry> rename(String oldPath, String newPath) {
            return rpc("Move", Map.of("source", absolute(oldPath), "destination", absolute(newPath)), true)
                .mapNotNull(reply -> entry(reply.path("entry")))
                .switchIfEmpty(Mono.error(() -> new SandboxException("OutcomeUnknown", "Move returned no file entry", null)));
        }

        private Mono<JsonNode> rpc(String method, Map<String, ?> args, boolean mutation) {
            var request = gateway.request("/filesystem.Filesystem/" + method)
                .header("Content-Type", "application/json").header("Connect-Protocol-Version", "1")
                .POST(BodyPublishers.ofString(Json.write(args)));
            return gateway.send(request, mutation, response -> SandboxGateway.JSON.readValue(response.body(), JsonNode.class));
        }

        private HttpRequest.Builder file(String path) {
            return gateway.request("/files?path=" + URLEncoder.encode(absolute(path), UTF_8) + "&username=root");
        }

        private static String absolute(String path) {
            if (path == null || !path.startsWith("/"))
                throw new SandboxException("InvalidArgument", "Sandbox paths must be absolute", null);
            return path;
        }

        private static Entry entry(JsonNode item) {
            String type = !item.path("symlinkTarget").asText("").isEmpty() ? "symlink" : switch (item.path("type").asText()) {
                case "FILE_TYPE_FILE" -> "file";
                case "FILE_TYPE_DIRECTORY" -> "directory";
                case "FILE_TYPE_SYMLINK" -> "symlink";
                default -> null;
            };
            return type == null ? null : new Entry(item.path("name").asText(), item.path("path").asText(),
                item.path("size").asLong(), type);
        }
    }
}
