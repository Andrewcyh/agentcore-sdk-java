package io.agentcore.runtime;

import com.sun.net.httpserver.Headers;
import com.sun.net.httpserver.HttpServer;
import io.agentcore.Json;
import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.URI;
import java.net.URLDecoder;
import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import static java.nio.charset.StandardCharsets.*;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(15)
class SandboxProtocolTest {
    private record Request(String method, URI uri, Headers headers, byte[] body) {}
    private HttpServer server;
    private Sandbox sandbox;
    private volatile Request request;
    private volatile int status = 200;
    private volatile byte[] response;

    @BeforeEach void start() throws IOException {
        server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/", exchange -> {
            request = new Request(exchange.getRequestMethod(), exchange.getRequestURI(),
                exchange.getRequestHeaders(), exchange.getRequestBody().readAllBytes());
            exchange.sendResponseHeaders(status, response.length);
            exchange.getResponseBody().write(response);
            exchange.close();
        });
        server.start();
        sandbox = new Sandbox("会话 %2B", "tools-a", "http://127.0.0.1:" + server.getAddress().getPort() + "/");
    }

    @AfterEach void stop() { server.stop(0); }

    @Test void commandUsesConnectFramingAndCombinesUtf8BytesBeforeDecoding() throws IOException {
        response = stream(Map.of("exitCode", 7));
        var result = sandbox.commands().run("exit 7", new Sandbox.RunOptions("/work", 5000)).block();
        assertEquals(new Sandbox.CommandResult("测试", "err", 7), result);
        assertEquals("POST", request.method);
        assertEquals("/tools/process.Process/Start", request.uri.getPath());
        assertEquals("application/connect+json", request.headers.getFirst("Content-Type"));
        assertEquals("1", request.headers.getFirst("Connect-Protocol-Version"));
        assertEquals("5000", request.headers.getFirst("Connect-Timeout-Ms"));
        var frame = ByteBuffer.wrap(request.body);
        assertEquals(0, frame.get());
        assertEquals(request.body.length - 5, frame.getInt());
        assertEquals(Map.of("process", Map.of("cmd", "/bin/bash", "args", List.of("-l", "-c", "exit 7"),
            "cwd", "/work"), "stdin", false), Json.read(UTF_8.decode(frame).toString()));

        response = stream(Map.of());
        assertEquals(0, sandbox.commands().run("pwd").block().exitCode());
        assertEquals("300000", request.headers.getFirst("Connect-Timeout-Ms"));
        var body = Json.read(new String(request.body, 5, request.body.length - 5, UTF_8));
        assertFalse(Json.object(body.get("process")).containsKey("cwd"));
    }

    private static byte[] stream(Map<String, Integer> end) throws IOException {
        var bytes = new ByteArrayOutputStream();
        var out = new DataOutputStream(bytes);
        // Split the first UTF-8 character of 测试 across two data frames.
        for (var event : List.of(Map.of("start", Map.of("pid", 1)), Map.of("data", Map.of("stdout", "5g==")),
                Map.of("data", Map.of("stdout", "tYvor5U=", "stderr", "ZXJy")), Map.of("end", end))) {
            byte[] json = Json.write(Map.of("event", event)).getBytes(UTF_8);
            out.writeByte(0);
            out.writeInt(json.length);
            out.write(json);
        }
        out.writeByte(2);
        out.writeInt(2);
        out.writeBytes("{}");
        return bytes.toByteArray();
    }

    @Test void metadataUsesFilesystemRpcsAndRecognizesSymlinkTargets() {
        var fs = sandbox.filesystem();
        var file = Map.of("name", "a", "path", "/work/a", "type", "FILE_TYPE_FILE", "size", "3");
        var dir = Map.of("name", "sub", "path", "/work/sub", "type", "FILE_TYPE_DIRECTORY");
        var link = Map.of("name", "link", "path", "/work/link", "type", "FILE_TYPE_FILE", "symlinkTarget", "/work/a");
        var expected = new Sandbox.Entry("a", "/work/a", 3, "file");
        var symlink = new Sandbox.Entry("link", "/work/link", 0, "symlink");
        var entries = List.of(file, dir, link, Map.of("type", "FILE_TYPE_UNSPECIFIED"));
        response = Json.write(Map.of("entries", entries)).getBytes(UTF_8);
        assertEquals(List.of(expected, new Sandbox.Entry("sub", "/work/sub", 0, "directory"), symlink),
            fs.list("/work").block());
        assertRpc("ListDir", Map.of("path", "/work", "depth", 1));
        response = Json.write(Map.of("entry", link)).getBytes(UTF_8);
        assertEquals(symlink, fs.stat("/work/link").block());
        assertRpc("Stat", Map.of("path", "/work/link"));
        response = Json.write(Map.of("entry", file)).getBytes(UTF_8);
        assertEquals(expected, fs.rename("/old", "/work/a").block());
        assertRpc("Move", Map.of("source", "/old", "destination", "/work/a"));
        response = "{}".getBytes(UTF_8);
        fs.remove("/work/a").block();
        assertRpc("Remove", Map.of("path", "/work/a"));
        status = 409;
        response = Json.write(Map.of("code", "already_exists")).getBytes(UTF_8);
        fs.mkdir("/work").block();
        assertRpc("MakeDir", Map.of("path", "/work"));
    }

    private void assertRpc(String method, Map<String, Object> body) {
        assertEquals("POST", request.method);
        assertEquals("/tools/filesystem.Filesystem/" + method, request.uri.getPath());
        assertEquals("application/json", request.headers.getFirst("Content-Type"));
        assertEquals("1", request.headers.getFirst("Connect-Protocol-Version"));
        assertEquals(body, Json.read(new String(request.body, UTF_8)));
    }

    @Test void transfersBinaryFilesAndOnlyTakesTheChannelFromTheCurrentRequest() {
        String path = "/work/a & b";
        byte[] data = {0, -1, -128};
        var context = new RequestContext(Map.of("X-Channel-Type", "chat", "X-Session-Id", "other",
            "X-Environment-Id", "other", "Authorization", "private", "X-Access-Token", "private"));
        response = data;
        assertArrayEquals(data, sandbox.filesystem().read(path)
            .contextWrite(ctx -> ctx.put(RequestContext.class, context)).block());
        assertEquals("GET", request.method);
        assertEquals("/tools/files", request.uri.getPath());
        assertEquals(List.of("path=" + path, "username=root"), Arrays.stream(request.uri.getRawQuery().split("&"))
            .map(pair -> URLDecoder.decode(pair, UTF_8)).toList());
        assertEquals("%E4%BC%9A%E8%AF%9D%20%252B", request.headers.getFirst("X-Session-Id"));
        assertEquals("tools-a", request.headers.getFirst("X-Environment-Id"));
        assertEquals("chat", request.headers.getFirst("X-Channel-Type"));
        assertNull(request.headers.getFirst("Authorization"));
        assertNull(request.headers.getFirst("X-Access-Token"));

        URI target = request.uri;
        status = 201;
        response = new byte[0];
        sandbox.filesystem().write(path, data).block();
        assertEquals("POST", request.method);
        assertEquals(target, request.uri);
        assertEquals("api", request.headers.getFirst("X-Channel-Type"));
        assertTrue(request.headers.getFirst("Content-Type").startsWith("multipart/form-data; boundary="));
        String form = new String(request.body, ISO_8859_1);
        assertTrue(form.contains("name=\"file\"; filename=\"" + path + "\""));
        assertTrue(form.contains("\r\n\r\n" + new String(data, ISO_8859_1) + "\r\n--"));
    }
}
