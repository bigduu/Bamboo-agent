package io.github.bigduu.bamboo;

import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

import java.io.BufferedReader;
import java.io.EOFException;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

/** Client for an existing Bamboo Agent HTTP server. */
public final class BambooClient {
    public static final String CHAT_QUEUED = "queued";
    private static final ObjectMapper JSON = new ObjectMapper()
            .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS);
    private final String endpoint;
    private final HttpClient http;
    private final String token;
    private final String deviceId;

    public BambooClient(URI server) {
        this(server, null, null);
    }

    public BambooClient(URI server, String token, String deviceId) {
        if (!("http".equalsIgnoreCase(server.getScheme()) || "https".equalsIgnoreCase(server.getScheme()))
                || server.getHost() == null || server.getRawUserInfo() != null
                || server.getRawQuery() != null || server.getRawFragment() != null) {
            throw new IllegalArgumentException("Bamboo base URL must be HTTP(S) without credentials, query, or fragment");
        }
        if (present(token) != present(deviceId)) {
            throw new IllegalArgumentException("Bamboo device authentication requires both token and deviceId");
        }
        String base = server.toASCIIString().replaceFirst("/+$", "");
        this.endpoint = base.endsWith("/api/v1") ? base : base + "/api/v1";
        this.token = token;
        this.deviceId = deviceId;
        this.http = HttpClient.newBuilder()
                .connectTimeout(Duration.ofSeconds(30))
                .followRedirects(HttpClient.Redirect.NEVER)
                .build();
    }

    public JsonNode bootstrap() throws IOException, InterruptedException {
        return json("GET", "/bootstrap", null, Map.of());
    }

    public JsonNode chat(Map<String, ?> request) throws IOException, InterruptedException {
        return chat(request, null);
    }

    public JsonNode chat(Map<String, ?> request, String idempotencyKey) throws IOException, InterruptedException {
        return json("POST", "/chat", request, mutationHeaders(idempotencyKey));
    }

    public JsonNode resume(String sessionId) throws IOException, InterruptedException {
        return resume(sessionId, Map.of(), null);
    }

    public JsonNode resume(String sessionId, Map<String, ?> execution, String idempotencyKey)
            throws IOException, InterruptedException {
        return json("POST", "/chat", Map.of("action", "resume", "session_id", validSessionId(sessionId),
                "execution", execution == null ? Map.of() : execution), mutationHeaders(idempotencyKey));
    }

    public JsonNode getSession(String sessionId) throws IOException, InterruptedException {
        return json("GET", sessionPath(sessionId), null, Map.of());
    }

    public JsonNode activeRuns() throws IOException, InterruptedException {
        return json("GET", "/runs/active", null, Map.of());
    }

    public JsonNode history(String sessionId) throws IOException, InterruptedException {
        return json("GET", sessionPath(sessionId) + "/history", null, Map.of());
    }

    /** Read the visible reply to a submitted input. Returns null while it is pending. */
    public String replyTo(String sessionId, String inputId) throws IOException, InterruptedException {
        if (inputId == null || inputId.isEmpty()) throw new IllegalArgumentException("A Bamboo input ID is required");
        String path = sessionPath(sessionId) + "/history?require_cursor=true&since_message_id=" + URLEncoder.encode(inputId, StandardCharsets.UTF_8);
        JsonNode result = json("GET", path, null, Map.of());
        if (!sessionId.equals(result.path("session_id").asText()) || !result.path("is_delta").asBoolean()
                || result.path("truncated").asBoolean()) return null;
        for (var message : result.path("messages")) {
            String role = message.path("role").asText();
            if (role.equals("user")) break;
            String content = message.path("content").asText("");
            if (role.equals("assistant") && !message.path("phase").asText().equals("commentary") && !content.isBlank() && message.path("tool_calls").isEmpty()) return content;
        }
        return null;
    }

    /** Subscribes to session events. Close the stream with try-with-resources. */
    public EventStream events(String sessionId) throws IOException, InterruptedException {
        InputStream body = request("GET", sessionPath(sessionId) + "/events", "text/event-stream", null, Map.of());
        return new EventStream(body);
    }

    public JsonNode stop(String sessionId, String runId) throws IOException, InterruptedException {
        String path = sessionPath(sessionId) + "/stop";
        if (runId == null || !runId.matches("[!-~]{1,128}")) {
            throw new IllegalArgumentException("Invalid Bamboo run ID");
        }
        JsonNode bootstrap = bootstrap();
        if (bootstrap.path("server").path("product").asText().equals("bamboo")
                && bootstrap.path("capabilities").isArray()) {
            for (JsonNode capability : bootstrap.path("capabilities")) {
                if (capability.asText().equals("http.single_chat_turn.v1")) {
                    JsonNode stopped = json("POST", path, null, Map.of("Bamboo-Run-Id", runId));
                    if (!stopped.path("success").equals(JSON.getNodeFactory().booleanNode(true))
                            || !sessionId.equals(stopped.path("session_id").asText())
                            || !runId.equals(stopped.path("run_id").asText())) {
                        throw new IOException("Bamboo did not confirm cancellation of the selected run");
                    }
                    return stopped;
                }
            }
        }
        throw new IOException("Bamboo server does not advertise exact run cancellation");
    }

    private static boolean present(String value) {
        return value != null && !value.isEmpty();
    }

    private static String validSessionId(String id) {
        if (!present(id) || id.equals(".") || id.equals("..")) {
            throw new IllegalArgumentException("Invalid Bamboo session ID");
        }
        return id;
    }

    private static String sessionPath(String id) {
        return "/sessions/" + URLEncoder.encode(validSessionId(id), StandardCharsets.UTF_8).replace("+", "%20");
    }

    private static Map<String, String> mutationHeaders(String key) {
        return key == null ? Map.of() : Map.of("Idempotency-Key", key);
    }

    private JsonNode json(String method, String path, Map<String, ?> body, Map<String, String> headers)
            throws IOException, InterruptedException {
        try (InputStream input = request(method, path, "application/json", body, headers)) {
            return requireObject(JSON.readTree(input));
        }
    }

    private InputStream request(String method, String path, String accept, Map<String, ?> body,
                                Map<String, String> headers) throws IOException, InterruptedException {
        HttpRequest.Builder builder = HttpRequest.newBuilder(URI.create(endpoint + path))
                .timeout(Duration.ofSeconds(30))
                .header("Accept", accept);
        headers.forEach(builder::header);
        if (present(token)) {
            builder.header("Authorization", "Bearer " + token);
            builder.header("X-Device-Id", deviceId);
        }
        if (body == null) {
            builder.method(method, HttpRequest.BodyPublishers.noBody());
        } else {
            builder.header("Content-Type", "application/json");
            builder.method(method, HttpRequest.BodyPublishers.ofByteArray(JSON.writeValueAsBytes(body)));
        }
        HttpResponse<InputStream> response = http.send(builder.build(), HttpResponse.BodyHandlers.ofInputStream());
        if (response.statusCode() < 200 || response.statusCode() >= 300) {
            try (InputStream input = response.body()) {
                throw new ApiException(response.statusCode(), new String(input.readAllBytes(), StandardCharsets.UTF_8));
            }
        }
        String contentType = response.headers().firstValue("Content-Type").orElse("").split(";", 2)[0].trim();
        if (!contentType.equalsIgnoreCase(accept)) {
            response.body().close();
            throw new IOException("Expected Bamboo content type " + accept);
        }
        return response.body();
    }

    private static JsonNode requireObject(JsonNode value) throws IOException {
        if (value == null || !value.isObject()) {
            throw new IOException("Expected a Bamboo JSON object");
        }
        return value;
    }

    public static final class ApiException extends IOException {
        private final int status;
        private final String body;

        private ApiException(int status, String body) {
            super("Bamboo API returned HTTP " + status);
            this.status = status;
            this.body = body;
        }

        public int status() {
            return status;
        }

        public String body() {
            return body;
        }
    }

    public static final class EventStream implements AutoCloseable {
        private final InputStream body;
        private final BufferedReader reader;
        private boolean done;

        private EventStream(InputStream body) {
            this.body = body;
            this.reader = new BufferedReader(new InputStreamReader(body, StandardCharsets.UTF_8.newDecoder()));
        }

        /** Returns null after [DONE]. An interrupted stream raises an I/O error. */
        public JsonNode next() throws IOException {
            if (done) {
                return null;
            }
            List<String> data = new ArrayList<>();
            String line;
            while ((line = reader.readLine()) != null) {
                if (!line.isEmpty()) {
                    if (line.equals("data")) {
                        data.add("");
                    } else if (line.startsWith("data:")) {
                        String value = line.substring(5);
                        data.add(value.startsWith(" ") ? value.substring(1) : value);
                    }
                    continue;
                }
                if (data.isEmpty()) {
                    continue;
                }
                String payload = String.join("\n", data);
                data.clear();
                if (payload.equals("[DONE]")) {
                    done = true;
                    return null;
                }
                if (payload.equals("[KEEPALIVE]")) {
                    continue;
                }
                JsonNode event = requireObject(JSON.readTree(payload));
                if (!event.path("type").isTextual() || event.path("type").asText().isEmpty()) {
                    throw new IOException("Bamboo event is missing its type");
                }
                return event;
            }
            throw new EOFException("Bamboo event stream ended before [DONE]");
        }

        @Override
        public void close() throws IOException {
            body.close();
        }
    }
}
