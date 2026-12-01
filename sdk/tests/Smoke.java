import com.fasterxml.jackson.databind.JsonNode;
import io.github.bigduu.bamboo.BambooClient;
import java.net.URI;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;

class Smoke {
    interface Request {
        void run() throws Exception;
    }

    private static void require(boolean condition, String message) {
        if (!condition) {
            throw new AssertionError(message);
        }
    }

    private static void expectStatus(int status, Request request) throws Exception {
        try {
            request.run();
            throw new AssertionError("Expected HTTP " + status);
        } catch (BambooClient.ApiException error) {
            require(error.status() == status, error.body());
        }
    }

    private static void waitForSettledRun(BambooClient client, String id, String status) throws Exception {
        for (int attempt = 0; attempt < 100; attempt++) {
            var session = client.getSession(id).path("session");
            if (!session.path("is_running").asBoolean() && session.path("last_run_status").asText().equals(status)) {
                return;
            }
            Thread.sleep(25);
        }
        throw new AssertionError("Bamboo did not persist run status " + status);
    }

    private static String activeRun(BambooClient client, String id) throws Exception {
        for (int attempt = 0; attempt < 100; attempt++) {
            for (var run : client.activeRuns().path("sessions")) {
                if (run.path("session_id").asText().equals(id)) {
                    return run.path("run_id").asText();
                }
            }
            Thread.sleep(25);
        }
        throw new AssertionError("Run must appear in the active snapshot");
    }

    public static void main(String[] args) throws Exception {
        BambooClient client = new BambooClient(URI.create(args[0]));
        String marker = "Bamboo SDK Java " + UUID.randomUUID();
        String key = UUID.randomUUID().toString();
        var input = Map.of("message", marker);
        String id = client.chat(input, key).path("session_id").asText();
        require(!id.isEmpty() && client.chat(input, key).path("session_id").asText().equals(id), "Chat replay");
        require(client.getSession(id).path("session").path("id").asText().equals(id), "Session detail");
        expectStatus(404, () -> client.history(UUID.randomUUID().toString()));

        for (int turn = 0; turn < 2; turn++) {
            if (turn > 0) {
                client.chat(Map.of("session_id", id, "message", marker + " follow-up"));
            }
            try (var events = client.events(id)) {
                String executeKey = UUID.randomUUID().toString();
                var run = client.execute(id, Map.of(), executeKey);
                require(turn > 0 || !run.path("run_id").asText().isEmpty(), "Initial run ID");
                require(List.of("started", "already_running", "completed").contains(run.path("status").asText()), "Execute status");
                require(client.execute(id, Map.of(), executeKey).equals(run), "Execute replay");
                boolean completed = false;
                StringBuilder reply = new StringBuilder();
                for (JsonNode event; (event = events.next()) != null; ) {
                    switch (event.path("type").asText()) {
                        case "token" -> reply.append(event.path("content").asText());
                        case "complete" -> completed = true;
                    }
                }
                require(completed && reply.toString().equals("Bamboo SDK 你好"), "Completed Unicode response");
            }
            waitForSettledRun(client, id, "completed");
        }
        var inputs = new ArrayList<String>();
        var outputs = new ArrayList<String>();
        for (var message : client.history(id).path("messages")) {
            if (message.path("role").asText().equals("user")) {
                inputs.add(message.path("content").asText());
            } else if (message.path("role").asText().equals("assistant")) {
                outputs.add(message.path("content").asText());
            }
        }
        require(inputs.equals(List.of(marker, marker + " follow-up")), "History from both turns");
        require(outputs.equals(List.of("Bamboo SDK 你好", "Bamboo SDK 你好")), "Persisted replies");

        client.chat(Map.of("session_id", id, "message", "Bamboo SDK hold"));
        try (var events = client.events(id)) {
            client.execute(id);
            String runId = activeRun(client, id);
            expectStatus(409, () -> client.stop(id, "stale-run"));
            require(client.stop(id, runId).path("run_id").asText().equals(runId), "Exact stop");
        }
        waitForSettledRun(client, id, "cancelled");
    }
}
