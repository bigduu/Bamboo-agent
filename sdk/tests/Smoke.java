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

    private static String waitForReply(BambooClient client, String id, String inputId) throws Exception {
        for (int attempt = 0; attempt < 60; attempt++) {
            String reply = client.replyTo(id, inputId);
            if (reply != null) return reply;
            Thread.sleep(100);
        }
        throw new AssertionError("The admitted input did not receive a reply");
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
        var input = Map.of("message", marker, "execution", Map.of("no_human_approver", false));
        var chat = client.chat(input, key);
        String id = chat.path("session_id").asText();
        require(chat.hasNonNull("run_id") || (chat.path("status").asText().equals(BambooClient.CHAT_QUEUED) && chat.hasNonNull("message_id")), "Initial run or queued input");
        require(!id.isEmpty() && client.chat(input, key).equals(chat), "Chat replay");
        require(client.getSession(id).path("session").path("id").asText().equals(id), "Session detail");
        expectStatus(404, () -> client.history(UUID.randomUUID().toString()));

        for (int turn = 0; turn < 2; turn++) {
            var run = turn == 0 ? chat : client.chat(Map.of("session_id", id, "message", marker + " follow-up"));
            if (BambooClient.CHAT_QUEUED.equals(run.path("status").asText())) {
                require("Bamboo SDK 你好".equals(waitForReply(client, id, run.path("message_id").asText())), "Queued reply");
                waitForSettledRun(client, id, "completed");
                continue;
            }
            require(List.of("started", "already_running", "completed").contains(run.path("status").asText()), "Chat status");
            if (turn > 0) waitForSettledRun(client, id, "completed");
            try (var events = client.events(id)) {
                boolean completed = false;
                StringBuilder reply = new StringBuilder();
                for (JsonNode event; (event = events.next()) != null; ) {
                    switch (event.path("type").asText()) {
                        case "token" -> reply.append(event.path("content").asText());
                        case "complete" -> completed = true;
                    }
                }
                require(completed, "Terminal event");
                if (turn == 0) require(reply.toString().equals("Bamboo SDK 你好"), "Unicode tokens");
            }
            waitForSettledRun(client, id, "completed");
        }
        require("Bamboo SDK 你好".equals(waitForReply(client, id, chat.path("message_id").asText())), "First input reply");
        require(client.replyTo(id, UUID.randomUUID().toString()) == null, "Missing cursor returned old output");
        require(client.resume(id).path("status").asText().equals("completed"), "Settled resume");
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
            String runId = activeRun(client, id);
            expectStatus(409, () -> client.stop(id, "stale-run"));
            require(client.stop(id, runId).path("run_id").asText().equals(runId), "Exact stop");
        }
        waitForSettledRun(client, id, "cancelled");
        String fixtureUrl = System.getenv("BAMBOO_SDK_QUEUED_FIXTURE");
        if (fixtureUrl != null) {
            var probe = new BambooClient(URI.create(fixtureUrl));
            var queued = probe.chat(Map.of("message", "java"));
            require(BambooClient.CHAT_QUEUED.equals(queued.path("status").asText()) && !queued.has("run_id"), "Queued response");
            for (String expected : new String[]{null, null, null, null, null, "queued answer"}) {
                require(java.util.Objects.equals(expected, probe.replyTo(queued.path("session_id").asText(),
                        queued.path("message_id").asText())), "Queued input cursor boundary");
            }
        }
    }
}
