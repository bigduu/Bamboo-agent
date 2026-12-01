package bamboo

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"reflect"
	"strings"
	"testing"
	"time"
)

func TestBambooSessionLifecycle(t *testing.T) {
	baseURL := os.Getenv("BAMBOO_SDK_TEST_URL")
	if baseURL == "" {
		t.Skip("run sdk/tests/smoke.mjs with a Bamboo binary to start the fixture")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	client, err := NewClient(baseURL, Options{})
	if err != nil {
		t.Fatal(err)
	}
	key := fmt.Sprintf("sdk-go-%d", time.Now().UnixNano())
	marker := "Bamboo SDK Go " + key
	input := Object{"message": marker}
	chat, err := client.Chat(ctx, input, key)
	if err != nil || chat.SessionID == "" {
		t.Fatalf("chat = %#v, %v", chat, err)
	}
	id := chat.SessionID
	if replay, err := client.Chat(ctx, input, key); err != nil || replay.SessionID != id {
		t.Fatalf("chat replay = %#v, %v", replay, err)
	}
	detail, err := client.GetSession(ctx, id)
	if session, ok := detail["session"].(map[string]any); err != nil || !ok || session["id"] != id {
		t.Fatalf("wrong session detail: %#v, %v", detail, err)
	}
	_, err = client.History(ctx, "missing-"+key)
	expectStatus(t, err, 404)

	for turn := 0; turn < 2; turn++ {
		if turn > 0 {
			if _, err := client.Chat(ctx, Object{"session_id": id, "message": marker + " follow-up"}, ""); err != nil {
				t.Fatal(err)
			}
		}
		if !t.Run(fmt.Sprintf("turn-%d", turn), func(t *testing.T) {
			stream, err := client.Events(ctx, id)
			if err != nil {
				t.Fatal(err)
			}
			defer stream.Close()
			executeKey := fmt.Sprintf("%s-%d", key, turn)
			run, err := client.Execute(ctx, id, nil, executeKey)
			if err != nil || (turn == 0 && run.RunID == "") {
				t.Fatalf("execute = %#v, %v", run, err)
			}
			switch run.Status {
			case "started", "already_running", "completed":
			default:
				t.Fatalf("unexpected execution status %q", run.Status)
			}
			if replay, err := client.Execute(ctx, id, nil, executeKey); err != nil || !reflect.DeepEqual(replay, run) {
				t.Fatalf("execute replay = %#v, %v", replay, err)
			}
			var tokens strings.Builder
			completed := false
			for {
				event, err := stream.Next()
				if err == io.EOF {
					break
				}
				if err != nil {
					t.Fatal(err)
				}
				if event.Type == "token" {
					tokens.WriteString(event.Content)
				}
				completed = completed || event.Type == "complete"
			}
			if !completed || tokens.String() != "Bamboo SDK 你好" {
				t.Fatalf("completed = %v, tokens = %q", completed, tokens.String())
			}
		}) {
			return
		}
		waitForSettledRun(t, ctx, client, id, "completed")
	}
	history, err := client.History(ctx, id)
	if err != nil {
		t.Fatal(err)
	}
	var inputs []string
	var outputs []string
	for _, entry := range history["messages"].([]any) {
		message := entry.(map[string]any)
		if message["role"] == "user" {
			inputs = append(inputs, message["content"].(string))
		} else if message["role"] == "assistant" {
			outputs = append(outputs, message["content"].(string))
		}
	}
	if !reflect.DeepEqual(inputs, []string{marker, marker + " follow-up"}) {
		t.Fatalf("history inputs = %q", inputs)
	}
	if !reflect.DeepEqual(outputs, []string{"Bamboo SDK 你好", "Bamboo SDK 你好"}) {
		t.Fatalf("history outputs = %q", outputs)
	}
	if _, err := client.Chat(ctx, Object{"session_id": id, "message": "Bamboo SDK hold"}, ""); err != nil {
		t.Fatal(err)
	}
	stream, err := client.Events(ctx, id)
	if err != nil {
		t.Fatal(err)
	}
	defer stream.Close()
	_, err = client.Execute(ctx, id, nil, "")
	if err != nil {
		t.Fatal(err)
	}
	runID := activeRun(t, ctx, client, id)
	_, err = client.Stop(ctx, id, "stale-run")
	expectStatus(t, err, 409)
	if stopped, err := client.Stop(ctx, id, runID); err != nil || stopped.RunID != runID {
		t.Fatalf("exact stop = %#v, %v", stopped, err)
	}
	waitForSettledRun(t, ctx, client, id, "cancelled")
}

func activeRun(t *testing.T, ctx context.Context, client *Client, id string) string {
	t.Helper()
	for attempt := 0; attempt < 100; attempt++ {
		active, err := client.ActiveRuns(ctx)
		if err != nil {
			t.Fatal(err)
		}
		for _, run := range active.Sessions {
			if run.SessionID == id {
				return run.RunID
			}
		}
		time.Sleep(25 * time.Millisecond)
	}
	t.Fatal("run must appear in the active snapshot")
	return ""
}

func waitForSettledRun(t *testing.T, ctx context.Context, client *Client, id, status string) {
	t.Helper()
	for attempt := 0; attempt < 100; attempt++ {
		detail, err := client.GetSession(ctx, id)
		if err != nil {
			t.Fatal(err)
		}
		session := detail["session"].(map[string]any)
		if session["is_running"] == false && session["last_run_status"] == status {
			return
		}
		time.Sleep(25 * time.Millisecond)
	}
	t.Fatalf("Bamboo did not persist run status %q", status)
}

func expectStatus(t *testing.T, err error, status int) {
	t.Helper()
	var apiError *APIError
	if !errors.As(err, &apiError) || apiError.Status != status || apiError.Body == "" {
		t.Fatalf("expected HTTP %d with an error body, got %v", status, err)
	}
}
