export type JsonObject = Record<string, unknown>;

export interface ClientOptions {
  baseUrl?: string;
  token?: string;
  deviceId?: string;
  credentials?: RequestCredentials;
}

export interface RequestOptions {
  signal?: AbortSignal;
}

export interface MutationOptions extends RequestOptions {
  idempotencyKey?: string;
}

export interface ChatRequest extends JsonObject {
  message: string;
  session_id?: string;
  execution?: TurnOptions;
  model?: string;
  provider?: string;
}

export interface TurnOptions extends JsonObject {
  model?: string;
  provider?: string;
  no_human_approver?: boolean;
}

export interface Bootstrap extends JsonObject {
  schema_version: number;
  server: { product: string; version: string };
  api: { name: string; canonical_base_path: string; min_version: number; max_version: number };
  capabilities: string[];
}

export type ChatStatus = "started" | "already_running" | "queued" | "completed" | "accepted" | "local_started" | "start_failed";

export interface ChatResult extends JsonObject {
  session_id: string;
  status: ChatStatus;
  stream_url: string;
  message_id?: string;
  ingress_seq?: number;
  run_id?: string;
  sync?: JsonObject;
  start_error?: { message: string; code?: string; http_status: number };
}

export interface Execution extends JsonObject {
  session_id: string;
  status: string;
  events_url: string;
  run_id?: string;
}

export interface ActiveRuns extends JsonObject {
  sessions: Array<JsonObject & { session_id: string; run_id: string; started_at: string }>;
}

export interface SessionDetail extends JsonObject {
  session: JsonObject & { id: string; is_running: boolean; last_run_status?: string };
}

export interface History extends JsonObject {
  session_id: string;
  messages: Array<JsonObject & { role: string; content: string }>;
  is_delta: boolean;
  truncated: boolean;
  total_message_count: number;
}

export interface StopResult extends JsonObject {
  success: boolean;
  session_id: string;
  run_id: string;
}

export interface AgentEvent extends JsonObject {
  type: string;
  content?: string;
  run_id?: string;
}

export class BambooApiError extends Error {
  constructor(readonly status: number, readonly body: string) {
    super(`Bamboo API returned HTTP ${status}`);
    this.name = "BambooApiError";
  }
}

/** A single-consumer SSE stream. Close it if execution fails before iteration. */
export class EventStream implements AsyncIterable<AgentEvent> {
  readonly #reader: ReadableStreamDefaultReader<Uint8Array>;
  #closing?: Promise<void>;
  #iterated = false;

  constructor(body: ReadableStream<Uint8Array>) {
    this.#reader = body.getReader();
  }

  close(): Promise<void> {
    this.#closing ??= this.#reader.cancel().catch(() => undefined).finally(() => {
      this.#reader.releaseLock();
    });
    return this.#closing;
  }

  async *[Symbol.asyncIterator](): AsyncIterator<AgentEvent> {
    if (this.#iterated) throw new Error("Bamboo event streams can only be read once");
    this.#iterated = true;
    const decoder = new TextDecoder("utf-8", { fatal: true });
    let buffer = "";
    let data: string[] = [];
    try {
      while (!this.#closing) {
        const { done, value } = await this.#reader.read();
        if (done) break;
        buffer += decoder.decode(value, { stream: true });
        let start = 0;
        let end = buffer.indexOf("\n");
        while (end !== -1 && !this.#closing) {
          const line = buffer.slice(start, end).replace(/\r$/, "");
          start = end + 1;
          end = buffer.indexOf("\n", start);
          if (!line) {
            if (data.length === 0) continue;
            const payload = data.join("\n");
            data = [];
            if (payload === "[DONE]") return;
            if (payload === "[KEEPALIVE]") continue;
            const event = jsonObject(JSON.parse(payload));
            if (typeof event.type !== "string" || !event.type) {
              throw new Error("Bamboo event is missing its type");
            }
            yield event as AgentEvent;
          } else if (line === "data" || line.startsWith("data:")) {
            data.push(line.slice(5).replace(/^ /, ""));
          }
        }
        buffer = buffer.slice(start);
      }
      if (!this.#closing) throw new Error("Bamboo event stream ended before [DONE]");
    } finally {
      await this.close();
    }
  }
}

function jsonObject(value: unknown): JsonObject {
  if (typeof value !== "object" || value === null || Array.isArray(value)) {
    throw new Error("Expected a Bamboo JSON object");
  }
  return value as JsonObject;
}

function validSessionId(id: string): string {
  if (!id || id === "." || id === "..") throw new Error("Invalid Bamboo session ID");
  return id;
}

function sessionPath(id: string): string {
  return `/sessions/${encodeURIComponent(validSessionId(id))}`;
}

function mutationHeaders(options: MutationOptions): Headers {
  const headers = new Headers();
  if (options.idempotencyKey !== undefined) headers.set("Idempotency-Key", options.idempotencyKey);
  return headers;
}

export class BambooClient {
  readonly #baseUrl: string;
  readonly #options: Readonly<ClientOptions>;

  constructor(options: ClientOptions = {}) {
    const url = new URL(options.baseUrl ?? "http://127.0.0.1:9562");
    if (!["http:", "https:"].includes(url.protocol) || url.username || url.password || /[?#]/.test(url.href)) {
      throw new Error("Bamboo base URL must be HTTP(S) without credentials, query, or fragment");
    }
    if (Boolean(options.token) !== Boolean(options.deviceId)) {
      throw new Error("Bamboo device authentication requires both token and deviceId");
    }
    const base = url.href.replace(/\/+$/, "");
    this.#baseUrl = url.pathname.replace(/\/+$/, "").endsWith("/api/v1") ? base : `${base}/api/v1`;
    this.#options = { ...options };
  }

  bootstrap(options: RequestOptions = {}): Promise<Bootstrap> {
    return this.#json("/bootstrap", { signal: options.signal });
  }

  chat(request: ChatRequest, options: MutationOptions = {}): Promise<ChatResult> {
    return this.#post("/chat", request, options);
  }

  resume(id: string, execution: TurnOptions = {}, options: MutationOptions = {}): Promise<Execution> {
    return this.#post("/chat", { action: "resume", session_id: validSessionId(id), execution }, options);
  }

  getSession(id: string, options: RequestOptions = {}): Promise<SessionDetail> {
    return this.#json(sessionPath(id), { signal: options.signal });
  }

  activeRuns(options: RequestOptions = {}): Promise<ActiveRuns> {
    return this.#json("/runs/active", { signal: options.signal });
  }

  history(id: string, options: RequestOptions = {}): Promise<History> {
    return this.#json(`${sessionPath(id)}/history`, { signal: options.signal });
  }

  /** Read the visible reply after an admitted input. Undefined means it is not visible yet. */
  async replyTo(id: string, inputId: string, options: RequestOptions = {}): Promise<string | undefined> {
    if (!inputId) throw new Error("A Bamboo input ID is required");
    const query = new URLSearchParams({ since_message_id: inputId, require_cursor: "true" });
    const history = await this.#json<History>(`${sessionPath(id)}/history?${query}`, { signal: options.signal });
    if (history.session_id !== id || history.is_delta !== true || history.truncated) return;
    for (const message of history.messages) {
      if (message.role === "user") break;
      if (message.role === "assistant" && message.phase !== "commentary" && message.content?.trim() &&
          !(Array.isArray(message.tool_calls) && message.tool_calls.length)) return message.content;
    }
  }

  async events(id: string, options: RequestOptions = {}): Promise<EventStream> {
    const response = await this.#request(`${sessionPath(id)}/events`, "text/event-stream", {
      signal: options.signal,
    });
    if (!response.body) throw new Error("Bamboo event stream has no body");
    return new EventStream(response.body);
  }

  async stop(id: string, runId: string, options: RequestOptions = {}): Promise<StopResult> {
    const path = `${sessionPath(id)}/stop`;
    if (!runId || runId.length > 128 || /[^!-~]/.test(runId)) throw new Error("Invalid Bamboo run ID");
    const bootstrap = await this.bootstrap(options);
    if (bootstrap.server?.product !== "bamboo" ||
        !Array.isArray(bootstrap.capabilities) ||
        !bootstrap.capabilities.includes("http.single_chat_turn.v1")) {
      throw new Error("Bamboo server does not advertise exact run cancellation");
    }
    const stopped = await this.#json<StopResult>(path, {
      method: "POST", signal: options.signal, headers: { "Bamboo-Run-Id": runId },
    });
    if (stopped.success !== true || stopped.session_id !== id || stopped.run_id !== runId) {
      throw new Error("Bamboo did not confirm cancellation of the selected run");
    }
    return stopped;
  }

  #post<T extends JsonObject>(path: string, body: JsonObject, options: MutationOptions): Promise<T> {
    const headers = mutationHeaders(options);
    headers.set("Content-Type", "application/json");
    return this.#json(path, { method: "POST", headers, body: JSON.stringify(body), signal: options.signal });
  }

  async #json<T extends JsonObject>(path: string, options: RequestInit): Promise<T> {
    const response = await this.#request(path, "application/json", options);
    return jsonObject(await response.json()) as T;
  }

  async #request(path: string, accept: string, options: RequestInit): Promise<Response> {
    const headers = new Headers(options.headers);
    headers.set("Accept", accept);
    if (this.#options.token && this.#options.deviceId) {
      headers.set("Authorization", `Bearer ${this.#options.token}`);
      headers.set("X-Device-Id", this.#options.deviceId);
    }
    const response = await fetch(this.#baseUrl + path, {
      ...options,
      headers,
      credentials: this.#options.credentials,
      redirect: "error",
    });
    if (!response.ok) throw new BambooApiError(response.status, await response.text());
    const mediaType = response.headers.get("content-type")?.split(";", 1)[0]?.trim().toLowerCase();
    if (mediaType !== accept) {
      await response.body?.cancel();
      throw new Error(`Expected Bamboo content type ${accept}`);
    }
    return response;
  }
}
