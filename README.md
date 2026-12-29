# 🌊 model-gateway

A learning project: a gateway that streams replies from model providers. It has
two: [Ollama](https://ollama.com), which runs models on your machine, and a fake
one that can also hang, fail or be slow.

## 🚀 Run it

```sh
go run ./cmd/gateway -mode slow   # normal, slow, fail or hang
curl -N -d '{"prompt":"hi"}' localhost:8080/v1/stream   # in another terminal
go test -race ./...
```

Time limits are flags: `-body 10s -first-token 10s -idle 15s -total 2m`. To see a 504, run
`-mode slow -first-token 200ms`.

## 🦙 Use a real model with Ollama

You need:

- Go 1.27 or later.
- Ollama. This was tested with version 0.40.26.
- Free disk space and memory for the model. `llama3.1:8b` downloads 4.9 GB and
  uses about 5.3 GB of memory. For a smaller machine, `llama3.2:1b` downloads
  1.3 GB.

**1. Install Ollama.** With Homebrew on macOS:

```sh
brew install ollama
```

For Linux, Windows or the desktop app, see the
[download page](https://ollama.com/download).

**2. Start it** and leave it running. Skip this if the desktop app is open.

```sh
ollama serve
```

**3. Download a model** in another terminal, and check that it answers:

```sh
ollama pull llama3.1:8b
ollama run llama3.1:8b "Say hi"
```

**4. Run the gateway** and send it a prompt from another terminal:

```sh
go run ./cmd/gateway -provider ollama -model llama3.1:8b
curl -N -d '{"prompt":"hi"}' localhost:8080/v1/stream
```

A request can choose another downloaded model with `"model":"qwen3"`.

The gateway loads the default model before it listens, and `-keep-alive 30m`
keeps it loaded. Thinking is turned off, because the gateway would see it only as
silence.

| Problem | Likely cause |
| --- | --- |
| The log says `cannot load the model` with `connection refused` | Ollama is not running, or `-ollama-url` is wrong |
| 404 `model not found` | The model is not downloaded: run `ollama pull` |
| 504 on the first request to another model | It was still loading: try again, or raise `-first-token` |

## 🔭 Traces

Each request makes one OpenTelemetry span, printed as JSON on standard output.
Logs go to standard error and carry the same `trace_id`. Prompts and replies are
never recorded.

| In the span | Meaning |
| --- | --- |
| Start and end time | Total time |
| `gen_ai.response.time_to_first_chunk` | Seconds from calling the provider to the first token |
| `gateway.tokens` | Token events sent to the client |
| `gateway.outcome` | `completed`, `rejected`, `timeout`, `cancelled` or `failed` |
| `http.response.status_code` | The status sent, 200 even if the stream failed later |

The `gen_ai` names come from OpenTelemetry's conventions for generative AI,
which are still in development and may change.

## 🧩 Components

The server depends only on the `Provider` interface.

```mermaid
flowchart LR
    client[Client]
    main["cmd/gateway<br/>main.go"]
    subgraph gateway[Gateway process]
        server["internal/server<br/>HTTP and SSE"]
        contract["Provider interface<br/>internal/provider"]
        fake["Fake provider<br/>normal, slow, fail, hang"]
        real["Ollama provider"]
    end
    ollama["Ollama<br/>localhost:11434"]
    client -->|"POST /v1/stream"| server
    server -->|"SSE events"| client
    server -->|"Stream(ctx, req)"| contract
    fake -.->|implements| contract
    fake -->|"channel of Event"| server
    real -.->|implements| contract
    real -->|"channel of Event"| server
    real -->|"POST /api/chat"| ollama
    ollama -->|"JSON lines"| real
    main -.->|"creates and connects"| server
    main -.->|creates one| fake
    main -.->|creates one| real
```

## 🔄 One request

```mermaid
sequenceDiagram
    participant C as Client
    participant S as Server
    participant P as Provider goroutine
    C->>S: POST /v1/stream with a JSON prompt
    S->>P: Stream(ctx, req)
    P-->>S: first event (token)
    Note over S: Commit point: status 200 is sent
    S-->>C: event: token
    loop each remaining token
        P-->>S: token
        S-->>C: event: token (flushed)
    end
    P-->>S: done
    S-->>C: event: done
    Note over S: Log outcome=completed
```

If the client disconnects, `ctx` is cancelled and the provider goroutine stops.
With Ollama, that also closes the call to `/api/chat`, and Ollama stops
generating.

## 🔁 From Ollama to the client

Two goroutines work on each request. The provider's reads Ollama's format, the
server's writes SSE, and a channel of `Event` connects them. The provider's
starts only after Ollama accepts the request, so a refusal can still become an
HTTP error.

```mermaid
sequenceDiagram
    participant O as Ollama
    participant P as Provider goroutine
    participant S as Server goroutine
    participant C as Client
    S->>O: Stream sends POST /api/chat
    O-->>S: status 200
    S->>P: Stream starts it and returns the channel
    loop each token
        O-->>P: JSON line
        Note over P: readReply decodes it
        P-->>S: send puts an Event in the channel
        S-->>C: writeEvent writes SSE and flushes
    end
    O-->>P: line with done true
    P-->>S: KindDone
    S-->>C: event: done
```

The same token in each format:

| Where | Format |
| --- | --- |
| Ollama to provider | `{"message":{"content":"Paris"},"done":false}` |
| Provider to server | `Event{Kind: KindToken, Token: "Paris"}` |
| Server to client | `event: token` and `data: {"text":"Paris"}` |

## 🏁 How a request can end

```mermaid
flowchart TD
    start[Request received] --> body{Body received<br/>in time?}
    body -->|no| slow["408<br/>log: rejected"]
    body -->|yes| valid{Valid JSON<br/>with a prompt?}
    valid -->|no| bad["400<br/>log: rejected"]
    valid -->|yes| first{First event?}
    first -->|model not found| missing["404<br/>log: rejected"]
    first -->|provider overloaded| busy["503<br/>log: failed"]
    first -->|"any other error, or channel closed"| gateway502["502<br/>log: failed"]
    first -->|"first-token or total limit"| gateway504["504<br/>log: timeout"]
    first -->|token| commit["Commit: status 200<br/>send the token"]
    first -->|done| done["Send done<br/>log: completed"]
    commit --> following{Next event?}
    following -->|token| send[Send the token]
    send --> following
    following -->|done| done
    following -->|"error, or closed without a final event"| failed["Send error in the stream<br/>log: failed"]
    following -->|"idle or total limit"| late["Send error in the stream<br/>log: timeout"]
    first -->|client left| cancelled["Stop the provider<br/>log: cancelled"]
    following -->|client left| cancelled
```

After the commit point the status can't change, so a failure is reported as an
`error` event inside the stream.

## 🚧 Not built yet

- A limit on how many requests go to Ollama at once. While it is busy, another
  request waits in its queue and can reach the first-token limit.
