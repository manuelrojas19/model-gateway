# 🌊 model-gateway

A learning project: a gateway that streams replies from model providers. For
now the only provider is a fake one, which can also hang, fail or be slow.

## 🚀 Run it

```sh
go run ./cmd/gateway -mode slow   # normal, slow, fail or hang
curl -N -d '{"prompt":"hi"}' localhost:8080/v1/stream   # in another terminal
go test -race ./...
```

Time limits are flags: `-body 10s -first-token 10s -idle 15s -total 2m`. To see a 504, run
`-mode slow -first-token 200ms`.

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
    end
    client -->|"POST /v1/stream"| server
    server -->|"SSE events"| client
    server -->|"Stream(ctx, req)"| contract
    fake -.->|implements| contract
    fake -->|"channel of Event"| server
    main -.->|"creates and connects"| server
    main -.->|creates| fake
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

- A real provider.
