# Concurrent Chat System over RPC (Go)

A multi-process chat in Go using the standard library's `net/rpc`. One server process keeps the room, and each client runs in its own terminal. Messages are pushed to clients through RPC callbacks, so nobody polls.

No external dependencies.

![A server and two clients: messages, a crashed client being removed, and server shutdown](docs/screenshot.png)

**Why it is worth a look:** once clients are separate processes, they crash, hang and disappear. The interesting part is what the server does then.

## How it works

```
 client (alice)                     server :12345                    client (bob)
 ──────────────                     ─────────────                    ────────────
 starts a callback RPC server
 on 127.0.0.1:<random port>
      │  Chat.Join{alice, addr} ───►  dials alice's callback
      │                               stores the session
      │  Chat.Send{alice, "hi"} ───►  snapshots other clients  ───►  ClientReceiver.Deliver(event)
      │                               broadcasts concurrently        prints "alice: hi"
      │  Chat.Leave{alice}      ───►  closes the callback, tells the others
```

- **Two RPC directions.** Clients call `Chat.Join`, `Chat.Send`, `Chat.Users` and `Chat.Leave` on the server. The server calls `ClientReceiver.Deliver` on each client to push `message`, `join` and `leave` events.
- **Shared types** live in `shared/`, so both sides agree on argument and event shapes.
- **Lock, snapshot, release.** The server copies the recipient list under a mutex and sends outside it, so a slow client never holds the lock. A sender waits at most the delivery timeout.
- **Failed clients are removed.** A push that fails or takes longer than 2 seconds disconnects that client and tells the room.
- **Unique one-word usernames.** A name already in use is refused. If its holder no longer answers, the name is freed.
- **Graceful exit.** `quit` or Ctrl+C on a client leaves the room first. Ctrl+C on the server disconnects every client, and they exit.

## Run

Requires Go 1.22 or later.

```bash
# terminal 1
go run ./server

# terminal 2, 3, ...
go run ./client
```

Each client asks for a username (one word), then accepts these commands:

| Command | What it does |
|---|---|
| `send <message>` | Send to every other connected client |
| `users` | List connected users |
| `who` | Show this client's username |
| `help` | Show the commands |
| `quit` / `exit` | Leave the chat and exit |

## Test

```bash
go test -race ./...
```

The server tests run real RPC connections over loopback and cover validation, fan-out, a crashed client and a stuck client. CI runs them on every push with `gofmt` and `go vet`.

## Scope

A learning project on one machine: everything listens on `127.0.0.1`, and there is no authentication, so any local RPC caller can send as any user.

## Layout

```
server/chat.go   Chat service: sessions, broadcast, eviction
server/main.go   Listener and shutdown
client/main.go   Console client and the callback receiver
shared/types.go  RPC argument, reply and event types
```

See also: [Concurrent-Chat-System-Go](https://github.com/loka0001/Concurrent-Chat-System-Go), the single-process version built on goroutines and channels.

## License

[MIT](LICENSE)
