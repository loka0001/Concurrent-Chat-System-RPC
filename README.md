# Concurrent Chat System over RPC (Go)

A multi-process chat in Go using the standard library's `net/rpc`. One server process keeps the room, and each client runs in its own terminal. Messages are pushed to clients through RPC callbacks, so nobody polls.

No external dependencies.

## How it works

```
 client (alice)                     server :12345                    client (bob)
 ──────────────                     ─────────────                    ────────────
 starts a callback RPC server
 on 127.0.0.1:<random port>
      │  Chat.Join{alice, addr} ───►  dials alice's callback
      │                               stores the session
      │  Chat.Send{alice, "hi"} ───►  snapshots other clients  ───►  Receiver.Deliver(event)
      │                               broadcasts concurrently        prints "alice: hi"
      │  Chat.Leave{alice}      ───►  closes the callback, tells the others
```

- **Two RPC directions.** Clients call `Chat.Join`, `Chat.Send`, `Chat.Users` and `Chat.Leave` on the server. The server calls `Receiver.Deliver` on each client to push `message`, `join` and `leave` events.
- **Shared types** live in `shared/`, so both sides agree on argument and event shapes.
- **Lock, snapshot, release.** The server copies the recipient list under a mutex and sends outside it, so one slow client can't stall the room.
- **Unique usernames.** A second client with a name already in use is refused.
- **Graceful exit.** Ctrl+C on the server closes every client connection, and `quit` on a client leaves the room first.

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

## Layout

```
server/main.go   Chat service: sessions, broadcast, shutdown
client/main.go   Console client and the callback receiver
shared/types.go  RPC argument, reply and event types
```

See also: [Concurrent-Chat-System-Go](https://github.com/loka0001/Concurrent-Chat-System-Go), the single-process version built on goroutines and channels.
