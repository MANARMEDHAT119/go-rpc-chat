# Concurrent RPC Chat (Go)

Client-server chat using Go `net/rpc`, **Polling** approach.

## Run
```
go run ./server                      # terminal 1  (default :1234)
go run ./client -name sirii          # terminal 2
go run ./client -name alice            # terminal 3
go run ./client -name ali              # terminal 4
```
Client commands: `/users`, `/quit`, or any text to broadcast. Ctrl+C also exits cleanly.

## Design
- `common/`: shared RPC types. `server/`: `ChatService` (Join, Leave, Send, ListUsers, Poll). `client/`: terminal UI.
- **Polling**: each user has a message queue on the server; the client calls `Chat.Poll` every 500ms and prints what comes back.
- **Concurrency**: `net/rpc` runs each request in its own goroutine; one `sync.Mutex` guards the user map and queues.
- **Join/Leave**: server queues a system notification for every other user.
- **Broadcast**: sender is excluded from the broadcast.
- **Duplicate usernames**: `Join` returns an error and the client exits.
- **Unexpected disconnect**: `Poll` is a heartbeat; a reaper goroutine removes users silent for >10s and notifies the others.
- **Clean shutdown**: client sends `Leave` on Ctrl+C/`/quit`; server stops accepting, stops the reaper, and exits on Ctrl+C.
