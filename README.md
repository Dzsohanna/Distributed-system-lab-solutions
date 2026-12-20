# Distributed-system-lab-solutions

## Lab 1

### Task 1: Bidirectional streaming

1. **`streaming.proto`:** added a `ChatService` with a `Chat` method (`stream` on both request and response) and a `ChatMessage` message (`sender`, `text`). 
2. **`streaming_server.py`:** added a `ChatService` class. `Chat` loops over the client's messages, prints each one, and replies `Hi`. When the client stops sending, it sends `Bye!`.
3. **`chat_client.py`:** a generator sends `Hello`, `Bye` and `Ola`, while a `for` loop prints the server's replies.
4. **Run and test:** restarted the streaming server and ran the client (output: `Hi`, `Hi`, `Hi`, `Bye!`). Added an assertion test in section 7 that prints `PASS: bidirectional chat works.`

### Task 2: Fault handling observation

1. **Streaming server stopped mid-stream:** the client got a `grpc.RpcError` with `UNAVAILABLE` after 2 price updates.
2. **Unary server stopped, call made:** `UNAVAILABLE` immediately (`Connection refused`).
3. **Same with `wait_for_ready=True`:** the client waited the full 2 s timeout and got `DEADLINE_EXCEEDED`.
