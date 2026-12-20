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

### Task 3: Conceptual review

**1. What is generated from `.proto`?**
Python code: message classes (`*_pb2.py`) and client/server code (`*_pb2_grpc.py`).

**2. Which streaming direction uses `yield` in the server?**
Server streaming: the server sends many messages with `yield`.

**3. Which streaming direction uses `yield` in the client?**
Client streaming: the client sends many messages with `yield`.

**4. Why can a gRPC stream deliver replies without an external callback URL?**
The replies go back on the same open connection that the client started.

**5. What happens to an RPC when the server process exits?**
The call fails with a `grpc.RpcError` (`UNAVAILABLE`).

## Lab 2

### Task 1: Bidirectional streaming with alerts

1. **`streaming.proto`:** added a `MonitorTemperatures` method to `SensorService` (`stream` on both request and response) and a `TemperatureAlert` message (`sensor_id`, `celsius`, `threshold`, `reading_number`, `message`).
2. **`streaming_server.py`:** added `MonitorTemperatures` to the `SensorService` class. It loops over the client's readings, prints each one, and immediately yields a `TemperatureAlert` when `celsius > 28.0`, without waiting for the client stream to finish. When the client stops sending, it prints a summary (`Stream closed: 15 readings, 7 alerts`).
3. **`remote_client.py`:** the main thread sends 15 readings, 0.5 s apart, through a `queue.Queue` that feeds the request generator. A background thread (`threading.Thread`) loops over the server's replies and prints each alert as it arrives. A `_STOP` sentinel ends the sending side.
4. **Run and test:** ran `remote_client.py` locally through ngrok. All 7 readings above 28 °C got an alert right after being sent (output: `15 readings, 7 alerts`).

<details>
<summary>Client output (<code>remote_client.py</code>)</summary>

```text
=== MonitorTemperatures ===
>>> SEND reading #1: 31.28 °C
    <<< ALERT reading #1: High temperature: 31.28 C > 28.0 C
>>> SEND reading #2: 30.97 °C
    <<< ALERT reading #2: High temperature: 30.97 C > 28.0 C
>>> SEND reading #3: 31.73 °C
    <<< ALERT reading #3: High temperature: 31.73 C > 28.0 C
>>> SEND reading #4: 28.96 °C
    <<< ALERT reading #4: High temperature: 28.96 C > 28.0 C
>>> SEND reading #5: 25.15 °C
>>> SEND reading #6: 31.66 °C
    <<< ALERT reading #6: High temperature: 31.66 C > 28.0 C
>>> SEND reading #7: 24.95 °C
>>> SEND reading #8: 20.37 °C
>>> SEND reading #9: 20.63 °C
>>> SEND reading #10: 27.96 °C
>>> SEND reading #11: 27.26 °C
>>> SEND reading #12: 29.19 °C
    <<< ALERT reading #12: High temperature: 29.19 C > 28.0 C
>>> SEND reading #13: 27.42 °C
>>> SEND reading #14: 23.58 °C
>>> SEND reading #15: 29.03 °C
    <<< ALERT reading #15: High temperature: 29.03 C > 28.0 C
Bidirectional stream finished.
```
</details>

<details>
<summary>Server log (<code>server.log</code>)</summary>

```text
...
[Monitor] #5 WindowsSensor: 25.15 C
[Monitor] #6 WindowsSensor: 31.66 C
[Monitor]   -> ALERT for reading #6
[Monitor] #7 WindowsSensor: 24.95 C
[Monitor] #8 WindowsSensor: 20.37 C
[Monitor] #9 WindowsSensor: 20.63 C
[Monitor] #10 WindowsSensor: 27.96 C
[Monitor] #11 WindowsSensor: 27.26 C
[Monitor] #12 WindowsSensor: 29.19 C
[Monitor]   -> ALERT for reading #12
[Monitor] #13 WindowsSensor: 27.42 C
[Monitor] #14 WindowsSensor: 23.58 C
[Monitor] #15 WindowsSensor: 29.03 C
[Monitor]   -> ALERT for reading #15
[Monitor] Stream closed: 15 readings, 7 alerts
```
</details>
