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
>>> SEND reading #1: 22.18 °C
>>> SEND reading #2: 28.20 °C
    <<< ALERT reading #2: High temperature: 28.20 C > 28.0 C
>>> SEND reading #3: 27.52 °C
>>> SEND reading #4: 29.28 °C
    <<< ALERT reading #4: High temperature: 29.28 C > 28.0 C
>>> SEND reading #5: 31.87 °C
    <<< ALERT reading #5: High temperature: 31.87 C > 28.0 C
>>> SEND reading #6: 20.36 °C
>>> SEND reading #7: 30.54 °C
    <<< ALERT reading #7: High temperature: 30.54 C > 28.0 C
>>> SEND reading #8: 30.19 °C
    <<< ALERT reading #8: High temperature: 30.19 C > 28.0 C
>>> SEND reading #9: 20.88 °C
>>> SEND reading #10: 24.63 °C
>>> SEND reading #11: 28.91 °C
    <<< ALERT reading #11: High temperature: 28.91 C > 28.0 C
>>> SEND reading #12: 30.99 °C
    <<< ALERT reading #12: High temperature: 30.99 C > 28.0 C
>>> SEND reading #13: 20.62 °C
>>> SEND reading #14: 26.32 °C
>>> SEND reading #15: 21.42 °C
Bidirectional stream finished.
```
</details>

<details>
<summary>Server log (<code>server.log</code>)</summary>

```text
...
Stream opened
#1 WindowsSensor: 22.18 C
#2 WindowsSensor: 28.20 C
   -> ALERT for reading #2
#3 WindowsSensor: 27.52 C
#4 WindowsSensor: 29.28 C
   -> ALERT for reading #4
#5 WindowsSensor: 31.87 C
   -> ALERT for reading #5
#6 WindowsSensor: 20.36 C
#7 WindowsSensor: 30.54 C
   -> ALERT for reading #7
#8 WindowsSensor: 30.19 C
   -> ALERT for reading #8
#9 WindowsSensor: 20.88 C
#10 WindowsSensor: 24.63 C
#11 WindowsSensor: 28.91 C
   -> ALERT for reading #11
#12 WindowsSensor: 30.99 C
   -> ALERT for reading #12
#13 WindowsSensor: 20.62 C
#14 WindowsSensor: 26.32 C
#15 WindowsSensor: 21.42 C
 Stream closed: 15 readings, 7 alerts
```
</details>

### Task 2: Concurrency, deadlines, and stream cancellation

1. **`streaming_server.py`:** changed `WatchPrices` to allow up to `100` updates with a `0.5 s` sleep per tick.
2. **`remote_client.py`:** added `run_deadline_test`, which calls `WatchPrices` with `updates=100` and `timeout=2.0`.
3. **Run and test:** the client received 4 updates, then got `DEADLINE_EXCEEDED` at 2.00 s. The server log showed `Subscription cancelled.`
4. **Explanation:** after 2 s, the client cancels the call. The cancellation travels through the ngrok tunnel to the server, so `context.is_active()` becomes `False` and the server stops sending prices early. This frees the server thread.

<details>
<summary>Client output (<code>remote_client.py</code>)</summary>

```text
=== WatchPrices with 2 s deadline ===
 0.22s  Update 1 | Price $100.16
 0.72s  Update 2 | Price $99.60
 1.21s  Update 3 | Price $99.07
 1.72s  Update 4 | Price $100.41
 2.01s  gRPC error: StatusCode.DEADLINE_EXCEEDED (Stream removed (Deadline Exceeded))
Received 4 of 100 updates before the deadline.
```
</details>

<details>
<summary>Server log (<code>server.log</code>)</summary>

```text
Subscription cancelled.
```
</details>

## Lab 3

### Task 1: Failure handling and fallback to Worker 1

1. **`Head.ipynb` (`head_app.py`):** in `VoteGateway.vote`, replaced `raise HTTPException(status_code=502, ...)` with a printed warning and `return await self.box.record.remote(vote.choice, vote.vote_id, "Worker 1 (Fallback)")`.
2. **`Head.ipynb` (install cell):** pinned Ray to `2.60.0`, because `ray start` in version `2.61` fails without an authentication token.
3. **`Client.ipynb`:** added a check that expects 100 votes in total: 50 from `Worker 1` and 50 from `Worker 1 (Fallback)`.
4. **Run and test:** first ran the batch with both workers online (50 / 50). Then stopped the Worker 2 server, reset the tally and sent the 100 votes again. All 100 succeeded, with the same tally as before.
5. **Explanation:** when Worker 2 is down, the Head catches the error and records the vote itself, so no vote is lost. The `vote_id` stays the same, so no vote is counted twice.

<details>
<summary>Client output, both workers online</summary>

```text
Tally: {'Burgers': 28, 'Pizza': 38, 'Tacos': 34}
Total: 100
Processed by: {'Worker 1': 50, 'Worker 2': 50}
HTTP failures: 0
PASS: 100 unique votes, 0 lost updates, both Colab VMs handled votes.
```
</details>

<details>
<summary>Client output, Worker 2 stopped</summary>

```text
Elapsed seconds: 8.28
Returned responses: 100
vote-000 Worker 1 5c6e2b674cb8 OK
vote-001 Worker 1 (Fallback) 5c6e2b674cb8 OK
vote-002 Worker 1 5c6e2b674cb8 OK
vote-003 Worker 1 (Fallback) 5c6e2b674cb8 OK
...
{'tally': {'Burgers': 28, 'Pizza': 38, 'Tacos': 34}, 'total': 100, 'processed_by': {'Worker 1': 50, 'Worker 1 (Fallback)': 50}, 'worker2_configured': True}
PASS: Worker 2 was down, but all 100 votes were counted.
```
</details>

<details>
<summary>Head log</summary>

```text
WARNING: Worker 2 failed for vote-009 (HTTPStatusError); falling back to Worker 1
WARNING: Worker 2 failed for vote-001 (HTTPStatusError); falling back to Worker 1
WARNING: Worker 2 failed for vote-003 (HTTPStatusError); falling back to Worker 1
WARNING: Worker 2 failed for vote-005 (HTTPStatusError); falling back to Worker 1
WARNING: Worker 2 failed for vote-015 (HTTPStatusError); falling back to Worker 1
...
```
</details>

### Task 2: Async actor and race conditions

1. **`Head.ipynb` (`head_app.py`):** temporarily changed `BallotBox.record` to `async def` and added `await asyncio.sleep(0.05)` before `self.seen.add(vote_id)`.
2. **`Head.ipynb` (new cells):** added a test where 10 threads send the same `vote_id` at the same time, and a cell that deletes the old `BallotBox` so that the changed code is loaded.
3. **Run and test:** the sync version always counted the vote once. The async version counted it more than once, and the number changed from run to run, because it depends on timing.
4. **What goes wrong:** at the `await`, the actor starts the other calls. Every call that arrives before the `vote_id` is saved in `seen` counts the same vote again.
5. **Why the sync version is safe:** the actor finishes one call before starting the next. The first call saves the `vote_id`, so all the others are duplicates.

<details>
<summary>Test output</summary>

```text
sync:            {'tally': {'Burgers': 0, 'Pizza': 1, 'Tacos': 0}, 'total': 1, 'processed_by': {'Worker 1': 1}, 'worker2_configured': False}
async (one run): {'tally': {'Burgers': 0, 'Pizza': 10, 'Tacos': 0}, 'total': 1, 'processed_by': {'Worker 1': 10}, 'worker2_configured': False}
```
</details>

## Lab 4

### Task 1: Fault tolerance and message buffering

1. **Consumer stopped:** `producer_cluj` kept sending readings, and the `Ready` count of `temp_queue_cluj` kept growing for as long as the consumer was offline. The Mures pair was not affected.
2. **Consumer restarted:** it processed all the waiting messages in order and no reading was lost, but the running average started again from the first message.

**Question 1. Why did `producer_cluj` continue working normally while `consumer_cluj` was offline?**
The producer sends its messages to RabbitMQ, not directly to the consumer, so it does not need the consumer to be online. RabbitMQ kept the messages in `temp_queue_cluj` until the consumer came back.

**What happens to the consumer's in-memory running average when the container restarts?**
It is lost. `total_temp` and `reading_count` exist only in the memory of the consumer process, so they start again from 0. The average was 4.99 °C before the stop, and 5.74 °C after the restart, which is the value of the first waiting reading.

<details>
<summary>Consumer log (<code>docker logs consumer_cluj</code>)</summary>

```text
...
[Cluj Consumer] RECEIVED at 14:44:05: 1.73°C | Computed Avg: 5.02°C
[Cluj Consumer] RECEIVED at 14:44:09: 1.16°C | Computed Avg: 4.99°C
[Cluj Consumer] Waiting for messages on 'temp_queue_cluj'...
[Cluj Consumer] RECEIVED at 14:44:13: 5.74°C | Computed Avg: 5.74°C
[Cluj Consumer] RECEIVED at 14:44:17: 1.23°C | Computed Avg: 3.49°C
[Cluj Consumer] RECEIVED at 14:44:21: 0.4°C | Computed Avg: 2.46°C
...
```
</details>

### Task 2: Message acknowledgments (`basic_ack`)

**Question 2. What would happen if `consumer_cluj` crashed after receiving a message, but before executing `ch.basic_ack(...)`?**
The message would not be lost. RabbitMQ deletes a message only after the `ack`, so it would put it back in the queue and deliver it again when the consumer restarts. With `prefetch_count=1`, at most one message has to be redelivered.
