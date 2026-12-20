
# for compilation
#python -m grpc_tools.protoc -I . --python_out=. --grpc_python_out=. streaming.proto

import grpc
import random
import time
import queue
import threading

# Python modules generated from streaming.proto
import streaming_pb2
import streaming_pb2_grpc


# Replace this address with the one printed by ngrok.
# Do not include "tcp://".
SERVER_ADDRESS = "6.tcp.ngrok.io:28900"

def temperature_generator():
    """Generate five simulated temperature measurements."""

    for i in range(5):
        temperature = round(random.uniform(18, 30), 2)

        print(f"Sending temperature: {temperature} °C")

        # yield sends a new message into the gRPC stream.
        yield streaming_pb2.TemperatureReading(
            sensor_id="WindowsSensor",
            celsius=temperature
        )

        #stime.sleep(0.15)

# NEW TASK1
_STOP = object()  # signals the end of sending


def requests_from_queue(q):
    """gRPC reads the outgoing readings from this generator."""
    while True:
        item = q.get()
        if item is _STOP:
            return          # client closes its sending side
        yield item


def receive_alerts(responses):
    """Background thread: prints alerts as soon as they arrive."""
    try:
        for alert in responses:
            print(f"    <<< ALERT reading #{alert.reading_number}: {alert.message}", flush=True)
    except grpc.RpcError as error:
        print("Receiver error:", error.code(), error.details())


def run_bidirectional(channel):
    stub = streaming_pb2_grpc.SensorServiceStub(channel)
    outgoing = queue.Queue()

    # Opens the bidirectional stream; returns the response iterator immediately.
    responses = stub.MonitorTemperatures(requests_from_queue(outgoing), timeout=60)

    # Background thread reads the alerts.
    receiver = threading.Thread(target=receive_alerts, args=(responses,), daemon=True)
    receiver.start()

    # Main thread sends 15 readings, 0.5 s apart.
    for i in range(1, 16):
        temperature = round(random.uniform(20, 32), 2)
        print(f">>> SEND reading #{i}: {temperature:.2f} °C", flush=True)
        outgoing.put(streaming_pb2.TemperatureReading(
            sensor_id="WindowsSensor", celsius=temperature
        ))
        time.sleep(0.5)

    outgoing.put(_STOP)        # finished sending
    receiver.join(timeout=10)  # wait for the server to close its side
    print("Bidirectional stream finished.")

def main():
    # Create a channel to the remote Colab server through ngrok.
    with grpc.insecure_channel(SERVER_ADDRESS) as channel:

        try:
            # Check whether the server is reachable.
            grpc.channel_ready_future(channel).result(timeout=15)
            print("Connected to gRPC server!")

            # --- CLIENT STREAMING ---
            # Send many temperature readings to the server.
            sensor = streaming_pb2_grpc.SensorServiceStub(channel)

            result = sensor.UploadTemperatures(
                temperature_generator(),
                timeout=30
            )

            print(f"Measurements: {result.count}")
            print(f"Average: {result.average_celsius:.2f} °C")

            # --- SERVER STREAMING ---
            # Subscribe to simulated stock price updates.
            market = streaming_pb2_grpc.MarketServiceStub(channel)

            request = streaming_pb2.StockRequest(
                symbol="AAPL",
                updates=5
            )

            for price in market.WatchPrices(request, timeout=30):
                print(
                    f"Stock {price.symbol} | "
                    f"Update {price.sequence} | "
                    f"Price ${price.price:.2f}"
                )
                
            #NEW TASK1
            print("\n=== MonitorTemperatures ===")
            run_bidirectional(channel)

        except grpc.RpcError as error:
            print("gRPC error:", error.code())
            print("Details:", error.details())
        except grpc.FutureTimeoutError:
            print("Connection timed out. Check the ngrok address.")


if __name__ == "__main__":
    main()
