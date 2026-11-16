"""Match a produced event to consumer output, including its Kafka coordinates."""
import argparse
import json
import re
import subprocess
import time


def events(text, direction):
    result = {}
    pattern = re.compile(rf"{direction}: topic=(\S+) partition=(\d+) offset=(\d+) key=(\S+) \| (\{{.*\}})")
    for match in pattern.finditer(text):
        topic, partition, offset, key, payload = match.groups()
        value = json.loads(payload)
        result[value["eventId"]] = (topic, partition, offset, key, value)
    return result


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--release", default="event-pipeline")
    parser.add_argument("--namespace", default="kafka")
    parser.add_argument("--timeout", type=int, default=120)
    args = parser.parse_args()
    deadline = time.monotonic() + args.timeout
    while time.monotonic() < deadline:
        logs = []
        for component in ("producer", "consumer"):
            output = subprocess.run(
                ["kubectl", "logs", f"deployment/{args.release}-{component}", "-n", args.namespace, "--tail=500"],
                capture_output=True, text=True, timeout=15, check=False,
            )
            logs.append(output.stdout)
        sent, received = events(logs[0], "Sent"), events(logs[1], "Received")
        for event_id in sent.keys() & received.keys():
            if sent[event_id] == received[event_id]:
                print(f"Delivery verified: {event_id} topic/partition/offset/key/payload match")
                return
        time.sleep(2)
    raise SystemExit("Delivery verification failed: no matching producer/consumer event before timeout")


if __name__ == "__main__":
    main()
