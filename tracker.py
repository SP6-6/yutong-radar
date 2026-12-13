
import zmq
import gzip
import json
import time
import xml.etree.ElementTree as ET
from datetime import datetime, timezone

context = zmq.Context()
socket = context.socket(zmq.SUB)
socket.setsockopt(zmq.LINGER, 0)
socket.setsockopt_string(zmq.SUBSCRIBE, "/ARR/KV6")
socket.connect(
    "tcp://pubsub.besteffort.ndovloket.nl:7658"
)

buses = {}
messages = 0
errors = 0
end = time.monotonic() + 120

print("Luisteren naar Arriva...", flush=True)

while time.monotonic() < end:
    if not socket.poll(1000):
        continue

    try:
        data = socket.recv_multipart()[-1]

        if data.startswith(b"\x1f\x8b"):
            data = gzip.decompress(data)

        root = ET.fromstring(data)
        messages += 1

        for element in root.iter():
            fields = {
                c.tag.split("}")[-1].lower(): c.text
                for c in element
            }

            number = fields.get("vehiclenumber")

            if not number or not number.isdigit():
                continue

            number = int(number)

            if 4421 <= number <= 4468:
                bus = buses.setdefault(number, {})
                bus.update({
                    k: v for k, v in fields.items()
                    if v is not None
                })
                bus["vehicle"] = number
                bus["updated"] = datetime.now(
                    timezone.utc
                ).isoformat()

                print(
                    "Yutong gevonden:", number,
                    fields.get("lineplanningnumber"),
                    flush=True
                )

    except Exception as error:
        errors += 1
        print(str(error), flush=True)

result = {
    "updated": datetime.now(timezone.utc).isoformat(),
    "messages": messages,
    "errors": errors,
    "connected": messages > 0,
    "count": len(buses),
    "buses": list(buses.values())
}

with open("buses.json", "w") as file:
    json.dump(result, file, indent=2)

socket.close()
context.term()

print("Ontvangen berichten:", messages)
print("Gevonden Yutongs:", len(buses))
