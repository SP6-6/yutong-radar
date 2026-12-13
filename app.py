
from flask import Flask, jsonify
from flask_cors import CORS
import zmq
import gzip
import threading
import time
import xml.etree.ElementTree as ET

app = Flask(__name__)
CORS(app)

buses = {}
lock = threading.Lock()
status = {"messages": 0, "last_message": None,
          "error": None}

def listen():
    context = zmq.Context.instance()
    socket = context.socket(zmq.SUB)
    socket.connect(
        "tcp://pubsub.besteffort.ndovloket.nl:7658"
    )
    socket.setsockopt_string(
        zmq.SUBSCRIBE, "/ARR/KV6"
    )

    while True:
        try:
            parts = socket.recv_multipart()
            data = parts[-1]

            if data.startswith(b"\x1f\x8b"):
                data = gzip.decompress(data)

            root = ET.fromstring(data)

            with lock:
                status["messages"] += 1
                status["last_message"] = time.time()
                status["error"] = None

                for element in root.iter():
                    fields = {
                        c.tag.split("}")[-1]: c.text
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
                        bus["updated"] = time.time()

        except Exception as e:
            with lock:
                status["error"] = str(e)
            time.sleep(1)

@app.route("/")
def home():
    return jsonify({
        "name": "Yutong Radar Limburg",
        "running": True
    })

@app.route("/api/buses")
def get_buses():
    with lock:
        active = [
            b.copy() for b in buses.values()
            if time.time() - b["updated"] < 300
        ]
        return jsonify(active)

@app.route("/api/status")
def get_status():
    with lock:
        return jsonify(status.copy())

threading.Thread(
    target=listen, daemon=True
).start()
