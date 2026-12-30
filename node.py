import json
import os
import time
from http.client import HTTPConnection, HTTPException
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from threading import Lock, Thread
from queue import SimpleQueue

NODE_ID = os.environ["NODE_ID"]
PEERS = os.environ["PEERS"].split(",")

clock = 0
vc = {NODE_ID: 0}
messages = []
received = set()
state_lock = Lock()

outboxes = {}

for peer in PEERS:
    if peer:
        outboxes[peer] = SimpleQueue()


# Send messages to other nodes
def deliver(peer, outbox):
    while True:
        payload = outbox.get()

        while True:
            connection = HTTPConnection(peer, timeout=1)

            try:
                connection.request(
                    "POST", "/receive", payload,
                    {"Content-Type": "application/json"}
                )

                response = connection.getresponse()

                if response.status == 200:
                    break

            except (OSError, HTTPException):
                pass

            finally:
                connection.close()

            time.sleep(0.25)


for peer, outbox in outboxes.items():
    Thread(target=deliver, args=(peer, outbox), daemon=True).start()


class Handler(BaseHTTPRequestHandler):

    def reply(self, status, body):
        data = json.dumps(body).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def body(self):
        size = int(self.headers.get("Content-Length", 0))
        return json.loads(self.rfile.read(size) or "{}")

    def do_GET(self):
        if self.path == "/health":
            return self.reply(200, {"node": NODE_ID})

        if self.path == "/log":
            with state_lock:
                result = messages.copy()

            return self.reply(200, {"messages": result})

        self.reply(404, {"error": "not implemented"})

    def do_POST(self):
        global clock

        if self.path == "/say":
            data = self.body()

            with state_lock:
                # Lamport clock
                clock += 1

                # Vector clock
                vc[NODE_ID] += 1

                message = {
                    "text": data["text"],
                    "from": NODE_ID,
                    "lamport": clock,
                    "vc": vc.copy()
                }

                messages.append(message)
                received.add((NODE_ID, clock))

                payload = json.dumps(message).encode()

                for outbox in outboxes.values():
                    outbox.put(payload)

            return self.reply(200, {"ok": True})

        if self.path == "/receive":
            message = self.body()
            message_id = (message["from"], message["lamport"])

            with state_lock:
                if message_id not in received:
                    received.add(message_id)

                    # Update Lamport clock
                    clock = max(clock, message["lamport"]) + 1

                    # Update vector clock
                    for node, count in message["vc"].items():
                        vc[node] = max(vc.get(node, 0), count)

                    vc[NODE_ID] += 1

                    messages.append(message)

            return self.reply(200, {"ok": True})

        self.reply(404, {"error": "not implemented"})

    def do_PUT(self):
        self.reply(404, {"error": "not implemented"})

    def log_message(self, *args):
        pass


ThreadingHTTPServer(("0.0.0.0", 8000), Handler).serve_forever()