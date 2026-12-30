"""CDC Lab 2: one in-memory node. Run with NODE_ID and PEERS from compose.yml."""
import json
import os
import time
from http.client import HTTPConnection, HTTPException
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from queue import SimpleQueue
from threading import Lock, Thread


NODE_ID = os.environ["NODE_ID"]
PEERS = {}
outboxes = {}
for address in os.environ["PEERS"].split(","):
    if address:
        name = address.split(":")[0]
        PEERS[name] = address
        outboxes[name] = SimpleQueue()

state_lock = Lock()
received = set()


# One FIFO worker per peer. A broken link never blocks the other links.
def deliver(peer, outbox):
    while True:
        payload = outbox.get()
        while True:
            connection = HTTPConnection(peer, timeout=1)
            try:
                connection.request("POST", "/receive", payload,
                                   {"Content-Type": "application/json"})
                response = connection.getresponse()
                response.read()
                if response.status == 200:
                    break
            except (OSError, HTTPException):
                pass
            finally:
                connection.close()
            time.sleep(0.2)


# Parts 1-3. The vector counts events. 'seen' counts visible messages only.
clock = 0
vc = {NODE_ID: 0}
seen = {NODE_ID: 0}
for name in PEERS:
    vc[name] = 0
    seen[name] = 0

messages = []
pending = []


def say(text):
    global clock
    clock += 1
    vc[NODE_ID] += 1
    message = {
        "text": text,
        "from": NODE_ID,
        "lamport": clock,
        "vc": vc.copy()
    }
    # Save the counts before adding this message to our log.
    message["seen"] = seen.copy()
    payload = json.dumps(message).encode()
    for outbox in outboxes.values():
        outbox.put(payload)
    messages.append(message)
    seen[NODE_ID] += 1
    show_ready()


def can_show(required):
    for name, count in required.items():
        if seen[name] < count:
            return False
    return True


def show_message(message):
    global clock
    clock = max(clock, message["lamport"]) + 1
    for name, count in message["vc"].items():
        vc[name] = max(vc[name], count)
    vc[NODE_ID] += 1
    messages.append(message)
    seen[message["from"]] += 1


def show_ready():
    # A question arriving late can unlock an earlier pending answer.
    changed = True
    while changed:
        changed = False
        for item in pending.copy():
            if can_show(item["seen"]):
                show_message(item)
                pending.remove(item)
                changed = True


def receive(message):
    message_id = (message["from"], message["lamport"])
    if message_id in received:
        return

    # A retry must not put the same message into pending twice.
    received.add(message_id)
    pending.append(message)
    show_ready()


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
        data = self.body()

        if self.path == "/say":
            with state_lock:
                say(data["text"])
            return self.reply(200, {"ok": True})

        if self.path == "/receive":
            with state_lock:
                receive(data)
            return self.reply(200, {"ok": True})

        self.reply(404, {"error": "not implemented"})

    def do_PUT(self):
        self.reply(404, {"error": "not implemented"})

    def log_message(self, *args):
        pass


def start_workers():
    for name, outbox in outboxes.items():
        Thread(target=deliver, args=(PEERS[name], outbox), daemon=True).start()


if __name__ == "__main__":
    start_workers()
    ThreadingHTTPServer(("0.0.0.0", 8000), Handler).serve_forever()
