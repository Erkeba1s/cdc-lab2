"""CDC Lab 2: one in-memory node. Run with NODE_ID and PEERS from compose.yml."""
import json
import os
import time
from uuid import uuid4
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


# Part 4. Each key has an independent sequence of local writes.
store = {}
writes = {}


def older_or_equal(first, second):
    for name, count in first.items():
        if count > second.get(name, 0):
            return False
    return True


def merge(key, version):
    keep = []
    for old in store.get(key, []):
        if older_or_equal(version["vc"], old["vc"]):
            return  # Already stored or replaced by a later write.
        if not older_or_equal(old["vc"], version["vc"]):
            keep.append(old)  # Independent writes must both survive.
    keep.append(version)
    store[key] = keep


def put(key, value, context):
    vector = context.copy()
    last_write = writes.get(key, 0)
    writes[key] = max(last_write, vector.get(NODE_ID, 0)) + 1
    vector[NODE_ID] = writes[key]
    version = {"value": value, "vc": vector}
    merge(key, version)
    packet = {"kind": "store", "from": NODE_ID, "key": key, "version": version}
    payload = json.dumps(packet).encode()
    for outbox in outboxes.values():
        outbox.put(payload)


# Part 6. Markers and transfers share the same FIFO channel to each peer.
balance = 1000
snapshots = {}
open_channels = {}


def marker(sid, sender=None):
    if sid not in snapshots:
        in_flight = {}
        for name in PEERS:
            in_flight[name] = []
        snapshots[sid] = {"balance": balance, "done": False, "in_flight": in_flight}
        open_channels[sid] = set(PEERS)
        packet = {"kind": "marker", "from": NODE_ID, "id": sid}
        payload = json.dumps(packet).encode()
        for queue in outboxes.values():
            queue.put(payload)
    elif snapshots[sid]["done"]:
        return  # Ignore a repeated marker after completion.
    # Stop recording transfers from a peer when its marker arrives.
    if sender is not None:
        open_channels[sid].discard(sender)
    if not open_channels[sid]:
        snapshots[sid]["done"] = True
        del open_channels[sid]


transfers_received = set()


def transfer(target, amount):
    global balance
    if target not in PEERS or type(amount) is not int:
        return False
    if amount <= 0 or amount > balance:
        return False

    balance -= amount
    packet = {"kind": "transfer", "from": NODE_ID,
              "id": uuid4().hex, "amount": amount}
    outboxes[target].put(json.dumps(packet).encode())
    return True


def receive_transfer(packet):
    global balance
    if packet["id"] in transfers_received:
        return
    transfers_received.add(packet["id"])
    sender = packet["from"]
    amount = packet["amount"]
    balance += amount

    # Count money arriving after our snapshot but before the sender's marker.
    for sid, channels in open_channels.items():
        if sender in channels:
            snapshots[sid]["in_flight"][sender].append(amount)


def snapshot_result(sid):
    if sid not in snapshots:
        return None
    snapshot = snapshots[sid]
    amounts = {}
    for name, values in snapshot["in_flight"].items():
        amounts[name] = values.copy()
    return {"done": snapshot["done"], "balance": snapshot["balance"], "in_flight": amounts}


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

        if self.path == "/balance":
            with state_lock:
                current = balance
            return self.reply(200, {"balance": current})

        if self.path.startswith("/snapshot/"):
            sid = self.path.split("/")[-1]
            with state_lock:
                result = snapshot_result(sid)
            if result is None:
                return self.reply(404, {"error": "Unknown snapshot"})
            return self.reply(200, result)

        if self.path == "/log":
            with state_lock:
                result = messages.copy()
            return self.reply(200, {"messages": result})

        if self.path.startswith("/kv/"):
            key = self.path[4:]
            with state_lock:
                versions = store.get(key, []).copy()
            return self.reply(200, {"versions": versions})

        self.reply(404, {"error": "not implemented"})

    def do_POST(self):
        data = self.body()

        if self.path == "/say":
            with state_lock:
                say(data["text"])
            return self.reply(200, {"ok": True})

        if self.path == "/transfer":
            with state_lock:
                ok = transfer(data.get("to"), data.get("amount"))
            if not ok:
                return self.reply(400, {"error": "Invalid transfer"})
            return self.reply(200, {"ok": True})

        if self.path == "/snapshot":
            sid = uuid4().hex
            with state_lock:
                marker(sid)
            return self.reply(200, {"id": sid})

        if self.path == "/receive":
            with state_lock:
                if data.get("kind") == "store":
                    merge(data["key"], data["version"])
                elif data.get("kind") == "marker":
                    marker(data["id"], data["from"])
                elif data.get("kind") == "transfer":
                    receive_transfer(data)
                else:
                    receive(data)
            return self.reply(200, {"ok": True})

        self.reply(404, {"error": "not implemented"})

    def do_PUT(self):
        if not self.path.startswith("/kv/"):
            return self.reply(404, {"error": "Not found"})
        key = self.path[4:]
        try:
            data = self.body()
            with state_lock:
                put(key, data["value"], data.get("context", {}))
        except (ValueError, KeyError, TypeError, AttributeError):
            return self.reply(400, {"error": "Invalid request"})
        self.reply(200, {"ok": True})

    def log_message(self, *args):
        pass


def start_workers():
    for name, outbox in outboxes.items():
        Thread(target=deliver, args=(PEERS[name], outbox), daemon=True).start()


if __name__ == "__main__":
    start_workers()
    ThreadingHTTPServer(("0.0.0.0", 8000), Handler).serve_forever()
