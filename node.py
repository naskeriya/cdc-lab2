import json
import os
import threading
import time
import queue
import uuid
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

NODE_ID = os.environ["NODE_ID"]
PEERS = os.environ["PEERS"].split(",")

lamport = 0
vc = {NODE_ID: 0}
seen = {}
pending = {}
store = {}
write_counters = {}
balance = 1000
snapshots = {}
received_transfers = set()
peer_addresses = {
    peer.split(":")[0]: peer
    for peer in PEERS
}
messages = []
received = set()
lock = threading.Lock()

outboxes = {peer: queue.Queue() for peer in PEERS}


def send_worker(peer):
    while True:
        message = outboxes[peer].get()

        while True:
            try:
                request = urllib.request.Request(
                    "http://" + peer + "/receive",
                    data=json.dumps(message).encode(),
                    headers={"Content-Type": "application/json"},
                    method="POST"
                )

                with urllib.request.urlopen(request, timeout=1) as response:
                    response.read()

                break

            except Exception:
                time.sleep(0.2)

        outboxes[peer].task_done()

def deliver_pending():
    global lamport

    while True:
        delivered = False

        for message_id, message in list(pending.items()):
            ready = all(
                seen.get(node, 0) >= count
                for node, count in message["seen"].items()
            )

            if ready:
                lamport = max(lamport, message["lamport"]) + 1

                for node, counter in message["vc"].items():
                    vc[node] = max(vc.get(node, 0), counter)

                vc[NODE_ID] += 1
                messages.append(message)
                received.add(message_id)

                sender = message["from"]
                seen[sender] = seen.get(sender, 0) + 1

                del pending[message_id]
                delivered = True

        if not delivered:
            break

def before_or_equal(a, b):
    return all(
        count <= b.get(node, 0)
        for node, count in a.items()
    )


def merge_version(key, version):
    versions = store.get(key, [])

    for old in versions:
        if before_or_equal(version["vc"], old["vc"]):
            return

    store[key] = [
        old for old in versions
        if not before_or_equal(old["vc"], version["vc"])
    ]

    store[key].append(version)

def start_snapshot(sid):
    snapshots[sid] = {
        "balance": balance,
        "in_flight": {
            node: [] for node in peer_addresses
        },
        "waiting": set(peer_addresses)
    }

    marker = {
        "kind": "marker",
        "id": sid,
        "from": NODE_ID
    }

    for peer in PEERS:
        outboxes[peer].put(marker)

class Handler(BaseHTTPRequestHandler):

    def reply(self, status, body):
        data = json.dumps(body).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def body(self):
        length = int(self.headers.get("Content-Length", 0))
        return json.loads(self.rfile.read(length) or "{}")

    def do_GET(self):
        if self.path == "/health":
            return self.reply(200, {"node": NODE_ID})

        if self.path == "/log":
            with lock:
                result = list(messages)
            return self.reply(200, {"messages": result})

        if self.path.startswith("/kv/"):
            key = self.path[4:]

            with lock:
                versions = list(store.get(key, []))

            return self.reply(200, {"versions": versions})

        if self.path == "/balance":
            with lock:
                result = balance

            return self.reply(200, {
                "balance": result
            })

        if self.path.startswith("/snapshot/"):
            sid = self.path[10:]

            with lock:
                snap = snapshots.get(sid)

                if snap is None:
                    return self.reply(404, {
                        "error": "not found"
                    })

                result = {
                    "done": not snap["waiting"],
                    "balance": snap["balance"],
                    "in_flight": {
                        node: amounts.copy()
                        for node, amounts
                        in snap["in_flight"].items()
                    }
                }

            return self.reply(200, result)

        self.reply(404, {"error": "not found"})

    def do_POST(self):
        global lamport, balance

        if self.path == "/transfer":
            body = self.body()
            amount = body["amount"]
            target = body["to"]

            with lock:
                balance -= amount

                message = {
                    "kind": "transfer",
                    "id": uuid.uuid4().hex,
                    "from": NODE_ID,
                    "amount": amount
                }

                outboxes[peer_addresses[target]].put(
                    message
                )

            return self.reply(200, {"ok": True})

        if self.path == "/snapshot":
            sid = uuid.uuid4().hex

            with lock:
                start_snapshot(sid)

            return self.reply(200, {"id": sid})

        if self.path == "/say":
            body = self.body()

            with lock:
                lamport += 1
                vc[NODE_ID] += 1

                message = {
                    "text": body["text"],
                    "from": NODE_ID,
                    "lamport": lamport,
                    "vc": vc.copy(),
                    "seen": seen.copy()
                }

                messages.append(message)
                received.add((NODE_ID, lamport))
                seen[NODE_ID] = seen.get(NODE_ID, 0) + 1
                deliver_pending()
                for peer in PEERS:
                    outboxes[peer].put(message)

            return self.reply(200, {"ok": True})

        if self.path == "/receive":
            message = self.body()

            if message.get("kind") == "transfer":
                with lock:
                    mid = message["id"]

                    if mid not in received_transfers:
                        sender = message["from"]
                        amount = message["amount"]

                        for snap in snapshots.values():
                            if sender in snap["waiting"]:
                                snap["in_flight"][sender].append(
                                    amount
                                )

                        balance += amount
                        received_transfers.add(mid)

                return self.reply(200, {"ok": True})

            if message.get("kind") == "marker":
                with lock:
                    sid = message["id"]
                    sender = message["from"]

                    if sid not in snapshots:
                        start_snapshot(sid)

                    snapshots[sid]["waiting"].discard(
                        sender
                    )

                return self.reply(200, {"ok": True})

            if message.get("kind") == "kv":
                with lock:
                    merge_version(
                        message["key"],
                        message["version"]
                    )

                return self.reply(200, {"ok": True})

            message_id = (message["from"], message["lamport"])

            with lock:
                if message_id not in received:
                    pending[message_id] = message
                    deliver_pending()

            return self.reply(200, {"ok": True})
        self.reply(404, {"error": "not found"})

    def do_PUT(self):
        if self.path.startswith("/kv/"):
            key = self.path[4:]
            body = self.body()

            with lock:
                context = body.get("context", {}).copy()

                counter = max(
                    write_counters.get(key, 0),
                    context.get(NODE_ID, 0)
                ) + 1

                write_counters[key] = counter
                context[NODE_ID] = counter

                version = {
                    "value": body["value"],
                    "vc": context
                }

                merge_version(key, version)

                message = {
                    "kind": "kv",
                    "key": key,
                    "version": version
                }

                for peer in PEERS:
                    outboxes[peer].put(message)

            return self.reply(200, {"ok": True})

        self.reply(404, {"error": "not found"})

    def log_message(self, *args):
        pass


for peer in PEERS:
    threading.Thread(
        target=send_worker,
        args=(peer,),
        daemon=True
    ).start()

ThreadingHTTPServer(("0.0.0.0", 8000), Handler).serve_forever()