import json
import os
import threading
import time
import queue
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

NODE_ID = os.environ["NODE_ID"]
PEERS = os.environ["PEERS"].split(",")

lamport = 0
vc = {NODE_ID: 0}
seen = {}
pending = {}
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

        self.reply(404, {"error": "not found"})

    def do_POST(self):
        global lamport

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
            message_id = (message["from"], message["lamport"])

            with lock:
                if message_id not in received:
                    pending[message_id] = message
                    deliver_pending()

            return self.reply(200, {"ok": True})
        self.reply(404, {"error": "not found"})

    def do_PUT(self):
        self.reply(404, {"error": "not implemented"})

    def log_message(self, *args):
        pass


for peer in PEERS:
    threading.Thread(
        target=send_worker,
        args=(peer,),
        daemon=True
    ).start()

ThreadingHTTPServer(("0.0.0.0", 8000), Handler).serve_forever()