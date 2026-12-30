"""One node of the cluster: chat with logical clocks, a replicated store and Chandy-Lamport snapshots."""
import json
import os
import threading
import time
import urllib.request
import uuid
from collections import deque
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

NODE_ID = os.environ["NODE_ID"]                                    # e.g. "node-a"
PEERS = {p.split(":")[0]: p for p in os.environ["PEERS"].split(",")}  # {"node-b": "node-b:8000", ...}
NODES = [NODE_ID, *PEERS]

lock = threading.Lock()                     # guards ALL state below; never held during network I/O

# chat
lamport = 0
vc = {n: 0 for n in NODES}
log = []                                    # delivered messages, in delivery order
delivered = {n: 0 for n in NODES}           # how many messages from each node are in the log
waiting = []                                # arrived, but something they depend on is missing
# store
store = {}                                  # key -> list of concurrent versions {"value", "vc"}
writes = {}                                 # key -> highest own counter ever used for that key
# bank
balance = 1000
snapshots = {}                              # id -> {"balance", "in_flight", "recording"}


# ---------- channels: reliable, FIFO, exactly once ----------
class Channel:
    """Everything going to one peer. One thread sends from the head of the queue and removes
    a message only after the peer confirmed it, so the order is kept and nothing is lost."""

    def __init__(self, address):
        self.url = f"http://{address}/internal"
        self.queue = deque()
        self.next_seq = 1
        self.ready = threading.Condition(lock)
        threading.Thread(target=self.run, daemon=True).start()

    def send(self, message):                # caller holds the lock
        self.queue.append({**message, "seq": self.next_seq})
        self.next_seq += 1
        self.ready.notify()

    def run(self):
        while True:
            with lock:
                while not self.queue:
                    self.ready.wait()
                batch = list(self.queue)[:100]
            data = json.dumps({"from": NODE_ID, "messages": batch}).encode()
            request = urllib.request.Request(self.url, data, {"Content-Type": "application/json"})
            try:
                with urllib.request.urlopen(request, timeout=1) as response:
                    response.read()
            except OSError:                 # cut off or not started yet: send the same batch again
                time.sleep(0.2)
                continue
            with lock:
                for _ in batch:
                    self.queue.popleft()


channels = {}                               # filled in at startup
last_seq = {p: 0 for p in PEERS}            # last message processed from each peer


def broadcast(message):                     # caller holds the lock
    for channel in channels.values():
        channel.send(message)


def receive(sender, message):               # caller holds the lock
    if message["seq"] != last_seq[sender] + 1:
        return                              # a repeat of something already processed
    last_seq[sender] = message["seq"]
    HANDLERS[message["type"]](sender, message)


# ---------- Parts 1-3: chat ----------
def say(text):
    global lamport
    with lock:
        lamport += 1
        vc[NODE_ID] += 1
        entry = {"text": text, "from": NODE_ID, "lamport": lamport, "vc": dict(vc)}
        message = {"type": "chat", "entry": entry, "seen": dict(delivered)}  # before counting this one
        log.append(entry)
        delivered[NODE_ID] += 1
        broadcast(message)


def on_chat(sender, message):
    waiting.append(message)
    deliver_waiting()


def deliver_waiting():
    """Show every waiting message whose dependencies are all in the log. Showing one may unblock others."""
    global lamport
    while True:
        for message in waiting:
            if all(delivered[n] >= count for n, count in message["seen"].items()):
                break
        else:
            return
        waiting.remove(message)
        entry = message["entry"]
        lamport = max(lamport, entry["lamport"]) + 1
        for n, count in entry["vc"].items():
            vc[n] = max(vc[n], count)
        vc[NODE_ID] += 1
        log.append(entry)
        delivered[entry["from"]] += 1


# ---------- Part 4: replicated store ----------
def covers(x, y):
    """True if clock x is equal to or after clock y."""
    return all(x.get(n, 0) >= count for n, count in y.items())


def add_version(key, new):                  # caller holds the lock
    versions = store.get(key, [])
    if any(covers(v["vc"], new["vc"]) for v in versions):
        return                              # we already have this one or a newer one
    store[key] = [v for v in versions if not covers(new["vc"], v["vc"])] + [new]


def put(key, value, context):
    with lock:
        clock = dict(context)
        writes[key] = max(writes.get(key, 0), clock.get(NODE_ID, 0)) + 1
        clock[NODE_ID] = writes[key]
        version = {"value": value, "vc": clock}
        add_version(key, version)
        broadcast({"type": "kv", "key": key, "version": version})


def on_kv(sender, message):
    add_version(message["key"], message["version"])


# ---------- Part 6: bank and Chandy-Lamport snapshot ----------
def transfer(to, amount):
    global balance
    with lock:
        if to not in PEERS or type(amount) is not int or not 0 < amount <= balance:
            return False
        balance -= amount
        channels[to].send({"type": "money", "amount": amount})
        return True


def on_money(sender, message):
    global balance
    balance += message["amount"]
    for snapshot in snapshots.values():
        if sender in snapshot["recording"]:     # sent before the sender's snapshot, arrived after ours
            snapshot["in_flight"][sender].append(message["amount"])


def start_snapshot(sid):                    # caller holds the lock
    """Record own state and send markers, with no other event in between."""
    snapshots[sid] = {"balance": balance, "in_flight": {p: [] for p in PEERS}, "recording": set(PEERS)}
    broadcast({"type": "marker", "id": sid})


def on_marker(sender, message):
    sid = message["id"]
    if sid not in snapshots:
        start_snapshot(sid)
    snapshots[sid]["recording"].discard(sender)  # nothing more on this channel belongs to the snapshot


HANDLERS = {"chat": on_chat, "kv": on_kv, "money": on_money, "marker": on_marker}


# ---------- HTTP ----------
class Handler(BaseHTTPRequestHandler):
    def reply(self, status, body):
        data = json.dumps(body).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def body(self):
        return json.loads(self.rfile.read(int(self.headers.get("Content-Length", 0))) or "{}")

    def do_GET(self):
        with lock:                          # build the answer under the lock, write it outside
            status, answer = self.read_state()
            answer = json.loads(json.dumps(answer))
        self.reply(status, answer)

    def read_state(self):
        if self.path == "/health":
            return 200, {"node": NODE_ID}
        if self.path == "/log":
            return 200, {"messages": log}
        if self.path.startswith("/kv/"):
            return 200, {"versions": store.get(self.path[4:], [])}
        if self.path == "/balance":
            return 200, {"balance": balance}
        if self.path.startswith("/snapshot/"):
            s = snapshots.get(self.path[10:])
            if s:
                return 200, {"done": not s["recording"], "balance": s["balance"], "in_flight": s["in_flight"]}
        return 404, {"error": "not found"}

    def do_POST(self):
        body = self.body()
        if self.path == "/say":
            say(body["text"])
        elif self.path == "/transfer":
            if not transfer(body["to"], body["amount"]):
                return self.reply(400, {"error": "bad target or amount"})
        elif self.path == "/snapshot":
            sid = uuid.uuid4().hex
            with lock:
                start_snapshot(sid)
            return self.reply(200, {"id": sid})
        elif self.path == "/internal":
            with lock:
                for message in body["messages"]:
                    receive(body["from"], message)
        else:
            return self.reply(404, {"error": "not found"})
        self.reply(200, {"ok": True})

    def do_PUT(self):
        if not self.path.startswith("/kv/"):
            return self.reply(404, {"error": "not found"})
        body = self.body()
        put(self.path[4:], body["value"], body.get("context", {}))
        self.reply(200, {"ok": True})

    def log_message(self, *args):
        pass


class Server(ThreadingHTTPServer):
    request_queue_size = 64


server = Server(("0.0.0.0", 8000), Handler)
channels.update({name: Channel(address) for name, address in PEERS.items()})
server.serve_forever()
