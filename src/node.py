"""RRMQ node entry point.

Usage:  python3 src/node.py path_to_config index
"""
import json
import logging
import sys

from flask import Flask, jsonify, request

from message_queue import MessageQueue
from raft import RaftNode

app = Flask(__name__)
mq = MessageQueue()
raft = None  # the RaftNode, created in __main__ once we know our index


def load_addresses(config_path):
    """Return "http://ip:port" for every node in the config (spec 5.1)."""
    with open(config_path) as f:
        config = json.load(f)
    addresses = []
    for entry in config["addresses"]:
        ip = entry["ip"]
        if not ip.startswith("http"):
            ip = "http://" + ip
        addresses.append(ip + ":" + str(entry["port"]))
    return addresses


def run_command(command):
    """Every state change, including a pop, goes through the Raft log (spec 4.3)."""
    return raft.submit(command)


def reply(body, fail_code=404):
    return jsonify(body), (200 if body["success"] else fail_code)


def not_leader_reply():
    """Spec 5.2.1: non-leaders refuse Topic/Message requests and name the leader.
    Returns None if I am the leader."""
    if raft.is_leader():
        return None
    return jsonify({"success": False, "leader": raft.leader_address()}), 503


# ---------------- Client API (spec 5.2) ----------------

@app.route("/topic", methods=["PUT"])
def create_topic():
    redirect = not_leader_reply()
    if redirect:
        return redirect
    data = request.get_json(silent=True) or {}
    if not isinstance(data.get("topic"), str):
        return jsonify({"success": False}), 400
    return reply(run_command({"op": "create_topic", "topic": data["topic"]}), fail_code=400)


@app.route("/topic", methods=["GET"])
def get_topics():
    # Read-only, so served from local state without a log entry (spec 4.5).
    redirect = not_leader_reply()
    if redirect:
        return redirect
    return jsonify(mq.list_topics()), 200


@app.route("/message", methods=["PUT"])
def put_message():
    redirect = not_leader_reply()
    if redirect:
        return redirect
    data = request.get_json(silent=True) or {}
    if not isinstance(data.get("topic"), str) or not isinstance(data.get("message"), str):
        return jsonify({"success": False}), 400
    return reply(run_command({"op": "put", "topic": data["topic"], "message": data["message"]}))


@app.route("/message/<topic>", methods=["GET"])
def get_message(topic):
    redirect = not_leader_reply()
    if redirect:
        return redirect
    return reply(run_command({"op": "pop", "topic": topic}))


@app.route("/status", methods=["GET"])
def status():
    # Answered by every node, not only the leader (spec 5.2.4).
    role, term = raft.status()
    return jsonify({"role": role, "term": term}), 200


# ---------------- Raft RPCs between nodes ----------------

@app.route("/raft/request_vote", methods=["POST"])
def request_vote():
    return jsonify(raft.handle_request_vote(request.get_json())), 200


@app.route("/raft/append_entries", methods=["POST"])
def append_entries():
    return jsonify(raft.handle_append_entries(request.get_json())), 200


if __name__ == "__main__":
    config_path, my_index = sys.argv[1], int(sys.argv[2])
    addresses = load_addresses(config_path)
    port = int(addresses[my_index].rsplit(":", 1)[1])

    raft = RaftNode(my_index, addresses, mq.apply)
    raft.start()

    logging.getLogger("werkzeug").setLevel(logging.ERROR)  # hide per-request logs
    # threaded=True: Raft RPCs and client requests must be served concurrently.
    # use_reloader=False: the reloader would start a second node process (spec 4.6).
    app.run(host="127.0.0.1", port=port, debug=False, threaded=True, use_reloader=False)
