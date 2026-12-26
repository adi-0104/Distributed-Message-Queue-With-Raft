"""CP3: a restarted node must remember its term and its vote (spec 4.4)."""
import json

import requests

from test_utils import Swarm

PROGRAM_FILE_PATH = "src/node.py"
BIG_TERM = 100  # far above anything the lone node reaches on its own


def request_vote(node, term, candidate_id):
    args = {"term": term, "candidate_id": candidate_id,
            "last_log_index": 0, "last_log_term": 0}
    return requests.post(node.address + "/raft/request_vote", json=args, timeout=1).json()


def test_restarted_voter_does_not_vote_twice():
    # 3-node config but only node 0 runs, so nobody else can change its state.
    # Nodes 1 and 2 never start: we act as the candidates, sending RPCs by hand.
    swarm = Swarm(PROGRAM_FILE_PATH, 3)
    node = swarm[0]
    node.start()
    try:
        # Node 1 asks for a vote in term 100. A fresh node grants it.
        reply = request_vote(node, BIG_TERM, candidate_id=1)
        assert reply["vote_granted"] is True

        # The vote must be on disk the moment the reply comes back.
        with open("node_0_state.json") as f:
            state = json.load(f)
        assert state["current_term"] >= BIG_TERM
        assert state["voted_for"] is not None

        # Crash and restart right away.
        node.restart()

        # The term survives the restart.
        assert node.get_status().json()["term"] >= BIG_TERM

        # Node 2 asks for a vote in the SAME term. Node 0 already voted for
        # node 1 in term 100, so it must say no (otherwise two leaders in term 100).
        reply = request_vote(node, BIG_TERM, candidate_id=2)
        assert reply["vote_granted"] is False
    finally:
        node.clean()

