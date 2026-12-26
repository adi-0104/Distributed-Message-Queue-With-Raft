"""Raft consensus: leader election, persistence and log replication.

Implements Figure 2 and sections 5.1-5.4 of the extended Raft paper
(Ongaro & Ousterhout, https://raft.github.io/raft.pdf).

Log indexes are 1-based as in the paper: Raft index i is stored at self.log[i - 1],
and index 0 ("before the first entry") has term 0.

Concurrency: self.lock (not re-entrant) guards all Raft state and is never held
during network I/O. RPC arguments are built under the lock, sent without it, and
replies are handled under it again, so two nodes requesting votes from each other
cannot deadlock and one slow peer cannot block the node.
"""
import json
import os
import random
import threading
import time

import requests

FOLLOWER = "Follower"
CANDIDATE = "Candidate"
LEADER = "Leader"

# Randomized election timeout (section 5.2). Kept above the spec's 300ms minimum and
# well under the ~2s the test framework allows for an election, leaving room for split votes.
ELECTION_TIMEOUT_MIN = 0.4
ELECTION_TIMEOUT_MAX = 0.8
HEARTBEAT_INTERVAL = 0.1   # well below ELECTION_TIMEOUT_MIN
RPC_TIMEOUT = 0.2          # a peer that doesn't answer in time counts as no reply
SUBMIT_TIMEOUT = 0.8       # clients give up after 1s, so answer before that


class RaftNode:
    def __init__(self, my_index, addresses, apply_fn):
        self.me = my_index                  # index into addresses
        self.addresses = addresses          # "http://ip:port" of every node, including me
        self.peers = [i for i in range(len(addresses)) if i != my_index]
        self.lock = threading.Lock()

        # Persistent state on all servers (Figure 2)
        self.current_term = 0
        self.voted_for = None               # candidate voted for in current_term
        self.log = []                       # list of {"term": t, "command": {...}}

        # Volatile state on all servers
        self.role = FOLLOWER
        self.leader_id = None               # current leader as far as I know, for client redirects
        self.election_deadline = 0.0        # time.monotonic() deadline of the election timer
        self.granted_votes = 0              # votes received in the current election
        self.commit_index = 0               # highest index known to be committed
        self.last_applied = 0               # highest index applied to the state machine
        self.apply_fn = apply_fn            # state machine: command dict -> reply dict

        # Volatile state on leaders, reinitialized after election (Figure 2)
        self.next_index = {}                # peer -> next log index to send
        self.match_index = {}               # peer -> highest index known replicated there

        # index -> (entry term, apply_fn reply); lets submit() return the client's result.
        self.results = {}
        # Shares self.lock: submit() waits on it, the applier notifies it.
        self.applied_cond = threading.Condition(self.lock)

        self.state_path = f"node_{self.me}_state.json"   # spec 4.4
        self.load_state()                   # before any thread starts or RPC is answered

        self.reset_election_timer()

    def start(self):
        """Start the election timer, heartbeat and applier threads."""
        threading.Thread(target=self._election_timer_loop, daemon=True).start()
        threading.Thread(target=self._heartbeat_loop, daemon=True).start()
        threading.Thread(target=self._applier_loop, daemon=True).start()
        time.sleep(0.1)  # spec 4.6: thread startup is not instant

    # ------------------------------------------------------------------
    # Helpers
    # ------------------------------------------------------------------

    def majority(self):
        """More than half of all nodes, counting myself."""
        return len(self.addresses) // 2 + 1

    def reset_election_timer(self):
        """Pick a new randomized election deadline. Caller holds self.lock."""
        timeout = random.uniform(ELECTION_TIMEOUT_MIN, ELECTION_TIMEOUT_MAX)
        self.election_deadline = time.monotonic() + timeout

    def last_log_index(self):
        """Caller holds self.lock."""
        return len(self.log)

    def last_log_term(self):
        """Caller holds self.lock."""
        return self.log[-1]["term"] if self.log else 0

    def entry_term(self, index):
        """Term of the entry at a 1-based Raft index (0 for index 0). Caller holds self.lock."""
        if index == 0:
            return 0
        return self.log[index - 1]["term"]

    def send_rpc(self, peer, path, payload):
        """POST to a peer; returns the reply dict, or None if it is down or too slow.
        Must not be called while holding self.lock."""
        try:
            r = requests.post(self.addresses[peer] + path, json=payload, timeout=RPC_TIMEOUT)
            return r.json()
        except (requests.RequestException, ValueError):
            return None

    def run_in_background(self, fn, *args):
        """One thread per RPC, so a slow peer doesn't delay the others."""
        threading.Thread(target=fn, args=args, daemon=True).start()

    # ------------------------------------------------------------------
    # Persistence. Figure 2: persistent state is "updated on stable storage
    # before responding to RPCs". save_state() runs on every change to
    # current_term, voted_for or log, before any other node can see it.
    # ------------------------------------------------------------------

    def save_state(self):
        """Caller holds self.lock. Write-then-rename: os.replace is atomic, so a
        crash mid-write leaves the previous file intact."""
        state = {
            "current_term": self.current_term,
            "voted_for": self.voted_for,
            "log": self.log,
        }
        tmp_path = self.state_path + ".tmp"
        with open(tmp_path, "w") as f:
            json.dump(state, f)
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp_path, self.state_path)

    def load_state(self):
        """A missing file means a fresh node: keep the defaults."""
        if not os.path.exists(self.state_path):
            return
        with open(self.state_path) as f:
            state = json.load(f)
        self.current_term = state["current_term"]
        self.voted_for = state["voted_for"]
        self.log = state["log"]

    # ------------------------------------------------------------------
    # Client-facing API (used by node.py; each method takes the lock itself)
    # ------------------------------------------------------------------

    def status(self):
        with self.lock:
            return self.role, self.current_term

    def is_leader(self):
        with self.lock:
            return self.role == LEADER

    def leader_address(self):
        """Leader's address for redirecting clients, or None if unknown (spec 5.2.1)."""
        with self.lock:
            if self.leader_id is None:
                return None
            return self.addresses[self.leader_id]

    def submit(self, command):
        """Append a client command, wait until it is committed and applied, and
        return the state machine's reply (section 5.3). Called without the lock.

        Returns {"success": False} if I'm not the leader, lose leadership or my
        term while waiting, or the entry doesn't commit within SUBMIT_TIMEOUT.
        """
        with self.lock:
            if self.role != LEADER:
                return {"success": False}
            self.log.append({"term": self.current_term, "command": command})
            self.save_state()
            index = self.last_log_index()
            term = self.current_term
            self.advance_commit_index()      # a 1-node cluster has no replies to trigger it

        self.send_heartbeats()               # replicate now rather than on the next heartbeat

        with self.lock:
            self.applied_cond.wait_for(
                lambda: index in self.results or self.role != LEADER or self.current_term != term,
                timeout=SUBMIT_TIMEOUT,
            )
            # A later leader may have overwritten my entry at this index (Figure 8),
            # so only return the result if the applied entry is the one I appended.
            if index in self.results and self.results[index][0] == term:
                return self.results[index][1]
            return {"success": False}

    # ------------------------------------------------------------------
    # Background loops
    # ------------------------------------------------------------------

    def _election_timer_loop(self):
        """Followers and candidates start an election when the timer expires (Figure 2)."""
        while True:
            time.sleep(0.01)
            with self.lock:
                expired = self.role != LEADER and time.monotonic() >= self.election_deadline
            if expired:
                self.start_election()

    def _heartbeat_loop(self):
        """Leaders send AppendEntries every HEARTBEAT_INTERVAL to prevent elections (section 5.2)."""
        while True:
            with self.lock:
                leader = self.role == LEADER
            if leader:
                self.send_heartbeats()
            time.sleep(HEARTBEAT_INTERVAL)

    def _applier_loop(self):
        """Apply committed entries in log order (Figure 2, "All Servers").

        Runs on every node, so all state machines stay identical. After a restart
        last_applied is 0, so the committed log is replayed to rebuild the queues.
        """
        while True:
            time.sleep(0.01)
            with self.lock:
                while self.last_applied < self.commit_index:
                    self.last_applied += 1
                    entry = self.log[self.last_applied - 1]
                    result = self.apply_fn(entry["command"])
                    self.results[self.last_applied] = (entry["term"], result)
                self.applied_cond.notify_all()

    # ------------------------------------------------------------------
    # Leader election (section 5.2)
    #
    # RPC messages are dicts with Figure 2's field names (snake_case):
    #   RequestVote   args:  {"term", "candidate_id", "last_log_index", "last_log_term"}
    #                 reply: {"term", "vote_granted"}
    #   AppendEntries args:  {"term", "leader_id", "prev_log_index", "prev_log_term",
    #                         "entries", "leader_commit"}
    #                 reply: {"term", "success"}
    # ------------------------------------------------------------------

    def become_follower(self, term):
        """Caller holds self.lock. Figure 2, "All Servers": a higher term in any RPC
        means convert to follower. voted_for is cleared only when the term
        increases, so a node never votes twice in one term.
        """
        if term > self.current_term:
            self.current_term = term
            self.voted_for = None
            self.save_state()
        self.role = FOLLOWER

    def become_leader(self):
        """Caller holds self.lock. Section 5.3: next_index starts just past my last entry.
        The heartbeat loop announces leadership within HEARTBEAT_INTERVAL."""
        self.next_index = {p: self.last_log_index() + 1 for p in self.peers}
        self.match_index = {p: 0 for p in self.peers}
        self.role = LEADER
        self.leader_id = self.me

    def start_election(self):
        """Figure 2, "Candidates": new term, vote for self, reset timer, request votes
        in parallel. Called without the lock. A single node's own vote is a majority.
        """
        with self.lock:
            if self.role == LEADER:
                return
            self.current_term += 1
            self.role = CANDIDATE
            self.voted_for = self.me
            self.granted_votes = 1
            self.save_state()                # before any RequestVote carries the new term/vote
            self.reset_election_timer()

            if self.granted_votes >= self.majority():
                self.become_leader()
                return

            args = {
                "term": self.current_term,
                "candidate_id": self.me,
                "last_log_index": self.last_log_index(),
                "last_log_term": self.last_log_term(),
            }

        for peer in self.peers:
            self.run_in_background(self.ask_for_vote, peer, args)

    def ask_for_vote(self, peer, args):
        """Send one RequestVote and count the reply. Runs on its own thread."""
        response = self.send_rpc(peer, "/raft/request_vote", args)
        if response is None:
            return

        with self.lock:
            if response["term"] > self.current_term:
                self.become_follower(response["term"])
                return
            # Ignore late replies from an earlier election.
            if self.role != CANDIDATE or self.current_term != args["term"]:
                return
            if response.get("vote_granted"):
                self.granted_votes += 1
                if self.granted_votes >= self.majority():
                    self.become_leader()

    def handle_request_vote(self, args):
        """RequestVote receiver implementation (Figure 2)."""
        with self.lock:
            if args["term"] < self.current_term:
                return {"term": self.current_term, "vote_granted": False}
            if args["term"] > self.current_term:
                self.become_follower(args["term"])

            def is_up_to_date():
                """Section 5.4.1: compare last log terms, then log lengths."""
                my_last_term = self.last_log_term()
                if args["last_log_term"] > my_last_term:
                    return True
                if args["last_log_term"] == my_last_term:
                    return args["last_log_index"] >= self.last_log_index()
                return False

            if (self.voted_for is None or self.voted_for == args["candidate_id"]) and is_up_to_date():
                self.voted_for = args["candidate_id"]
                self.save_state()
                # Figure 2, "Followers": reset only when granting, so a candidate
                # that can't win doesn't keep postponing other elections.
                self.reset_election_timer()
                return {"term": self.current_term, "vote_granted": True}

            return {"term": self.current_term, "vote_granted": False}

    # ------------------------------------------------------------------
    # Log replication (sections 5.3, 5.4)
    # ------------------------------------------------------------------

    def send_heartbeats(self):
        """Send each peer the entries from its next_index onward (an empty list
        is a heartbeat). Called without the lock."""
        with self.lock:
            if self.role != LEADER:
                return
            all_args = {}
            for peer in self.peers:
                prev_log_index = self.next_index[peer] - 1
                all_args[peer] = {
                    "term": self.current_term,
                    "leader_id": self.me,
                    "prev_log_index": prev_log_index,
                    "prev_log_term": self.entry_term(prev_log_index),
                    "entries": self.log[prev_log_index:],   # copy: sent after the lock is released
                    "leader_commit": self.commit_index,
                }

        for peer, args in all_args.items():
            self.run_in_background(self.send_heartbeat, peer, args)

    def send_heartbeat(self, peer, args):
        """Send one AppendEntries and update next_index/match_index (Figure 2, "Leaders").
        Runs on its own thread."""
        response = self.send_rpc(peer, "/raft/append_entries", args)
        if response is None:
            return
        with self.lock:
            if response["term"] > self.current_term:
                self.become_follower(response["term"])
                return
            # Ignore replies to RPCs sent in an earlier term.
            if self.role != LEADER or self.current_term != args["term"]:
                return
            if response["success"]:
                # Based on what was sent: my log may have grown while the RPC was in flight.
                match = args["prev_log_index"] + len(args["entries"])
                if match > self.match_index[peer]:   # replies can arrive out of order
                    self.match_index[peer] = match
                    self.next_index[peer] = match + 1
                    self.advance_commit_index()
            else:
                # Consistency check failed: back up and retry (section 5.3).
                self.next_index[peer] = max(1, self.next_index[peer] - 1)

    def handle_append_entries(self, args):
        """AppendEntries receiver implementation (Figure 2, steps 1-5)."""
        with self.lock:
            if args["term"] < self.current_term:
                return {"term": self.current_term, "success": False}
            # A current leader: a candidate in the same term steps down (section 5.2).
            self.become_follower(args["term"])
            self.leader_id = args["leader_id"]
            self.reset_election_timer()

            # Step 2: log must contain an entry at prev_log_index with prev_log_term.
            prev_idx = args["prev_log_index"]
            if prev_idx > self.last_log_index() or args["prev_log_term"] != self.entry_term(prev_idx):
                return {"term": self.current_term, "success": False}

            # Steps 3-4: truncate only on a term conflict, so a delayed older
            # AppendEntries can't erase entries I already acknowledged.
            entries = args["entries"]
            log_changed = False
            for k, entry in enumerate(entries):
                index = prev_idx + 1 + k
                if index <= self.last_log_index():
                    if self.entry_term(index) != entry["term"]:
                        self.log[index - 1:] = entries[k:]
                        log_changed = True
                        break
                else:
                    self.log.append(entry)
                    log_changed = True

            if log_changed:
                self.save_state()

            # Step 5: index of last new entry, i.e. the last one this RPC verified.
            if args["leader_commit"] > self.commit_index:
                self.commit_index = min(args["leader_commit"], prev_idx + len(entries))

            return {"term": self.current_term, "success": True}

    def advance_commit_index(self):
        """Caller holds self.lock. Figure 2, "Leaders": commit the highest N stored on
        a majority with log[N].term == current_term. Older-term entries are only
        committed indirectly (section 5.4.2, Figure 8).
        """
        for n in range(self.last_log_index(), self.commit_index, -1):
            if self.entry_term(n) != self.current_term:
                continue
            count = 1 + sum(1 for p in self.peers if self.match_index[p] >= n)  # 1 = me
            if count >= self.majority():
                self.commit_index = n
                return
