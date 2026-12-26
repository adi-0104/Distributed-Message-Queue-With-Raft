# RRMQ Technical Report

RRMQ is a message queue replicated with Raft. Each node is one Python process
(`src/node.py`). It runs a Flask server that handles both the client REST API and
the Raft RPCs between nodes. Code layout:

- `src/node.py`: Flask routes, config loading, and redirecting clients away from non-leaders.
- `src/message_queue.py`: the state machine (topics and FIFO queues).
- `src/raft.py`: `RaftNode` (election, persistence, log replication, commit, apply).

## Part 1: Message Queue

### Implementation and design decisions
- `MessageQueue.queues` is a dict that maps a topic name to a list of messages,
  oldest first. Python dicts keep insertion order, so `GET /topic` returns the
  topics in the order they were created.
- All writes go through one method, `apply(command)`. A command is a plain dict:
  `{"op": "create_topic"|"put"|"pop", "topic": ..., "message": ...}`. `apply`
  returns the JSON body the client should get. It is deterministic (same state
  and same command give the same result), and Raft depends on that because every
  node applies the same commands in the same order.
- `GET /message` pops a message, so it changes state. That makes it a log entry
  just like `PUT /message` and `PUT /topic` (spec 4.3). Only `GET /topic` is a
  read, and the leader answers it from its local queues.
- HTTP codes: 200 on success, 400 for a bad body or a duplicate topic, 404 for an
  unknown topic or an empty queue, and 503 plus `{"success": false, "leader": addr|null}`
  from a node that is not the leader.
- Every request goes through `raft.submit`, including on a single node. So there
  is one code path, and the single-node tests cover the same code the cluster uses.

### Shortcomings
- Messages are stored in plain Python lists. `pop(0)` costs O(n), which is fine at
  test sizes but slow for long queues (`collections.deque` would fix this).
- Topics can't be deleted, and nothing limits the size of a queue.

## Part 2: Leader Election

### Implementation and design decisions
I followed Figure 2 and section 5.2 of the Raft paper.
- **Threads.** `RaftNode.start()` launches three daemon threads:
  - an election timer that checks every 10 ms,
  - a heartbeat loop that runs every 100 ms when this node is the leader,
  - an applier loop (Part 3).

  Every RPC is sent on its own short-lived thread (`run_in_background`), so one
  slow or dead peer can't hold up the others.
- **Locking.** One `threading.Lock` guards all Raft state. The rule is: never hold
  the lock during network I/O. I copy the RPC arguments while holding the lock,
  release it, send, then take the lock again to handle the reply. Otherwise two
  nodes asking each other for votes at the same time could deadlock.
- **Timeouts.** The election timeout is random in [0.4, 0.8] s. The spec says not
  to go below 300 ms, and the test framework expects a leader within about 2 s,
  so this range leaves room for a few split votes. The heartbeat interval is
  0.1 s and the RPC timeout is 0.2 s. A peer that doesn't answer in time counts
  as no reply.
- **Starting an election** (`start_election`):
  1. Increment the term, become Candidate, vote for myself, and save to disk.
  2. Reset the timer.
  3. Send RequestVote to every peer in parallel.

  On a single-node cluster my own vote is already a majority, so the node becomes
  leader right away.
- **Counting votes** (`ask_for_vote`): a reply with a higher term turns the node
  into a follower. A vote counts only if the node is still a Candidate in the
  same term it asked in, so late replies from an old election are dropped. The
  node becomes leader as soon as `granted_votes >= len(addresses)//2 + 1`.
- **Granting a vote** (`handle_request_vote`):
  - Reject an older term.
  - On a higher term, first become a follower (this clears `voted_for`).
  - Grant only if I haven't voted for anyone else this term AND the candidate's
    log is at least as up to date as mine (section 5.4.1: compare the last log
    term, then the log length).
  - The election timer resets only when I grant a vote, so a candidate that keeps
    asking and losing can't block other elections.
- **Stepping down.** `become_follower(term)` clears `voted_for` only when the term
  goes up, so a node can never vote twice in one term. A leader steps down when
  any RPC request or reply carries a higher term. A candidate also steps down
  when it gets an AppendEntries for its own term (section 5.2).
- **Leader tracking.** `leader_id` is set from AppendEntries, and non-leaders
  return that address in their 503 reply.
- **Persistence (spec 4.4).** `current_term`, `voted_for` and `log` are saved to
  `node_<i>_state.json` before anyone else can learn about a change:
  - in `start_election`, before sending RequestVotes,
  - when granting a vote,
  - in `become_follower` when the term goes up,
  - whenever the log changes.

  `save_state` writes a temp file, calls `fsync`, then `os.replace`. The replace
  is atomic, so a crash halfway through a write leaves the old file intact.
  `load_state` runs in `__init__`, before any thread starts.

### Shortcomings
- **A leader without a majority never finds out.** A leader cut off from a
  majority stays "Leader" until it hears a higher term. Its writes fail (Part 3),
  but `/status` still says Leader and `GET /topic` still answers. A "check quorum"
  step (step down after an election timeout with no majority of acks) would fix this.
- **Stale leader address.** `leader_id` isn't cleared when a new term starts, so a
  candidate or a new follower may briefly send clients to the old leader.
- **Many threads.** A new thread per RPC per heartbeat means about 40 threads per
  second on a 5-node leader. A long-lived worker thread per peer would be cheaper.
- **No pre-vote.** A node that was partitioned comes back with a high term and
  forces the current leader to step down, even though its log is behind.

## Part 3: Fault Tolerance (Log Replication)

### Implementation and design decisions
I followed sections 5.3 and 5.4 and Figure 8.
- **Log format.** Each entry is `{"term", "command"}`. Raft indexes are 1-based
  (index i is `log[i-1]`), and `entry_term(0) == 0`.
- **`submit(command)`** (the leader handling a client write):
  1. Append the entry and save to disk.
  2. Call `advance_commit_index()`, which commits right away on a single-node
     cluster.
  3. Send AppendEntries immediately instead of waiting for the next heartbeat.
  4. Wait on a `Condition` built on the Raft lock. It wakes when the applier has
     applied my index, when I stop being leader, when my term changes, or after
     `SUBMIT_TIMEOUT = 0.8` s (the grader's client gives up at 1 s).

  The stored result is returned only if the entry applied at my index has the
  term I appended it in. Otherwise a different leader overwrote it, and the
  client gets `success: false`.
- **AppendEntries per peer.** Each peer gets
  `prev_log_index = next_index[peer] - 1`, the matching `prev_log_term`, a copy of
  `log[prev_log_index:]` and `leader_commit`. An empty entries list is a
  heartbeat. `next_index` starts at the leader's last index + 1, and
  `match_index` starts at 0.
- **Handling the reply** (leader side):
  - Drop it if I'm no longer leader or no longer in the term it was sent in.
  - On success, set `match_index` to `prev_log_index + len(entries)`. I use the
    values that were sent, not my current log length, because the log may have
    grown while the RPC was in flight. It only moves forward, since replies can
    arrive out of order.
  - On failure, `next_index` goes down by 1 (never below 1), and the next
    heartbeat retries with an earlier entry.
- **Receiving AppendEntries** (follower side):
  1. Reject if my log has no entry at `prev_log_index` with `prev_log_term`. I
     still reset the timer, since this is the real leader and my log is just behind.
  2. Walk the new entries. Skip the ones I already have with the same term. At
     the first term conflict, cut the log there and append the rest. I never cut
     the log when there is no conflict, so a delayed, older AppendEntries can't
     erase entries I already acknowledged.
  3. Set `commit_index = min(leader_commit, prev_log_index + len(entries))`.
     That is the last entry this RPC proved matches the leader. My log length
     could include unchecked entries left over from an old term.
- **Commit rule** (`advance_commit_index`): find the largest N above
  `commit_index` such that `log[N]` is from the current term and a majority has
  it (me plus every peer with `match_index >= N`). Entries from older terms are
  never committed by counting replicas (Figure 8). They get committed indirectly
  when a current-term entry after them commits.
- **Apply.** The applier thread runs on every node. It applies entries
  `last_applied+1 .. commit_index` to the `MessageQueue` in order, stores
  `results[index] = (term, reply)`, and calls `notify_all`. `commit_index` and
  `last_applied` aren't saved to disk. After a restart, the leader's
  `leader_commit` raises `commit_index` again, and the whole committed log is
  replayed to rebuild the queues. So the queues don't need to be saved.

### At-most-once delivery (spec 4.5)
RRMQ gives **at-most-once** delivery for `GET /message`. A pop is a log entry. If
the leader commits it and then crashes, is paused, or hits the 0.8 s timeout
before replying, the pop is still applied on every node. The message is gone from
the queue, but the client never received it, so that message is lost. RRMQ has no
client request IDs and no deduplication. A client that retries sends a new pop,
which takes the next message. Nothing is ever delivered twice, but a message can
be lost.

The same applies to writes. A `PUT /message` that timed out can still commit
later, for example once the leader reaches a majority again. A client that got
`success: false` and retried would then put the message twice. To get
exactly-once you would need what section 8 of the Raft paper describes: the
client attaches a unique ID and sequence number to each command, and the state
machine remembers the last reply per client and returns it again instead of
applying a duplicate.

### Shortcomings
- **No no-op entry on election.** Raft section 8 has a new leader commit a no-op
  entry at the start of its term. Mine doesn't, so its `commit_index` (and its
  queues) can lag until the first client write in its term commits. In that
  window `GET /topic` can miss topics that were already committed. A stale
  deposed leader can also answer `GET /topic` (the spec allows this).
- **Slow catch-up.** `next_index` backs up one entry per heartbeat, so a follower
  far behind needs many round trips. The "conflict term" optimization from
  section 5.3 would skip a whole term at a time. Also, every AppendEntries resends
  everything from `next_index` onward, so a slow follower keeps getting large,
  repeated batches.
- **Disk cost.** `save_state` rewrites the whole log as JSON and calls `fsync` on
  every change, so each write costs O(log size). There's no log compaction or
  snapshots (out of scope), so the log, the replay time after a restart and the
  `results` dict all grow without bound.
- **Timed-out requests aren't removed.** A timed-out `submit` leaves its entry in
  the log, and it may commit later (see at-most-once above).
- **Applying under the lock.** The applier calls `apply_fn` while holding the Raft
  lock. That's fine for a cheap in-memory queue, but a slow state machine would
  delay RPC handling.

## Sources
- Diego Ongaro and John Ousterhout, "In Search of an Understandable Consensus
  Algorithm (Extended Version)", https://raft.github.io/raft.pdf. I used Figure 2,
  sections 5.1–5.4, Figure 8 and section 8 (client interaction).
- The Raft website and visualization, https://raft.github.io/
- MPCS 52040 RRMQ project specification and the provided test framework,
  https://github.com/mpcs-52040/fall-2026-rrmq-tests/
- Flask documentation (https://flask.palletsprojects.com/) and Requests
  documentation (https://requests.readthedocs.io/)
- Python `threading` documentation (Lock, Condition.wait_for),
  https://docs.python.org/3/library/threading.html
- Claude Code (Anthropic) was used as a tutor and helped me setup the project with boiler plate flask code enabling me to work on the core raft logic and its implementation. It also helped me with writing any additional test cases and finding any of my shortcomings that i missed.
