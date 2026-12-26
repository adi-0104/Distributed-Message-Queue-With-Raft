# RRMQ Testing Report

All tests are built on the provided `test/test_utils.py` framework. It starts each
node as a real `python3 src/node.py config.json i` process, talks to it over HTTP,
and can stop it with SIGTERM or SIGKILL, or pause it with SIGSTOP and resume it
with SIGCONT. `test/conftest.py` adds an autouse fixture that deletes the
`node_*_state.json` files before and after every test, so each test starts from a
clean cluster instead of reloading the previous test's log.

Run everything from the project root with `uv run pytest` (or
`python3 -m pytest`). All 29 tests pass. The full suite takes about 2 minutes,
and I ran `test/submission_test.py` 3 times in a row to check for any abnormalities.

| File | Tests | Part |
|---|---|---|
| `message_queue_test.py` (provided) | 15 | Message queue |
| `election_test.py` (provided) | 6 | Election |
| `persistence_test.py` (mine) | 1 | Election with restart |
| `replication_test.py` (provided) | 2 | Replication |
| `submission_test.py` | 5 | Fault tolerance |

## Part 1: Message Queue

### How I tested it
- The provided `message_queue_test.py` runs against a single-node "cluster". It
  covers:
  - an empty topic list,
  - creating a topic and rejecting a duplicate,
  - topic list order,
  - getting from a missing topic or an empty queue,
  - putting and getting messages in FIFO order, including getting more times
    than there are messages.
- Because every write goes through `raft.submit`, even on one node, these tests
  also check the single-node commit path (the leader commits as soon as it
  appends).
- Manual testing with `curl` against a 3-node cluster on fixed ports (8001–8003)
  checked the 503 redirect body `{"success": false, "leader": ...}` from
  followers, 400 for bad bodies, and 404 for an empty queue.

### Shortcomings
- The HTTP status codes and the redirect body are only checked by hand.
- There is no load or concurrency test

## Part 2: Leader Election

### How I tested it
- **Provided `election_test.py`:**
  - the `/status` format,
  - a single node becomes leader, including after a restart,
  - a 5-node cluster elects exactly one leader,
  - a new leader is elected after the old one is killed.
- **`persistence_test.py` (mine).** It starts node 0 of a 3-node config alone, and
  the test itself plays the candidates by sending RequestVote RPCs by hand:
  1. Ask for a vote in term 100 as node 1. The vote is granted.
  2. Check that `node_0_state.json` already holds the term and the vote when the
     reply comes back.
  3. Restart the node.
  4. Check that the term survived, and that a vote request from node 2 in the
     same term is refused. Without persistence it would vote twice, which could
     lead to two leaders in one term.
- **`submission_test.py::test_paused_leader_steps_down_when_resumed`.** This test:
  1. Pauses the leader with SIGSTOP.
  2. Checks that a different node becomes leader with a higher term.
  3. Resumes the old leader.
  4. Checks that it comes back as a Follower, with a term at least as high as the
     new leader's, and that the cluster has exactly one leader.

  This covers "nodes becoming unresponsive and later returning" from spec 1.
- **`test_no_leader_elected_without_majority`.** It kills the leader and 2 more
  nodes, then checks that the 2 survivors never elect a leader, since they can't
  get 3 votes.
- **Manual testing.** `scripts/watch_status.sh` polls `/status` on all nodes, and
  `scripts/request_vote.sh` sends hand-made RequestVote RPCs. I used them to watch
  terms and roles change while killing and restarting nodes.

### Shortcomings
- There are no tests with a network partition or dropped messages (only whole
  processes stopping), and no tests for split votes or a 2-node cluster.
- The up-to-date log check in RequestVote (section 5.4.1) isn't tested on its own.
  It is only covered indirectly, because the right leader keeps the data in the
  crash tests.

## Part 3: Fault Tolerance (Replication)

### How I tested it
- **Provided `replication_test.py`.** It writes a topic or message to the leader,
  kills the leader, and checks that the new leader returns it.
- **`submission_test.py`, on a 5-node cluster:**
  - `test_cluster_works_with_two_of_five_down`: kills the leader and one follower. Creating a topic, putting and getting
    still work on the newly elected leader.
  - `test_fifo_order_kept_across_leader_crash`: puts 4 messages, gets 1, then
    crashes the leader. The new leader returns the remaining 3 in order, then an
    empty-queue failure. This checks that the pop was replicated too, so the
    first message is not delivered a second time, and that FIFO order survives.
  - `test_requests_fail_when_majority_down`: keeps the leader up but kills 3
    followers. Put, create-topic and get all fail, because the leader can't commit
    without a majority and `submit` returns `success: false` after 0.8 s. A
    timeout or connection error from the client also counts as a failure.
- The test helper `find_leader(skip=...)` never sends `/status` to paused or dead
  nodes, so a SIGSTOPped process can't make a test hang.

### Shortcomings
- No test restarts a crashed follower and checks that it catches up through the
  `next_index` back-off. For example, kill a follower, write a lot, restart it, then kill the others so it has to be part of the majority.
- No test builds the conflicting logs from Figure 7/8 (a follower with extra
  entries from an old term that must be overwritten). That code is reviewed
  against the paper but not tested on purpose.
- At-most-once behavior isn't tested: no test crashes a leader right after it commits a pop but before it replies.
- No test checks that `GET /topic` can be stale on a deposed leader or a brand-new leader (a known shortcoming, see the technical report).
- All nodes run on one machine over localhost, so real network delays and lost packets aren't tested.
