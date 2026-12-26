"""The replicated state machine: a set of FIFO topic queues.

Raft hands committed commands to apply() in log order on every node, so
apply() must be deterministic for all replicas to end up with the same queues.
"""


class MessageQueue:
    def __init__(self):
        # topic -> messages, oldest first. Dict insertion order keeps topics
        # listed in creation order.
        self.queues = {}

    def apply(self, command):
        """Apply one command and return the client's response body (spec 5.2).

        command is one of:
            {"op": "create_topic", "topic": t}  -> fails if the topic exists
            {"op": "put", "topic": t, "message": m}  -> fails if no such topic
            {"op": "pop", "topic": t}  -> fails if no such topic or queue is empty
        """
        topic = command["topic"]
        match command["op"]:
            case "create_topic":
                if topic in self.queues:
                    return {"success": False}
                self.queues[topic] = []
                return {"success": True}

            case "put":
                if topic not in self.queues:
                    return {"success": False}
                self.queues[topic].append(command["message"])
                return {"success": True}

            case "pop":
                if topic not in self.queues or not self.queues[topic]:
                    return {"success": False}
                m = self.queues[topic].pop(0)
                return {"success": True, "message": m}
            case _:
                raise ValueError("unknown command")

    def list_topics(self):
        """Read-only: answered from local state, not through the log."""
        return {"success": True, "topics": list(self.queues)}
