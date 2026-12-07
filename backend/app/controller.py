"""Simulated PLC / signal controller. The domain engine never talks to hardware directly.

dispatch() returns an immediate response (auto-ACK) or None (no answer: offline, manual-ack mode,
or delayed). Late answers come back through due().
"""


class SimulatedController:
    def __init__(self):
        self.online, self.auto_ack, self.scheduled, self.last_command = {}, {}, [], {}

    def register(self, jid, auto_ack=True):
        self.online[jid], self.auto_ack[jid] = True, auto_ack

    def dispatch(self, jid, cmd, now):
        self.last_command[jid] = cmd
        if not self.online.get(jid, True):
            return None
        if self.auto_ack.get(jid, True):
            return {"result": "ACK", "command_id": cmd["command_id"]}
        return None

    def schedule(self, jid, command_id, delay_s, now):
        self.scheduled.append((now + delay_s, jid, command_id))

    def due(self, now):
        ready = [s for s in self.scheduled if s[0] <= now]
        self.scheduled = [s for s in self.scheduled if s[0] > now]
        return [(jid, {"result": "ACK", "command_id": cid}) for _, jid, cid in ready]
