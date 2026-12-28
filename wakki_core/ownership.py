"""Decide the next writer from direct observations under the exclusive gate."""

from typing import Literal, NamedTuple

Old = Literal["active", "fenced", "stopped", "unknown"]
New = Literal["absent", "copying", "ready", "active", "failed", "unknown"]
Child = Literal["dead", "live", "unknown"]
Published = Literal["no", "yes", "unknown"]
Stored = Literal["confirmed", "pending", "unknown"]
Action = Literal["incident", "check", "wait", "keep", "restore", "activate", "keep_new"]


class Ownership(NamedTuple):
    """One snapshot, never a second persisted source of ownership."""

    old: Old
    new: New
    child: Child
    published: Published
    stored: Stored

    def decide(self) -> Action:
        """Prefer evidence of an inconsistent grant or publication to any restart."""
        if (
            "unknown" in (self.old, self.new)
            or (self.old == "active" and self.new != "absent")
            or (self.new == "active" and self.old != "stopped")
            or (self.published == "yes" and self.new != "active")
        ):
            return "incident"
        if self.published == "unknown" or self.stored != "confirmed":
            return "check"
        if self.old == "active":
            return "keep"
        # Restore uses the granted file in place. A surviving runner owns its call,
        # never the ledger or messenger. Its recorded PID still fences that call.
        in_place = self.old == "stopped" and self.new == "failed" and self.child == "live"
        if self.child != "dead" and not in_place:
            return "wait"
        if self.new == "active":
            return "keep_new"
        return "activate" if self.new == "ready" else "restore"
