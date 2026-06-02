"""Raft persistent and volatile state definitions."""

from __future__ import annotations

import enum
import time
from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional


class Role(enum.Enum):
    FOLLOWER = "follower"
    CANDIDATE = "candidate"
    LEADER = "leader"


@dataclass
class LogEntry:
    term: int
    index: int
    command: Dict[str, Any]   # {"op": "set"|"del", "key": str, "value": bytes}


@dataclass
class RaftState:
    node_id: str

    # Persistent (must survive restarts — persisted via DynamoDB)
    current_term: int = 0
    voted_for: Optional[str] = None
    log: List[LogEntry] = field(default_factory=list)

    # Volatile
    commit_index: int = 0
    last_applied: int = 0
    role: Role = Role.FOLLOWER
    leader_id: Optional[str] = None

    # Leader-only volatile (re-initialised on election)
    next_index: Dict[str, int] = field(default_factory=dict)
    match_index: Dict[str, int] = field(default_factory=dict)

    # Timing
    election_timeout_at: float = field(default_factory=time.monotonic)

    def last_log_index(self) -> int:
        return self.log[-1].index if self.log else 0

    def last_log_term(self) -> int:
        return self.log[-1].term if self.log else 0

    def entry_at(self, index: int) -> Optional[LogEntry]:
        if index < 1 or index > len(self.log):
            return None
        return self.log[index - 1]
