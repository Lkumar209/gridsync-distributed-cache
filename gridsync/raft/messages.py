"""Raft RPC message schemas (msgpack-serialisable dataclasses)."""

from __future__ import annotations

from dataclasses import asdict, dataclass
from typing import Any, Dict, List, Optional


@dataclass
class RequestVoteRequest:
    term: int
    candidate_id: str
    last_log_index: int
    last_log_term: int

    def to_dict(self) -> dict:
        return {"type": "RequestVote", **asdict(self)}

    @classmethod
    def from_dict(cls, d: dict) -> "RequestVoteRequest":
        return cls(d["term"], d["candidate_id"], d["last_log_index"], d["last_log_term"])


@dataclass
class RequestVoteResponse:
    term: int
    vote_granted: bool
    voter_id: str

    def to_dict(self) -> dict:
        return {"type": "RequestVoteResponse", **asdict(self)}

    @classmethod
    def from_dict(cls, d: dict) -> "RequestVoteResponse":
        return cls(d["term"], d["vote_granted"], d["voter_id"])


@dataclass
class AppendEntriesRequest:
    term: int
    leader_id: str
    prev_log_index: int
    prev_log_term: int
    entries: List[Dict[str, Any]]   # serialised LogEntry dicts
    leader_commit: int

    def to_dict(self) -> dict:
        return {"type": "AppendEntries", **asdict(self)}

    @classmethod
    def from_dict(cls, d: dict) -> "AppendEntriesRequest":
        return cls(
            d["term"], d["leader_id"], d["prev_log_index"],
            d["prev_log_term"], d["entries"], d["leader_commit"],
        )


@dataclass
class AppendEntriesResponse:
    term: int
    success: bool
    follower_id: str
    match_index: int = 0

    def to_dict(self) -> dict:
        return {"type": "AppendEntriesResponse", **asdict(self)}

    @classmethod
    def from_dict(cls, d: dict) -> "AppendEntriesResponse":
        return cls(d["term"], d["success"], d["follower_id"], d.get("match_index", 0))
