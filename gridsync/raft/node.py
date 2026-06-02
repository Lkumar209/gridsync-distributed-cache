"""
Raft consensus node.

Implements leader election, log replication, and commit semantics.
At-least-once delivery is ensured by retrying AppendEntries until acknowledged.

The node drives its own asyncio event loop tasks:
  - _election_timer_loop: triggers candidacy on timeout
  - _heartbeat_loop: leader sends periodic heartbeats
  - _apply_loop: applies committed entries to the state machine

External callers drive message delivery via `handle_message()`.
"""

from __future__ import annotations

import asyncio
import logging
import random
import time
from typing import Any, Callable, Coroutine, Dict, List, Optional, Set

from gridsync.raft.messages import (
    AppendEntriesRequest,
    AppendEntriesResponse,
    RequestVoteRequest,
    RequestVoteResponse,
)
from gridsync.raft.state import LogEntry, RaftState, Role

log = logging.getLogger(__name__)

# Raft timing constants (seconds)
ELECTION_TIMEOUT_MIN = 0.150
ELECTION_TIMEOUT_MAX = 0.300
HEARTBEAT_INTERVAL = 0.050


class RaftNode:
    """
    Single Raft participant.

    `send_fn` is an async callable(peer_id, message_dict) used to dispatch
    RPCs. `apply_fn` is called with each committed log entry's command dict.
    """

    def __init__(
        self,
        node_id: str,
        peers: List[str],
        send_fn: Callable[[str, dict], Coroutine],
        apply_fn: Callable[[Dict[str, Any]], Coroutine],
        persist_fn: Optional[Callable[["RaftNode"], Coroutine]] = None,
    ):
        self.state = RaftState(node_id=node_id)
        self._peers = peers
        self._send = send_fn
        self._apply = apply_fn
        self._persist = persist_fn
        self._votes_received: Set[str] = set()
        self._apply_queue: asyncio.Queue = asyncio.Queue()
        self._tasks: List[asyncio.Task] = []

    # ------------------------------------------------------------------
    # Lifecycle
    # ------------------------------------------------------------------

    async def start(self) -> None:
        self._reset_election_timeout()
        self._tasks = [
            asyncio.create_task(self._election_timer_loop(), name="election-timer"),
            asyncio.create_task(self._apply_loop(), name="apply-loop"),
        ]

    async def stop(self) -> None:
        for t in self._tasks:
            t.cancel()
        await asyncio.gather(*self._tasks, return_exceptions=True)

    # ------------------------------------------------------------------
    # Public: submit a command (leader only)
    # ------------------------------------------------------------------

    async def propose(self, command: Dict[str, Any]) -> int:
        """Append a command to the log and return its index. Leader only."""
        if self.state.role != Role.LEADER:
            raise RuntimeError(f"{self.state.node_id} is not the leader")
        entry = LogEntry(
            term=self.state.current_term,
            index=self.state.last_log_index() + 1,
            command=command,
        )
        self.state.log.append(entry)
        log.debug("%s proposed index=%d", self.state.node_id, entry.index)
        await self._replicate_to_all()
        return entry.index

    # ------------------------------------------------------------------
    # Message dispatch
    # ------------------------------------------------------------------

    async def handle_message(self, msg: dict) -> Optional[dict]:
        t = msg.get("type")
        if t == "RequestVote":
            resp = await self._on_request_vote(RequestVoteRequest.from_dict(msg))
            return resp.to_dict()
        if t == "RequestVoteResponse":
            await self._on_request_vote_response(RequestVoteResponse.from_dict(msg))
        elif t == "AppendEntries":
            resp = await self._on_append_entries(AppendEntriesRequest.from_dict(msg))
            return resp.to_dict()
        elif t == "AppendEntriesResponse":
            await self._on_append_entries_response(AppendEntriesResponse.from_dict(msg))
        return None

    # ------------------------------------------------------------------
    # Election
    # ------------------------------------------------------------------

    async def _election_timer_loop(self) -> None:
        while True:
            now = time.monotonic()
            wait = self.state.election_timeout_at - now
            if wait > 0:
                await asyncio.sleep(wait)
            now = time.monotonic()
            if now >= self.state.election_timeout_at and self.state.role != Role.LEADER:
                await self._start_election()

    def _reset_election_timeout(self) -> None:
        jitter = random.uniform(ELECTION_TIMEOUT_MIN, ELECTION_TIMEOUT_MAX)
        self.state.election_timeout_at = time.monotonic() + jitter

    async def _start_election(self) -> None:
        self.state.current_term += 1
        self.state.role = Role.CANDIDATE
        self.state.voted_for = self.state.node_id
        self._votes_received = {self.state.node_id}
        self._reset_election_timeout()
        log.info("%s starting election term=%d", self.state.node_id, self.state.current_term)

        req = RequestVoteRequest(
            term=self.state.current_term,
            candidate_id=self.state.node_id,
            last_log_index=self.state.last_log_index(),
            last_log_term=self.state.last_log_term(),
        )
        await asyncio.gather(
            *[self._send(p, req.to_dict()) for p in self._peers],
            return_exceptions=True,
        )
        await self._maybe_persist()

    async def _on_request_vote(self, req: RequestVoteRequest) -> RequestVoteResponse:
        await self._maybe_step_down(req.term)

        grant = False
        s = self.state
        if req.term >= s.current_term:
            already_voted = s.voted_for not in (None, req.candidate_id)
            log_ok = (
                req.last_log_term > s.last_log_term()
                or (
                    req.last_log_term == s.last_log_term()
                    and req.last_log_index >= s.last_log_index()
                )
            )
            if not already_voted and log_ok:
                grant = True
                s.voted_for = req.candidate_id
                s.current_term = req.term
                self._reset_election_timeout()
                await self._maybe_persist()

        log.debug(
            "%s vote for %s: %s (term=%d)",
            s.node_id, req.candidate_id, grant, req.term,
        )
        return RequestVoteResponse(term=s.current_term, vote_granted=grant, voter_id=s.node_id)

    async def _on_request_vote_response(self, resp: RequestVoteResponse) -> None:
        await self._maybe_step_down(resp.term)
        if self.state.role != Role.CANDIDATE:
            return
        if resp.vote_granted:
            self._votes_received.add(resp.voter_id)
            quorum = (len(self._peers) + 2) // 2   # majority of total cluster
            if len(self._votes_received) >= quorum:
                await self._become_leader()

    async def _become_leader(self) -> None:
        s = self.state
        s.role = Role.LEADER
        s.leader_id = s.node_id
        log.info("%s became LEADER term=%d", s.node_id, s.current_term)
        # Re-initialise leader tracking
        next_idx = s.last_log_index() + 1
        for p in self._peers:
            s.next_index[p] = next_idx
            s.match_index[p] = 0
        self._tasks.append(
            asyncio.create_task(self._heartbeat_loop(), name="heartbeat")
        )

    # ------------------------------------------------------------------
    # Log replication
    # ------------------------------------------------------------------

    async def _heartbeat_loop(self) -> None:
        while self.state.role == Role.LEADER:
            await self._replicate_to_all()
            await asyncio.sleep(HEARTBEAT_INTERVAL)

    async def _replicate_to_all(self) -> None:
        await asyncio.gather(
            *[self._replicate_to(p) for p in self._peers],
            return_exceptions=True,
        )

    async def _replicate_to(self, peer_id: str) -> None:
        s = self.state
        prev_idx = s.next_index.get(peer_id, 1) - 1
        prev_entry = s.entry_at(prev_idx)
        prev_term = prev_entry.term if prev_entry else 0

        entries = [
            {"term": e.term, "index": e.index, "command": e.command}
            for e in s.log[prev_idx:]
        ]
        req = AppendEntriesRequest(
            term=s.current_term,
            leader_id=s.node_id,
            prev_log_index=prev_idx,
            prev_log_term=prev_term,
            entries=entries,
            leader_commit=s.commit_index,
        )
        try:
            await self._send(peer_id, req.to_dict())
        except Exception as exc:
            log.warning("AppendEntries to %s failed: %s", peer_id, exc)

    async def _on_append_entries(self, req: AppendEntriesRequest) -> AppendEntriesResponse:
        s = self.state
        await self._maybe_step_down(req.term)

        if req.term < s.current_term:
            return AppendEntriesResponse(s.current_term, False, s.node_id)

        s.leader_id = req.leader_id
        self._reset_election_timeout()

        # Consistency check
        if req.prev_log_index > 0:
            prev = s.entry_at(req.prev_log_index)
            if prev is None or prev.term != req.prev_log_term:
                return AppendEntriesResponse(s.current_term, False, s.node_id)

        # Append new entries, truncating conflicting tail
        for raw in req.entries:
            idx = raw["index"]
            existing = s.entry_at(idx)
            if existing and existing.term != raw["term"]:
                # Conflict: truncate
                s.log = s.log[:idx - 1]
            if s.entry_at(idx) is None:
                s.log.append(LogEntry(raw["term"], idx, raw["command"]))

        # Advance commit
        if req.leader_commit > s.commit_index:
            s.commit_index = min(req.leader_commit, s.last_log_index())
            await self._apply_queue.put(None)

        await self._maybe_persist()
        return AppendEntriesResponse(s.current_term, True, s.node_id, s.last_log_index())

    async def _on_append_entries_response(self, resp: AppendEntriesResponse) -> None:
        s = self.state
        await self._maybe_step_down(resp.term)
        if s.role != Role.LEADER:
            return

        peer = resp.follower_id
        if resp.success:
            s.match_index[peer] = resp.match_index
            s.next_index[peer] = resp.match_index + 1
            await self._try_commit()
        else:
            s.next_index[peer] = max(1, s.next_index.get(peer, 1) - 1)

    async def _try_commit(self) -> None:
        """Advance commit_index to the highest index replicated on a majority."""
        s = self.state
        quorum = (len(self._peers) + 2) // 2
        for n in range(s.last_log_index(), s.commit_index, -1):
            entry = s.entry_at(n)
            if entry is None or entry.term != s.current_term:
                continue
            replicated = sum(1 for mid in s.match_index.values() if mid >= n) + 1
            if replicated >= quorum:
                s.commit_index = n
                await self._apply_queue.put(None)
                break

    # ------------------------------------------------------------------
    # State machine application
    # ------------------------------------------------------------------

    async def _apply_loop(self) -> None:
        while True:
            await self._apply_queue.get()
            s = self.state
            while s.last_applied < s.commit_index:
                s.last_applied += 1
                entry = s.entry_at(s.last_applied)
                if entry:
                    try:
                        await self._apply(entry.command)
                    except Exception as exc:
                        log.error("apply failed index=%d: %s", s.last_applied, exc)

    # ------------------------------------------------------------------
    # Helpers
    # ------------------------------------------------------------------

    async def _maybe_step_down(self, term: int) -> None:
        if term > self.state.current_term:
            self.state.current_term = term
            self.state.role = Role.FOLLOWER
            self.state.voted_for = None
            self._reset_election_timeout()
            await self._maybe_persist()

    async def _maybe_persist(self) -> None:
        if self._persist:
            try:
                await self._persist(self)
            except Exception as exc:
                log.warning("persist failed: %s", exc)

    @property
    def is_leader(self) -> bool:
        return self.state.role == Role.LEADER

    @property
    def leader_id(self) -> Optional[str]:
        return self.state.leader_id
