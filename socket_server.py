#!/usr/bin/env python3
"""
Socket.IO server for room-based text messaging between devices.

- Room creator gets a 16-digit access code
- Users request to join; creator approves or rejects
- Creator can remove connected users
- Text messages within rooms

Uses asyncio. Later extendable for file sharing.
"""

from __future__ import annotations

import json
import random
import sys
import time
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any

import socketio
import uvicorn


# Async Socket.IO server (asgi mode for uvicorn/ASGI)
sio = socketio.AsyncServer(
    async_mode="asgi",
    cors_allowed_origins="*",
    max_http_buffer_size=200 * 1024 * 1024,
    ping_timeout=60,
    ping_interval=25,
)
app = socketio.ASGIApp(sio)

ROOM_PREFIX = "room_"

DEBUG_LOG_PATH = "/media/dhakshinesh/New Volume/College/Year 3/Minor 1/development/tests/FileManagement/.cursor/debug-6938aa.log"


def _debug_log(hypothesis_id: str, location: str, message: str, data: dict[str, Any] | None = None, run_id: str = "pre-fix") -> None:
    """Append a single NDJSON debug entry for this debug session."""
    timestamp_ms = int(time.time() * 1000)
    entry = {
        "sessionId": "6938aa",
        "id": f"log_{timestamp_ms}",
        "timestamp": timestamp_ms,
        "location": location,
        "message": message,
        "data": data or {},
        "runId": run_id,
        "hypothesisId": hypothesis_id,
    }
    # region agent log
    try:
        with open(DEBUG_LOG_PATH, "a", encoding="utf-8") as f:
            f.write(json.dumps(entry) + "\n")
    except OSError:
        # Logging must never break the server
        pass
    # endregion


def room_name_from_code(access_code: str) -> str:
    """Convert access code into internal room name."""
    return f"{ROOM_PREFIX}{access_code}"


def generate_access_code() -> str:
    """Generate a 16-digit numeric access code."""
    return str(random.randint(10**15, 10**16 - 1))


@dataclass
class PendingRequest:
    sid: str
    username: str
    requested_at: str


# In-memory state: access_code -> owner_sid
room_owners: dict[str, str] = {}
# access_code -> {sid: username}
room_members: dict[str, dict[str, str]] = {}
# access_code -> list of PendingRequest
pending_requests: dict[str, list[PendingRequest]] = {}
# sid -> access_code (for cleanup on disconnect)
sid_to_room: dict[str, str] = {}


def _add_member(access_code: str, sid: str, username: str) -> None:
    if access_code not in room_members:
        room_members[access_code] = {}
    room_members[access_code][sid] = username
    sid_to_room[sid] = access_code


def _remove_member(access_code: str, sid: str) -> None:
    if access_code in room_members:
        room_members[access_code].pop(sid, None)
    sid_to_room.pop(sid, None)


def _remove_pending(access_code: str, sid: str) -> None:
    if access_code in pending_requests:
        pending_requests[access_code] = [
            r for r in pending_requests[access_code] if r.sid != sid
        ]


@sio.event
async def connect(sid: str, environ: dict[str, Any]) -> None:
    """Client connected."""
    print(f"[SocketServer] Client connected: sid={sid}")


@sio.event
async def disconnect(sid: str) -> None:
    """Client disconnected. Clean up room membership and pending requests."""
    print(f"[SocketServer] Client disconnected: sid={sid}")
    access_code = sid_to_room.get(sid)
    if access_code:
        _remove_member(access_code, sid)
        room = room_name_from_code(access_code)
        await sio.leave_room(sid, room)
        # Notify room if owner left
        owner = room_owners.get(access_code)
        if owner == sid:
            room_owners.pop(access_code, None)
            room_members.pop(access_code, None)
            pending_requests.pop(access_code, None)
            await sio.emit(
                "room_closed",
                {"access_code": access_code, "reason": "Owner disconnected"},
                room=room,
            )
        else:
            members = room_members.get(access_code, {})
            await sio.emit(
                "user_left",
                {"access_code": access_code, "sid": sid, "members": dict(members)},
                room=room,
            )
    # Remove from any pending requests
    for code in list(pending_requests.keys()):
        _remove_pending(code, sid)
        if room_owners.get(code) == sid:
            continue
        owner_sid = room_owners.get(code)
        if owner_sid:
            await sio.emit(
                "join_requests_updated",
                {
                    "access_code": code,
                    "requests": [
                        {"sid": r.sid, "username": r.username, "requested_at": r.requested_at}
                        for r in pending_requests.get(code, [])
                    ],
                },
                to=owner_sid,
            )


@sio.event
async def create_room(sid: str, data: dict[str, Any] | None) -> None:
    """
    Create a new room. Creator becomes owner and is added to the room.
    Returns 16-digit access code.

    Payload: { "username": "Alice" }
    """
    data = data or {}
    username = (data.get("username") or "anonymous").strip() or "anonymous"

    # Generate unique 16-digit code
    while True:
        access_code = generate_access_code()
        if access_code not in room_owners:
            break

    room = room_name_from_code(access_code)
    room_owners[access_code] = sid
    room_members[access_code] = {sid: username}
    pending_requests[access_code] = []
    sid_to_room[sid] = access_code

    await sio.enter_room(sid, room)

    now = datetime.now(timezone.utc).isoformat()
    print(f"[SocketServer] Room created: access_code={access_code} by {username} (sid={sid})")

    await sio.emit(
        "room_created",
        {
            "access_code": access_code,
            "room": room,
            "username": username,
            "created_at": now,
            "members": [{"sid": sid, "username": username}],
        },
        to=sid,
    )


@sio.event
async def request_join(sid: str, data: dict[str, Any] | None) -> None:
    """
    Request to join a room. Creator will see the request and can approve/reject.

    Payload: { "access_code": "1234567890123456", "username": "Bob" }
    """
    data = data or {}
    access_code = (data.get("access_code") or "").strip()
    username = (data.get("username") or "anonymous").strip() or "anonymous"

    if not access_code:
        await sio.emit(
            "join_error",
            {"message": "access_code is required"},
            to=sid,
        )
        return

    if access_code not in room_owners:
        await sio.emit(
            "join_error",
            {"message": "Invalid or expired access code"},
            to=sid,
        )
        return

    owner_sid = room_owners[access_code]
    if owner_sid == sid:
        await sio.emit(
            "join_error",
            {"message": "You already own this room"},
            to=sid,
        )
        return

    if sid in room_members.get(access_code, {}):
        await sio.emit(
            "join_error",
            {"message": "You are already in this room"},
            to=sid,
        )
        return

    now = datetime.now(timezone.utc).isoformat()
    req = PendingRequest(sid=sid, username=username, requested_at=now)
    pending_requests[access_code].append(req)

    print(f"[SocketServer] Join request: {username} (sid={sid}) for room {access_code}")

    await sio.emit(
        "join_request_pending",
        {"access_code": access_code, "message": "Join request sent. Waiting for approval."},
        to=sid,
    )

    await sio.emit(
        "join_request",
        {
            "access_code": access_code,
            "sid": sid,
            "username": username,
            "requested_at": now,
        },
        to=owner_sid,
    )


@sio.event
async def approve_join(sid: str, data: dict[str, Any] | None) -> None:
    """
    Room owner approves a join request.

    Payload: { "access_code": "...", "requester_sid": "..." }
    """
    data = data or {}
    access_code = (data.get("access_code") or "").strip()
    requester_sid = data.get("requester_sid")

    if not access_code or not requester_sid:
        await sio.emit(
            "approve_error",
            {"message": "access_code and requester_sid required"},
            to=sid,
        )
        return

    if room_owners.get(access_code) != sid:
        await sio.emit(
            "approve_error",
            {"message": "Only the room owner can approve join requests"},
            to=sid,
        )
        return

    pending = [r for r in pending_requests.get(access_code, []) if r.sid == requester_sid]
    if not pending:
        await sio.emit(
            "approve_error",
            {"message": "No pending request from this user"},
            to=sid,
        )
        return

    req = pending[0]
    _remove_pending(access_code, requester_sid)
    _add_member(access_code, requester_sid, req.username)

    room = room_name_from_code(access_code)
    await sio.enter_room(requester_sid, room)

    now = datetime.now(timezone.utc).isoformat()
    members = room_members[access_code]

    print(f"[SocketServer] Join approved: {req.username} (sid={requester_sid}) for room {access_code}")

    await sio.emit(
        "join_success",
        {
            "access_code": access_code,
            "room": room,
            "username": req.username,
            "joined_at": now,
            "members": [{"sid": s, "username": u} for s, u in members.items()],
        },
        to=requester_sid,
    )

    await sio.emit(
        "system_message",
        {
            "access_code": access_code,
            "text": f"{req.username} joined the room.",
            "timestamp": now,
        },
        room=room,
    )

    await sio.emit(
        "members_updated",
        {"access_code": access_code, "members": [{"sid": s, "username": u} for s, u in members.items()]},
        room=room,
    )

    await sio.emit(
        "join_requests_updated",
        {
            "access_code": access_code,
            "requests": [
                {"sid": r.sid, "username": r.username, "requested_at": r.requested_at}
                for r in pending_requests.get(access_code, [])
            ],
        },
        to=sid,
    )


@sio.event
async def reject_join(sid: str, data: dict[str, Any] | None) -> None:
    """
    Room owner rejects a join request.

    Payload: { "access_code": "...", "requester_sid": "..." }
    """
    data = data or {}
    access_code = (data.get("access_code") or "").strip()
    requester_sid = data.get("requester_sid")

    if not access_code or not requester_sid:
        return

    if room_owners.get(access_code) != sid:
        return

    pending = [r for r in pending_requests.get(access_code, []) if r.sid == requester_sid]
    if not pending:
        return

    _remove_pending(access_code, requester_sid)

    await sio.emit(
        "join_rejected",
        {"access_code": access_code, "message": "Your join request was rejected."},
        to=requester_sid,
    )

    await sio.emit(
        "join_requests_updated",
        {
            "access_code": access_code,
            "requests": [
                {"sid": r.sid, "username": r.username, "requested_at": r.requested_at}
                for r in pending_requests.get(access_code, [])
            ],
        },
        to=sid,
    )


@sio.event
async def get_join_requests(sid: str, data: dict[str, Any] | None) -> None:
    """
    Room owner fetches current join requests.

    Payload: { "access_code": "..." }
    """
    data = data or {}
    access_code = (data.get("access_code") or "").strip()

    if not access_code:
        await sio.emit("join_requests_error", {"message": "access_code required"}, to=sid)
        return

    if room_owners.get(access_code) != sid:
        await sio.emit("join_requests_error", {"message": "Only the room owner can view requests"}, to=sid)
        return

    requests = [
        {"sid": r.sid, "username": r.username, "requested_at": r.requested_at}
        for r in pending_requests.get(access_code, [])
    ]

    await sio.emit(
        "join_requests",
        {"access_code": access_code, "requests": requests},
        to=sid,
    )


@sio.event
async def get_members(sid: str, data: dict[str, Any] | None) -> None:
    """
    Get current room members (owner or any member).

    Payload: { "access_code": "..." }
    """
    data = data or {}
    access_code = (data.get("access_code") or "").strip()

    if not access_code:
        await sio.emit("members_error", {"message": "access_code required"}, to=sid)
        return

    if sid not in room_members.get(access_code, {}):
        await sio.emit("members_error", {"message": "You are not in this room"}, to=sid)
        return

    members = [{"sid": s, "username": u} for s, u in room_members.get(access_code, {}).items()]

    await sio.emit(
        "members",
        {"access_code": access_code, "members": members},
        to=sid,
    )


@sio.event
async def remove_user(sid: str, data: dict[str, Any] | None) -> None:
    """
    Room owner removes a user from the room.

    Payload: { "access_code": "...", "target_sid": "..." }
    """
    data = data or {}
    access_code = (data.get("access_code") or "").strip()
    target_sid = data.get("target_sid")

    if not access_code or not target_sid:
        await sio.emit(
            "remove_error",
            {"message": "access_code and target_sid required"},
            to=sid,
        )
        return

    if room_owners.get(access_code) != sid:
        await sio.emit(
            "remove_error",
            {"message": "Only the room owner can remove users"},
            to=sid,
        )
        return

    if target_sid == sid:
        await sio.emit(
            "remove_error",
            {"message": "You cannot remove yourself"},
            to=sid,
        )
        return

    if target_sid not in room_members.get(access_code, {}):
        await sio.emit(
            "remove_error",
            {"message": "User is not in this room"},
            to=sid,
        )
        return

    target_username = room_members[access_code].get(target_sid, "unknown")
    _remove_member(access_code, target_sid)

    room = room_name_from_code(access_code)
    await sio.leave_room(target_sid, room)

    now = datetime.now(timezone.utc).isoformat()
    members = room_members.get(access_code, {})

    print(f"[SocketServer] User removed: {target_username} (sid={target_sid}) from room {access_code}")

    await sio.emit(
        "removed_from_room",
        {"access_code": access_code, "reason": "Removed by room owner"},
        to=target_sid,
    )

    await sio.emit(
        "system_message",
        {
            "access_code": access_code,
            "text": f"{target_username} was removed from the room.",
            "timestamp": now,
        },
        room=room,
    )

    await sio.emit(
        "members_updated",
        {"access_code": access_code, "members": [{"sid": s, "username": u} for s, u in members.items()]},
        room=room,
    )


@sio.event
async def send_message(sid: str, data: dict[str, Any] | None) -> None:
    """
    Send a text message to everyone in the room.

    Payload: { "access_code": "...", "username": "...", "text": "..." }
    """
    data = data or {}
    access_code = (data.get("access_code") or "").strip()
    username = (data.get("username") or "anonymous").strip() or "anonymous"
    text = (data.get("text") or "").strip()

    if not access_code:
        await sio.emit("message_error", {"message": "access_code required"}, to=sid)
        return

    if not text:
        await sio.emit("message_error", {"message": "text required"}, to=sid)
        return

    if sid not in room_members.get(access_code, {}):
        await sio.emit("message_error", {"message": "You are not in this room"}, to=sid)
        return

    room = room_name_from_code(access_code)
    timestamp = datetime.now(timezone.utc).isoformat()

    await sio.emit(
        "new_message",
        {
            "access_code": access_code,
            "username": username,
            "text": text,
            "timestamp": timestamp,
        },
        room=room,
    )


@sio.event
async def send_payload(sid: str, data: dict[str, Any] | None) -> None:
    """
    Generic payload sender for structured messages (e.g. file fragments).

    Expected payload:
      {
        "access_code": "...",
        "from_username": "...",
        "type": "file_fragment" | "text" | ...,
        "payload": { ... }   # type-specific content
      }
    """
    data = data or {}
    _debug_log(
        "H1",
        "socket_server.py:send_payload:entry",
        "send_payload called",
        {
            "sid": sid,
            "raw_keys": list(data.keys()),
        },
    )
    access_code = (data.get("access_code") or "").strip()
    from_username = (data.get("from_username") or "anonymous").strip() or "anonymous"
    message_type = (data.get("type") or "").strip()
    payload = data.get("payload") or {}

    if not access_code:
        _debug_log(
            "H1",
            "socket_server.py:send_payload:missing_access_code",
            "send_payload missing access_code",
            {"sid": sid},
        )
        await sio.emit("payload_error", {"message": "access_code required"}, to=sid)
        return

    if not message_type:
        _debug_log(
            "H2",
            "socket_server.py:send_payload:missing_type",
            "send_payload missing type",
            {"sid": sid, "access_code": access_code},
        )
        await sio.emit("payload_error", {"message": "type required"}, to=sid)
        return

    in_room = sid in room_members.get(access_code, {})
    if not in_room:
        _debug_log(
            "H3",
            "socket_server.py:send_payload:not_in_room",
            "Sender not in room for access_code",
            {"sid": sid, "access_code": access_code},
        )
        await sio.emit("payload_error", {"message": "You are not in this room"}, to=sid)
        return

    room = room_name_from_code(access_code)
    timestamp = datetime.now(timezone.utc).isoformat()

    # If `target_sid` is defined, this is a part of a fragmented file transfer meant for only one person.
    target_sid = payload.get("target_sid")
    if target_sid:
        # Before sending, we should verify the target_sid is actually a room member
        is_target_in_room = target_sid in room_members.get(access_code, {})
        if is_target_in_room:
            _debug_log(
                "H1",
                "socket_server.py:send_payload:directed",
                f"Sending directed payload to {target_sid}",
                {
                    "sid": sid,
                    "target_sid": target_sid,
                    "access_code": access_code,
                    "room": room,
                    "type": message_type,
                },
            )
            await sio.emit(
                "new_payload",
                {
                    "access_code": access_code,
                    "from_username": from_username,
                    "type": message_type,
                    "payload": payload,
                    "timestamp": timestamp,
                },
                to=target_sid,
            )
        else:
            _debug_log(
                "H3",
                "socket_server.py:send_payload:invalid_target",
                "Target SID not in room.",
                {"sid": sid, "target": target_sid, "access_code": access_code},
            )
        return

    _debug_log(
        "H1",
        "socket_server.py:send_payload:broadcast",
        "Broadcasting new_payload to room",
        {
            "sid": sid,
            "access_code": access_code,
            "room": room,
            "type": message_type,
        },
    )

    await sio.emit(
        "new_payload",
        {
            "access_code": access_code,
            "from_username": from_username,
            "type": message_type,
            "payload": payload,
            "timestamp": timestamp,
        },
        room=room,
    )


def main() -> None:
    host = "0.0.0.0"
    port = 5000
    if len(sys.argv) >= 2:
        try:
            port = int(sys.argv[1])
        except ValueError:
            print(f"Invalid port '{sys.argv[1]}', using default {port}")

    print(
        f"[SocketServer] Starting Socket.IO server (asyncio) on http://{host}:{port}\n"
        f"  - create_room: get 16-digit access code\n"
        f"  - request_join: request to join (owner approves)\n"
        f"  - approve_join / reject_join: owner actions\n"
        f"  - remove_user: owner kicks users\n"
        f"  - send_message: text chat\n"
        f"  - send_payload: structured payloads (e.g. file fragments)"
    )
    uvicorn.run(
        app,
        host=host,
        port=port,
        log_level="warning",
        ws_max_size=200 * 1024 * 1024,
    )


if __name__ == "__main__":
    main()
