#!/usr/bin/env python3
import asyncio
import base64
import json
import os
import sys
import time
from dataclasses import dataclass
from typing import Any, Optional

import socketio

from file_sender import cleanup_staged_file, prepare_file_for_sending


@dataclass
class State:
    username: str = "anonymous"
    access_code: Optional[str] = None
    is_owner: bool = False
    pending_requests: dict[str, dict[str, Any]] = None  # sid -> request info
    members: list[dict[str, Any]] = None  # [{sid, username}, ...]
    base_dir: Optional[str] = None  # root for sent/received files
    download_dir: Optional[str] = None # directory where fully reconstructed files go
    current_chunk_index: int = -1
    pending_ack: asyncio.Event = None
    active_download_file_id: Optional[str] = None # tracks the current rebuilding option 12 ID

    def __post_init__(self):
        self.pending_requests = {}
        self.members = []
        self.pending_ack = asyncio.Event()


def print_menu():
    print("\n--- Socket.IO Room Test Client ---")
    print("1. Set username and storage directory")
    print("2. Create room (become owner)")
    print("3. Request join room (non-owner)")
    print("4. Owner: list pending join requests")
    print("5. Owner: approve join request")
    print("6. Owner: reject join request")
    print("7. Get members")
    print("8. Owner: remove user")
    print("9. Send text message")
    print("10. Show current state")
    print("11. Send file (chunked)")
    print("12. Download / Reconstruct file")
    print("13. Exit")


async def ainput(prompt: str = "") -> str:
    return await asyncio.to_thread(input, prompt)


DEBUG_LOG_PATH = "/media/dhakshinesh/New Volume/College/Year 3/Minor 1/development/tests/FileManagement/.cursor/debug-6938aa.log"


def _debug_log(hypothesis_id: str, location: str, message: str, data: dict[str, Any] | None = None, run_id: str = "pre-fix") -> None:
    """Append a single NDJSON debug entry for the client side."""
    timestamp_ms = int(time.time() * 1000)
    entry = {
        "sessionId": "6938aa",
        "id": f"log_client_{timestamp_ms}",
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
        # Never break the client on logging failures
        pass
    # endregion


async def main():
    server_url = "http://localhost:5000"
    if len(sys.argv) >= 2:
        server_url = sys.argv[1]

    state = State()
    
    # Auto-initialize from environment variables for automated testing workflow
    test_user = os.environ.get("TEST_CLIENT_USERNAME")
    test_base = os.environ.get("TEST_CLIENT_BASE_DIR")
    test_dl = os.environ.get("TEST_CLIENT_DL_DIR")
    
    if test_user:
        state.username = test_user
    if test_base:
        state.base_dir = os.path.abspath(os.path.expanduser(test_base))
        os.makedirs(os.path.join(state.base_dir, "sent"), exist_ok=True)
        os.makedirs(os.path.join(state.base_dir, "received"), exist_ok=True)
    if test_dl:
        state.download_dir = os.path.abspath(os.path.expanduser(test_dl))
        os.makedirs(state.download_dir, exist_ok=True)

    sio = socketio.AsyncClient(
        request_timeout=60,
        websocket_extra_options={"max_msg_size": 200 * 1024 * 1024},
    )

    # ---- Event handlers ----
    @sio.event
    async def connect():
        print("[Client] Connected to server.")

    @sio.event
    async def disconnect():
        print("[Client] Disconnected.")

    @sio.on("room_created")
    async def on_room_created(data):
        state.access_code = data.get("access_code")
        state.is_owner = True
        state.members = data.get("members") or []
        print(f"[Client] Room created. ACCESS CODE: {state.access_code}")
        print(f"[Client] Members: {state.members}")

    @sio.on("join_request_pending")
    async def on_join_request_pending(data):
        print(f"[Client] Join request pending: {data}")

    @sio.on("join_request")
    async def on_join_request(data):
        # owner receives this
        sid = data.get("sid")
        if sid:
            state.pending_requests[sid] = data
        print(f"[Client] JOIN REQUEST RECEIVED: {data}")

    @sio.on("join_requests")
    async def on_join_requests(data):
        print(f"[Client] Pending requests snapshot: {data}")

    @sio.on("join_requests_updated")
    async def on_join_requests_updated(data):
        # owner receives updates
        print(f"[Client] Pending requests updated: {data}")

    @sio.on("join_success")
    async def on_join_success(data):
        state.access_code = data.get("access_code")
        state.is_owner = False
        state.members = data.get("members") or []
        print(f"[Client] Join SUCCESS. access_code={state.access_code}")
        print(f"[Client] Members: {state.members}")

    @sio.on("join_rejected")
    async def on_join_rejected(data):
        print(f"[Client] Join REJECTED: {data}")

    @sio.on("members")
    async def on_members(data):
        state.members = data.get("members") or []
        print(f"[Client] Members: {state.members}")

    @sio.on("members_updated")
    async def on_members_updated(data):
        state.members = data.get("members") or []
        print(f"[Client] Members updated: {state.members}")

    @sio.on("system_message")
    async def on_system_message(data):
        print(f"[SYSTEM] {data}")

    @sio.on("new_message")
    async def on_new_message(data):
        print(f"[CHAT] {data.get('username')}: {data.get('text')}")

    @sio.on("removed_from_room")
    async def on_removed_from_room(data):
        print(f"[Client] You were removed from room: {data}")
        state.access_code = None
        state.members = []
        state.pending_requests = {}
        state.is_owner = False

    @sio.on("room_closed")
    async def on_room_closed(data):
        print(f"[Client] Room closed: {data}")
        state.access_code = None
        state.members = []
        state.pending_requests = {}
        state.is_owner = False

    @sio.on("join_error")
    async def on_join_error(data):
        print(f"[Client] join_error: {data}")

    @sio.on("approve_error")
    async def on_approve_error(data):
        print(f"[Client] approve_error: {data}")

    @sio.on("remove_error")
    async def on_remove_error(data):
        print(f"[Client] remove_error: {data}")

    @sio.on("message_error")
    async def on_message_error(data):
        print(f"[Client] message_error: {data}")

    @sio.on("members_error")
    async def on_members_error(data):
        print(f"[Client] members_error: {data}")

    @sio.on("payload_error")
    async def on_payload_error(data):
        print(f"[Client] payload_error: {data}")

    @sio.on("new_payload")
    async def on_new_payload(data):
        """
        Handle structured payloads, e.g. file fragments.

        Expected shape:
          {
            "access_code": "...",
            "from_username": "...",
            "type": "file_fragment" or "file_metadata",
            "payload": { ... },
            "timestamp": "..."
          }
        """
        message_type = data.get("type")
        payload = data.get("payload") or {}
        from_username = data.get("from_username")

        if message_type == "file_metadata":
            file_id = payload.get("file_id")
            if not (state.base_dir and file_id):
                return
            
            received_root = os.path.join(state.base_dir, "received")
            dest_dir = os.path.join(received_root, file_id)
            os.makedirs(dest_dir, exist_ok=True)
            meta_path = os.path.join(dest_dir, "metadata.json")
            
            with open(meta_path, "w", encoding="utf-8") as f:
                import json
                json.dump(payload, f, indent=2)
            
            print(f"[Client] Saved metadata for file from {from_username} to {meta_path}")
            return
            
        elif message_type == "file_fragment":
            file_id = payload.get("file_id")
            file_name = payload.get("file_name") or "unnamed"
            b64 = payload.get("data_b64")
            if not (state.base_dir and file_id and b64):
                msg = "Received file fragment but storage directory or data missing."
                print(f"[Client] {msg}")
                _debug_log(
                    "H4",
                    "socket_test_client.py:on_new_payload:missing_state",
                    msg,
                    {"base_dir": state.base_dir, "file_id": file_id, "has_b64": bool(b64)},
                )
                return
            try:
                raw = base64.b64decode(b64.encode("ascii"))
            except Exception as exc:  # noqa: BLE001
                print(f"[Client] Failed to decode file fragment: {exc}")
                _debug_log(
                    "H4",
                    "socket_test_client.py:on_new_payload:decode_failed",
                    "Failed to decode file fragment",
                    {"error": str(exc)},
                )
                return

            if state.active_download_file_id == file_id and state.download_dir:
                dest_dir = os.path.join(state.download_dir, f"temp_download_{file_id}")
            else:
                received_root = os.path.join(state.base_dir, "received")
                dest_dir = os.path.join(received_root, file_id)
                
            os.makedirs(dest_dir, exist_ok=True)
            # We save each fragment separately using its chunk_index.
            # This avoids creating padded 0-byte sparse files when a peer only receives chunk N.
            chunk_index = payload.get("chunk_index", 0)
            total_chunks = payload.get("total_chunks", 1)
            chunk_filename = f"chunk_{chunk_index:06d}.bin"
            dest_path = os.path.join(dest_dir, chunk_filename)
            
            with open(dest_path, "wb") as f:
                f.write(raw)

            _debug_log(
                "H4",
                "socket_test_client.py:on_new_payload:stored_fragment",
                "Stored received file fragment",
                {"file_id": file_id, "dest_path": dest_path, "bytes": len(raw)},
            )

            print(
                f"[Client] Stored file fragment from {from_username} "
                f"({chunk_index+1}/{total_chunks}) "
                f"for file_id={file_id} at {dest_path}"
            )
            
            # Send Acknowledgment back to sender
            sender_sid = next((m.get("sid") for m in state.members if m.get("username") == from_username), None)
            ack_envelope = {
                "access_code": data.get("access_code"),
                "from_username": state.username,
                "type": "fragment_ack",
                "payload": {
                    "chunk_index": chunk_index,
                },
            }
            if sender_sid:
                ack_envelope["payload"]["target_sid"] = sender_sid
                
            # Emit directly via the server (the server send_payload route respects target_sid)
            await sio.emit("send_payload", ack_envelope)
                
        elif message_type == "fragment_ack":
            ack_chunk_index = payload.get("chunk_index")
            if ack_chunk_index == state.current_chunk_index:
                state.pending_ack.set()
                
        elif message_type == "request_chunks":
            req_file_id = payload.get("file_id")
            req_chunks = payload.get("missing_chunks", [])
            
            # Look in our own received/ dir to see if we have these chunks
            if state.base_dir and req_file_id:
                received_root = os.path.join(state.base_dir, "received")
                dir_path = os.path.join(received_root, req_file_id)
                if os.path.exists(dir_path):
                    for chunk_idx in req_chunks:
                        chunk_path = os.path.join(dir_path, f"chunk_{chunk_idx:06d}.bin")
                        if os.path.exists(chunk_path):
                            try:
                                with open(chunk_path, "rb") as f:
                                    raw_data = f.read()
                                data_b64 = base64.b64encode(raw_data).decode("ascii")
                                
                                # Send back a standard file_fragment
                                # Wait a little so we don't spam the server
                                await asyncio.sleep(0.1)
                                
                                # We need to target the requester
                                requester_username = data.get("from_username")
                                requester_sid = next((m.get("sid") for m in state.members if m.get("username") == requester_username), None)
                                
                                if requester_sid:
                                    response_envelope = {
                                        "access_code": data.get("access_code"),
                                        "from_username": state.username,
                                        "type": "file_fragment",
                                        "target_sid": requester_sid,
                                        "payload": {
                                            "file_id": req_file_id,
                                            "chunk_index": chunk_idx,
                                            "data_b64": data_b64,
                                        }
                                    }
                                    await sio.emit("send_payload", response_envelope)
                            except Exception as e:
                                print(f"[Client] Failed to serve requested chunk {chunk_idx}: {e}")
            
        else:
            print(f"[Client] Unhandled payload type '{message_type}': {data}")

    # ---- Connect ----
    print(f"[Client] Connecting to {server_url} ...")
    await sio.connect(server_url, transports=["websocket", "polling"])

    try:
        while True:
            print_menu()
            choice = (await ainput("Choose option: ")).strip()

            if choice == "1":
                state.username = (await ainput("Username: ")).strip() or state.username
                base_dir = (await ainput("Storage directory for sent/received files: ")).strip()
                dl_dir = (await ainput("Directory for fully reconstructed downloads: ")).strip()
                
                if base_dir:
                    state.base_dir = os.path.abspath(os.path.expanduser(base_dir))
                    os.makedirs(os.path.join(state.base_dir, "sent"), exist_ok=True)
                    os.makedirs(os.path.join(state.base_dir, "received"), exist_ok=True)
                if dl_dir:
                    state.download_dir = os.path.abspath(os.path.expanduser(dl_dir))
                    os.makedirs(state.download_dir, exist_ok=True)
                    
                print(
                    f"[Client] username={state.username}, "
                    f"base_dir={state.base_dir or '(not set)'}, "
                    f"download_dir={state.download_dir or '(not set)'}"
                )

            elif choice == "2":
                await sio.emit("create_room", {"username": state.username})

            elif choice == "3":
                code = (await ainput("Access code (16 digits): ")).strip()
                state.access_code = code or state.access_code
                await sio.emit(
                    "request_join",
                    {"access_code": state.access_code, "username": state.username},
                )

            elif choice == "4":
                if not state.is_owner or not state.access_code:
                    print("[Client] You must be the room owner with an access_code.")
                    continue
                if state.pending_requests:
                    print("[Client] Pending requests (local cache):")
                    for sid, req in state.pending_requests.items():
                        print(f"  sid={sid} username={req.get('username')} requested_at={req.get('requested_at')}")
                else:
                    print("[Client] No cached requests yet. You can also fetch from server:")
                await sio.emit("get_join_requests", {"access_code": state.access_code})

            elif choice == "5":
                if not state.is_owner or not state.access_code:
                    print("[Client] You must be the room owner with an access_code.")
                    continue
                requester_sid = (await ainput("Requester sid to approve: ")).strip()
                await sio.emit(
                    "approve_join",
                    {"access_code": state.access_code, "requester_sid": requester_sid},
                )
                state.pending_requests.pop(requester_sid, None)

            elif choice == "6":
                if not state.is_owner or not state.access_code:
                    print("[Client] You must be the room owner with an access_code.")
                    continue
                requester_sid = (await ainput("Requester sid to reject: ")).strip()
                await sio.emit(
                    "reject_join",
                    {"access_code": state.access_code, "requester_sid": requester_sid},
                )
                state.pending_requests.pop(requester_sid, None)

            elif choice == "7":
                if not state.access_code:
                    print("[Client] Set/join a room first (need access_code).")
                    continue
                await sio.emit("get_members", {"access_code": state.access_code})

            elif choice == "8":
                if not state.is_owner or not state.access_code:
                    print("[Client] You must be the room owner with an access_code.")
                    continue
                target_sid = (await ainput("Target member sid to remove: ")).strip()
                await sio.emit(
                    "remove_user",
                    {"access_code": state.access_code, "target_sid": target_sid},
                )

            elif choice == "9":
                if not state.access_code:
                    print("[Client] Join a room first (need access_code).")
                    continue
                text = await ainput("Message text: ")
                await sio.emit(
                    "send_message",
                    {
                        "access_code": state.access_code,
                        "username": state.username,
                        "text": text,
                    },
                )

            elif choice == "10":
                print(
                    {
                        "username": state.username,
                        "access_code": state.access_code,
                        "is_owner": state.is_owner,
                        "pending_requests_count": len(state.pending_requests),
                        "members": state.members,
                    }
                )

            elif choice == "11":
                if not state.access_code:
                    print("[Client] Join a room first (need access_code).")
                    continue
                if not state.base_dir:
                    print("[Client] Set storage directory first (option 1).")
                    continue
                file_path = (await ainput("Path of file to send: ")).strip()
                if not file_path:
                    print("[Client] No file path entered.")
                    continue
                try:
                    sent_root = os.path.join(state.base_dir, "sent")
                    
                    # Ensure we have the latest room members before chunking
                    await sio.emit("get_members", {"access_code": state.access_code})
                    await asyncio.sleep(0.5) # Wait for on_members_list to update state.members

                    # Reorganize members so the sender is at index 0
                    # This ensures the new chunking math distributes round-robin starting with the sender
                    my_sid = sio.get_sid()
                    other_members = [m for m in state.members if m.get("sid") != my_sid]
                    me = next((m for m in state.members if m.get("sid") == my_sid), {"sid": my_sid, "username": state.username})
                    pool_members = [me] + other_members

                    prepared = prepare_file_for_sending(file_path, sent_root, pool_members)
                except FileNotFoundError as exc:
                    print(f"[Client] {exc}")
                    continue
                _debug_log(
                    "H2",
                    "socket_test_client.py:send_file:prepared",
                    "Prepared file for sending",
                    {
                        "file_id": prepared.file_id,
                        "file_name": prepared.file_name,
                        "total_chunks": prepared.total_chunks,
                        "staging_dir": prepared.staging_dir,
                    },
                )
                print(
                    f"[Client] Prepared file '{prepared.file_name}' "
                    f"({prepared.total_chunks} chunks, id={prepared.file_id})"
                )
                # Send file metadata to ALL peers in the room first
                metadata_envelope = {
                    "access_code": state.access_code,
                    "from_username": state.username,
                    "type": "file_metadata",
                    "payload": {
                        "file_id": prepared.file_id,
                        "file_name": prepared.file_name,
                        "file_extension": prepared.file_extension,
                        "size_bytes": prepared.size_bytes,
                        "chunk_size": prepared.chunk_size,
                        "total_chunks": prepared.total_chunks,
                        "pool_size": prepared.pool_size,
                        "is_raid6": prepared.is_raid6,
                        "k_data": prepared.k_data,
                        "m_total": prepared.m_total,
                        "total_stripes": prepared.total_stripes,
                        "is_encrypted": getattr(prepared, 'is_encrypted', False),
                        "chunk_map": [
                            {
                                "index": c.index, 
                                "byte_offset": c.byte_offset, 
                                "size": c.size, 
                                "target_sid": c.target_sid,
                                "target_username": c.target_username,
                                "stripe_id": c.stripe_id,
                                "stripe_block_index": c.stripe_block_index
                            } for c in prepared.chunks
                        ]
                    },
                }
                
                try:
                    await sio.emit("send_payload", metadata_envelope)
                    await asyncio.sleep(0.1)
                except Exception as meta_exc:
                    print(f"[Client] Failed to broadcast metadata: {meta_exc}")
                    cleanup_staged_file(prepared)
                    continue

                if prepared.total_chunks == 0:
                    print(f"[Client] File < 8MB, storing locally in {prepared.staging_dir}. (Metadata broadcasted)")
                    continue

                transfer_aborted = False
                try:
                    for i, chunk in enumerate(prepared.chunks):
                        if transfer_aborted:
                            break
                        
                        # For chunks destined to the sender itself, skip network entirely
                        if chunk.target_username == state.username:
                            try:
                                import shutil
                                local_recv_dir = os.path.join(str(state.base_dir), "received", prepared.file_id)
                                os.makedirs(local_recv_dir, exist_ok=True)
                                dest_path = os.path.join(local_recv_dir, f"chunk_{chunk.index:06d}.bin")
                                shutil.copyfile(chunk.local_path, dest_path)
                                
                                progress_pct = int(((i + 1) / prepared.total_chunks) * 100)
                                bar_filled = int(((i + 1) / prepared.total_chunks) * 20)
                                bar = "#" * bar_filled + "-" * (20 - bar_filled)
                                print(f"\r[Client] Sending... [{bar}] {progress_pct}% "
                                      f"({i+1}/{prepared.total_chunks}) "
                                      f"--> {chunk.target_username or 'Unknown'} (Self)", end="")
                                sys.stdout.flush()
                                await asyncio.sleep(0.01)
                            except Exception as e:
                                print(f"\n[Client] Failed to send chunk {chunk.index} to self: {e}")
                                transfer_aborted = True
                            continue

                        # Read and encode the 8MB chunk directly before network transmission to avoid memory leaks
                        try:
                            with open(chunk.local_path, "rb") as f:
                                raw_data = f.read()
                            data_b64 = base64.b64encode(raw_data).decode("ascii")
                        except Exception as e:
                            print(f"\n[Client] Failed to read chunk data for {chunk.index}: {e}")
                            transfer_aborted = True
                            continue
                            
                        # Shallow copy to add the volatile large base64 string
                        payload_data = dict(chunk.actual_message)
                        payload_data["data_b64"] = data_b64
                        
                        envelope = {
                            "access_code": state.access_code,
                            "from_username": state.username,
                            "type": "file_fragment",
                            "payload": payload_data,
                        }

                        # Network transmission with up to 3 retries
                        state.current_chunk_index = chunk.index
                        attempts = 3
                        for attempt in range(attempts):
                            state.pending_ack.clear()
                            try:
                                await sio.emit("send_payload", envelope)
                                
                                progress_pct = int(((i + 1) / prepared.total_chunks) * 100)
                                bar_filled = int(((i + 1) / prepared.total_chunks) * 20)
                                bar = "#" * bar_filled + "-" * (20 - bar_filled)
                                
                                status_msg = f"Try {attempt+1}/{attempts}" if attempt > 0 else ""
                                print(f"\r[Client] Sending... [{bar}] {progress_pct}% "
                                      f"({i+1}/{prepared.total_chunks}) "
                                      f"--> {chunk.target_username or 'Unknown'} {status_msg}", end="")
                                sys.stdout.flush()

                                # Wait up to 30 seconds for the receiver's acknowledgment
                                await asyncio.wait_for(state.pending_ack.wait(), timeout=30.0)
                                break  # Success
                            except asyncio.TimeoutError:
                                if attempt == attempts - 1:
                                    print(f"\n[Client] Chunk {chunk.index} to {chunk.target_username} timed out after 3 attempts. Aborting transfer.")
                                    transfer_aborted = True
                                    break
                                else:
                                    await asyncio.sleep(1) # Wait before retry
                            except Exception as e:
                                print(f"\n[Client] Failed to send chunk {chunk.index}: {e}")
                                transfer_aborted = True
                                break
                finally:
                    cleanup_staged_file(prepared)
                    
                if transfer_aborted:
                    print("\n[Client] File NOT sent successfully (some chunks failed).")
                    _debug_log(
                        "H2",
                        "socket_test_client.py:send_file:failed",
                        "File send failed due to network errors or timeouts.",
                        {"file_id": prepared.file_id},
                    )
                else:
                    print(f"\n[Client] File successfully distributed! ({prepared.total_chunks} chunk(s))")
                    
                    print("\n--- Distribution Insights ---")
                    if getattr(prepared, 'is_raid6', False):
                        total_size = prepared.size_bytes
                        k_data = prepared.k_data
                        m_total = prepared.m_total
                        
                        # Calculate space saving per user on average
                        # User footprint is total_stripes * chunk_size
                        user_footprint = prepared.total_stripes * prepared.chunk_size
                        space_saved = total_size - user_footprint
                        saved_pct = (space_saved / total_size * 100) if total_size > 0 else 0
                        
                        fault_tolerance = m_total - k_data
                        
                        print(f" • Architecture: RAID 6 (Erasure Coding)")
                        print(f" • Minimum users required to reconstruct: {k_data}")
                        print(f" • System fault tolerance: Can lose {fault_tolerance} users without data loss")
                        if space_saved > 0:
                            print(f" • Local space saved per user: {space_saved / (1024*1024):.2f} MB ({saved_pct:.1f}%)")
                        print(f" • Total network footprint: {(prepared.total_chunks * prepared.chunk_size)/(1024*1024):.2f} MB")
                    else:
                        print(f" • Architecture: Standard Round-Robin Chunking (No redundancy)")
                        print(f" • Minimum users required to reconstruct: {prepared.pool_size} (All chunks needed)")
                        if prepared.pool_size > 1:
                            avg_footprint = prepared.size_bytes / prepared.pool_size
                            saved_pct = ((prepared.size_bytes - avg_footprint) / prepared.size_bytes * 100) if prepared.size_bytes > 0 else 0
                            print(f" • Average local space saved per user: {(prepared.size_bytes - avg_footprint)/(1024*1024):.2f} MB ({saved_pct:.1f}%)")
                    
                    if getattr(prepared, 'is_encrypted', False):
                        b64_key = base64.b64encode(prepared.encryption_key).decode('utf-8')
                        print("\n==================================================")
                        print(" 🔒 ZERO-KNOWLEDGE ENCRYPTION ACTIVE")
                        print("==================================================")
                        print("   The file has been AES-256-GCM encrypted.")
                        print("   Keep this key to reconstruct the file:")
                        print(f"   Key: \033[91m\033[1m{b64_key}\033[0m")
                        print("   (Do not lose this key, it is NOT stored on the network!)")
                        print("==================================================\n")
                    
                    print("-----------------------------\n")

                    _debug_log(
                        "H2",
                        "socket_test_client.py:send_file:success",
                        "File send completed (all chunks queued and acked)",
                        {"file_id": prepared.file_id, "total_chunks": prepared.total_chunks},
                    )

            elif choice == "12":
                if not state.base_dir or not state.download_dir:
                    print("[Client] Set storage and download directories first (option 1).")
                    continue
                
                received_root = os.path.join(state.base_dir, "received")
                if not os.path.exists(received_root):
                    print("[Client] No received files found.")
                    continue
                
                catalogue = []
                # Scan for metadata files
                for item in os.listdir(received_root):
                    dir_path = os.path.join(received_root, item)
                    if os.path.isdir(dir_path):
                        meta_path = os.path.join(dir_path, "metadata.json")
                        if os.path.exists(meta_path):
                            try:
                                with open(meta_path, "r") as f:
                                    meta = json.load(f)
                                catalogue.append((item, meta))
                            except Exception as e:
                                print(f"[Client] Error reading metadata for {item}: {e}")
                
                if not catalogue:
                    print("[Client] No downloadable files found in catalogue.")
                    continue
                
                print("\n--- Downloadable Files ---")
                for idx, (file_id, meta) in enumerate(catalogue):
                    print(f"{idx + 1}. {meta.get('file_name', 'Unknown')} "
                          f"({meta.get('size_bytes', 0) / (1024*1024):.2f} MB) - ID: {file_id}")
                print("0. Cancel")
                
                try:
                    sel = int((await ainput("Select file to download (number): ")).strip())
                    if sel == 0:
                        continue
                    if sel < 1 or sel > len(catalogue):
                        print("[Client] Invalid selection.")
                        continue
                except ValueError:
                    print("[Client] Invalid input.")
                    continue
                
                file_id, meta = catalogue[sel - 1]
                file_name = meta.get("file_name", "downloaded_file")
                total_chunks = meta.get("total_chunks", 0)
                is_raid6 = meta.get("is_raid6", False)
                k_data = meta.get("k_data", 1)
                m_total = meta.get("m_total", 1)
                total_stripes = meta.get("total_stripes", 1)
                original_size = meta.get("size_bytes", 0)
                is_encrypted = meta.get("is_encrypted", False)
                
                aesgcm = None
                if is_encrypted:
                    try:
                        from cryptography.hazmat.primitives.ciphers.aead import AESGCM
                        key_b64 = await ainput("\n[Client] Enter AES-256 Decryption Key for this file: ")
                        key_bytes = base64.b64decode(key_b64.strip())
                        if len(key_bytes) != 32:
                            print("[Client] Invalid key length! AES-256 requires exactly a 32-byte key.")
                            continue
                        aesgcm = AESGCM(key_bytes)
                    except Exception as e:
                        print(f"[Client] Invalid key format: {e}")
                        continue
                
                # Check for missing chunks locally
                dir_path = os.path.join(received_root, file_id)
                missing_chunks = []
                for i in range(total_chunks):
                    chunk_path = os.path.join(dir_path, f"chunk_{i:06d}.bin")
                    if not os.path.exists(chunk_path):
                        missing_chunks.append(i)

                chunks_to_fetch = []
                if is_raid6:
                    for s in range(total_stripes):
                        stripe_available = []
                        stripe_missing = []
                        for b in range(m_total):
                            chunk_idx = s * m_total + b
                            if chunk_idx not in missing_chunks:
                                stripe_available.append(b)
                            else:
                                stripe_missing.append(chunk_idx)
                        if len(stripe_available) < k_data:
                            # Fetch just enough to reconstruct the stripe
                            needed = k_data - len(stripe_available)
                            chunks_to_fetch.extend(stripe_missing[:needed])
                else:
                    chunks_to_fetch = missing_chunks
                
                # Set state so on_new_payload knows where to route incoming chunks for this file
                state.active_download_file_id = file_id
                temp_dir = os.path.join(str(state.download_dir), f"temp_download_{file_id}")
                
                try:
                    if chunks_to_fetch:
                        print(f"[Client] Missing required chunks. Need to fetch {len(chunks_to_fetch)} chunks: {chunks_to_fetch[:5]}...")
                        print("[Client] Requesting missing fragments from the network sequentially...")
                        
                        abort_reconstruction = False
                        for i, c_idx in enumerate(chunks_to_fetch):
                            print(f"\r[Client] Requesting chunk {c_idx} from peers ({i+1}/{len(chunks_to_fetch)})...", end="")
                            sys.stdout.flush()
                            req_envelope = {
                                "access_code": state.access_code,
                                "from_username": state.username,
                                "type": "request_chunks",
                                "payload": {
                                    "file_id": file_id,
                                    "missing_chunks": [c_idx]
                                }
                            }
                            
                            try:
                                # Broadcast the request for this specific chunk
                                await sio.emit("send_payload", req_envelope)
                            except Exception as e:
                                print(f"\n[Client] Failed to request chunk {c_idx}: {e}")
                                abort_reconstruction = True
                                break
                                
                            # Wait for this chunk to arrive via on_new_payload (which will route it to temp_dir)
                            wait_time = 0
                            c_path = os.path.join(temp_dir, f"chunk_{c_idx:06d}.bin")
                            while not os.path.exists(c_path) and wait_time < 30:
                                await asyncio.sleep(1)
                                wait_time += 1
                                
                            if not os.path.exists(c_path):
                                print(f"\n[Client] Timeout waiting for chunk {c_idx}. Aborting reconstruction.")
                                abort_reconstruction = True
                                break
                        print("") # new line after loop
                        
                        if abort_reconstruction:
                            continue
                    
                    # Reconstruct file
                    out_path = os.path.join(str(state.download_dir), file_name)
                    
                    if is_raid6:
                        import zfec
                        dec = zfec.Decoder(k_data, m_total)
                        print(f"[Client] Decoding RAID 6 stripes into {out_path}...")
                        try:
                            bytes_written = 0
                            with open(out_path, "wb") as out_f:
                                for s in range(total_stripes):
                                    blocks = []
                                    indices = []
                                    for b in range(m_total):
                                        chunk_idx = s * m_total + b
                                        chunk_filename = f"chunk_{chunk_idx:06d}.bin"
                                        temp_path = os.path.join(temp_dir, chunk_filename)
                                        archive_path = os.path.join(dir_path, chunk_filename)
                                        read_path = temp_path if os.path.exists(temp_path) else archive_path
                                        if os.path.exists(read_path):
                                            with open(read_path, "rb") as in_f:
                                                blocks.append(in_f.read())
                                            indices.append(b)
                                            if len(blocks) == k_data:
                                                break
                                    
                                    if len(blocks) < k_data:
                                        raise Exception(f"Not enough blocks locally for stripe {s}")
                                    
                                    data_blocks = dec.decode(blocks, indices)
                                    
                                    for data_b in data_blocks:
                                        if aesgcm:
                                            nonce = data_b[:12]
                                            cipher_data = data_b[12:]
                                            try:
                                                data_b = aesgcm.decrypt(nonce, cipher_data, None)
                                            except Exception as e:
                                                raise Exception("Decryption failed. The key may be incorrect or data altered.")
                                                
                                        to_write = len(data_b)
                                        if bytes_written + to_write > original_size:
                                            to_write = original_size - bytes_written
                                        if to_write > 0:
                                            out_f.write(data_b[:to_write])
                                            bytes_written += to_write
                            print(f"[Client] Successfully reconstructed RAID 6 file: {file_name}")
                        except Exception as e:
                            print(f"[Client] Failed to reconstruct RAID 6 file: {e}")
                    else:
                        print(f"[Client] Assembling {total_chunks} chunks into {out_path}...")
                        try:
                            with open(out_path, "wb") as out_f:
                                for i in range(total_chunks):
                                    chunk_filename = f"chunk_{i:06d}.bin"
                                    
                                    # Check temp sandbox first (freshly downloaded pieces)
                                    temp_path = os.path.join(temp_dir, chunk_filename)
                                    archive_path = os.path.join(dir_path, chunk_filename)
                                    
                                    read_path = temp_path if os.path.exists(temp_path) else archive_path
                                    
                                    with open(read_path, "rb") as in_f:
                                        data_b = in_f.read()
                                        if aesgcm:
                                            nonce = data_b[:12]
                                            cipher_data = data_b[12:]
                                            try:
                                                data_b = aesgcm.decrypt(nonce, cipher_data, None)
                                            except Exception as e:
                                                raise Exception("Decryption failed. The key may be incorrect or data altered.")
                                        out_f.write(data_b)
                            print(f"[Client] Successfully reconstructed: {file_name}")
                        except Exception as e:
                            print(f"[Client] Failed to reconstruct file: {e}")
                finally:
                    state.active_download_file_id = None
                    if os.path.exists(temp_dir):
                        import shutil
                        shutil.rmtree(temp_dir, ignore_errors=True)

            elif choice == "13":
                print("[Client] Exiting.")
                break
            else:
                print("[Client] Invalid option.")
    finally:
        await sio.disconnect()


if __name__ == "__main__":
    asyncio.run(main())