#!/usr/bin/env python3
"""
File sender utilities.

Uses the chunking and metadata logic from main.py to:
- inspect a file
- split it into chunks
- write those chunks as intermediate files under a staging directory
- prepare structured payloads suitable for sending over Socket.IO

Actual network sending and retry logic is implemented by socket_test_client.py.
"""

from __future__ import annotations

import base64
import os
import uuid
from dataclasses import dataclass
from typing import Any, Dict, List, Tuple


@dataclass
class PreparedChunk:
    """Represents a chunk ready to be sent to peers."""

    index: int
    byte_offset: int
    size: int
    local_path: str
    target_sid: str | None
    target_username: str | None
    actual_message: Dict[str, Any]


@dataclass
class PreparedFile:
    """Metadata and chunk list for an outgoing file."""

    file_id: str
    file_name: str
    file_extension: str
    size_bytes: int
    chunk_size: int
    total_chunks: int
    pool_size: int
    staging_dir: str
    chunks: List[PreparedChunk]


def _ensure_directory(path: str) -> None:
    os.makedirs(path, exist_ok=True)


def extract_file_info_local(file_path: str) -> dict[str, Any] | None:
    """Standalone file info extractor for file_sender.py."""
    path = os.path.abspath(os.path.expanduser(file_path))
    if not os.path.isfile(path):
        return None
    name = os.path.basename(path)
    try:
        size = os.path.getsize(path)
    except OSError:
        return None
    _, ext = os.path.splitext(name)
    ext = ext.lstrip(".").lower() if ext else ""
    return {"path": path, "name": name, "size_bytes": size, "extension": ext}


def prepare_file_for_sending(
    file_path: str, staging_root: str, members: List[Dict[str, str]] | None = None
) -> PreparedFile:
    """
    Split a file into chunks up to 8MB.
    
    - If file < 8MB, it creates exactly 1 chunk holding the entire file.
    - If file > 8MB, it calculates ceil(size / 8MB) chunks.
    - Chunks are distributed round-robin across `members` starting at index 0.
      (Assuming the sender passes themselves as members[0]).
    """
    info = extract_file_info_local(file_path)
    if info is None:
        raise FileNotFoundError(f"File not found or unreadable: {file_path}")

    file_id = str(uuid.uuid4())
    size_bytes = int(info["size_bytes"])
    
    CHUNK_MAX = 8 * 1024 * 1024  # 8MB limit
    
    import math
    if size_bytes == 0:
        total_chunks = 0
    else:
        total_chunks = math.ceil(size_bytes / CHUNK_MAX)
        if total_chunks == 0 and size_bytes > 0:
            total_chunks = 1  # File < 8MB is 1 chunk

    # Staging directory for this file's chunks
    staging_dir = os.path.join(staging_root, file_id)
    _ensure_directory(staging_dir)

    prepared_chunks: List[PreparedChunk] = []
    if members is None:
        members = []

    if total_chunks > 0:
        # Pre-calculate contiguous block assignments
        user_count = len(members) if members else 1
        base_chunks_per_user = total_chunks // user_count
        remainder_chunks = total_chunks % user_count
        
        # This will hold the assigned user index for each chunk
        chunk_to_user_idx = []
        for u in range(user_count):
            # The first 'remainder' users get base+1 chunks, the rest get base
            alloc = base_chunks_per_user + (1 if u < remainder_chunks else 0)
            chunk_to_user_idx.extend([u] * alloc)
        
        with open(info["path"], "rb") as src:
            for chunk_id in range(total_chunks):
                byte_offset = chunk_id * CHUNK_MAX
                chunk_size = min(CHUNK_MAX, size_bytes - byte_offset)
                
                src.seek(byte_offset)
                data = src.read(chunk_size)

                chunk_filename = f"chunk_{chunk_id:06d}.bin"
                chunk_path = os.path.join(staging_dir, chunk_filename)
                with open(chunk_path, "wb") as cf:
                    cf.write(data)

                target_sid = None
                target_username = None
                if members:
                    u_idx = chunk_to_user_idx[chunk_id]
                    target_member = members[u_idx]
                    target_sid = target_member.get("sid")
                    target_username = target_member.get("username")

                actual_message: Dict[str, Any] = {
                    "file_id": file_id,
                    "target_sid": target_sid,
                    "target_username": target_username,
                    "file_name": info["name"],
                    "file_extension": info["extension"],
                    "total_chunks": total_chunks,
                    "chunk_index": chunk_id,
                    "byte_offset": byte_offset,
                    "chunk_size": chunk_size,
                }

                prepared_chunks.append(
                    PreparedChunk(
                        index=chunk_id,
                        byte_offset=byte_offset,
                        size=chunk_size,
                        local_path=chunk_path,
                        target_sid=target_sid,
                        target_username=target_username,
                        actual_message=actual_message,
                    )
                )

    return PreparedFile(
        file_id=file_id,
        file_name=info["name"],
        file_extension=info["extension"],
        size_bytes=size_bytes,
        chunk_size=CHUNK_MAX,  # Max allowed chunk size
        total_chunks=total_chunks,
        pool_size=len(members) if members else 1,
        staging_dir=staging_dir,
        chunks=prepared_chunks,
    )


def cleanup_staged_file(prepared: PreparedFile) -> None:
    """
    Delete all staged chunk files and the staging directory for a PreparedFile.
    This is used after a send attempt (success or failure) to avoid leftover
    partial chunks on disk.
    """
    for chunk in prepared.chunks:
        try:
            if os.path.exists(chunk.local_path):
                os.remove(chunk.local_path)
        except OSError:
            # Best-effort cleanup; ignore individual failures
            pass
    try:
        if os.path.isdir(prepared.staging_dir):
            # Only remove if directory is empty
            if not os.listdir(prepared.staging_dir):
                os.rmdir(prepared.staging_dir)
    except OSError:
        pass

