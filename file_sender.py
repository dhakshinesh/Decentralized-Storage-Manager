#!/usr/bin/env python3
"""
File sender utilities.

Uses the chunking and metadata logic from main.py to:
- inspect a file
- split it into chunks
- write those chunks as intermediate files under a staging directory
- prepare structured payloads suitable for sending over Socket.IO (with RAID 6 support)

Actual network sending and retry logic is implemented by socket_test_client.py.
"""

from __future__ import annotations

import base64
import math
import os
import uuid
from dataclasses import dataclass
from typing import Any, Dict, List, Tuple

from cryptography.hazmat.primitives.ciphers.aead import AESGCM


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
    stripe_id: int = 0
    stripe_block_index: int = 0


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
    is_raid6: bool = False
    k_data: int = 1
    m_total: int = 1
    total_stripes: int = 1
    is_encrypted: bool = False
    encryption_key: bytes = b""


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
    
    - If members >= 4, use RAID 6 logic via zfec: 
      Treat members as disks, splitting file into K=N-2 Data chunks and 2 Parity chunks per stripe.
    - If members < 4, fall back to simple round robin chunking.
    """
    info = extract_file_info_local(file_path)
    if info is None:
        raise FileNotFoundError(f"File not found or unreadable: {file_path}")

    file_id = str(uuid.uuid4())
    size_bytes = int(info["size_bytes"])
    
    CHUNK_MAX = 8 * 1024 * 1024  # 8MB limit
    
    if members is None:
        members = []
        
    num_members = len(members)
    
    # Check for RAID 6 requirements
    # "Where each user will be treated as a disk. In RAID 6 there is a necessity of 4 minimum drives"
    is_raid6 = False
    k_data = 1
    m_total = num_members if num_members > 0 else 1
    total_stripes = 1
    
    if num_members >= 4:
        # zfec library required
        # If zfec is unavailable, we would crash here normally, but let's assume it's installed as per requirements.
        import zfec
        is_raid6 = True
        k_data = num_members - 2
        m_total = num_members
    
    # Staging directory for this file's chunks
    staging_dir = os.path.join(staging_root, file_id)
    _ensure_directory(staging_dir)

    prepared_chunks: List[PreparedChunk] = []
    
    # Generate Encryption Key
    file_key = os.urandom(32)
    aesgcm = AESGCM(file_key)
    MAC_OVERHEAD = 28 # 12 bytes nonce + 16 bytes tag

    if is_raid6:
        import zfec
        stripe_data_size = k_data * CHUNK_MAX
        if size_bytes == 0:
            total_stripes = 0
            total_chunks = 0
        else:
            total_stripes = math.ceil(size_bytes / stripe_data_size)
            total_chunks = total_stripes * m_total
            
        enc = zfec.Encoder(k_data, m_total)
        
        if total_chunks > 0:
            with open(info["path"], "rb") as src:
                for stripe_id in range(total_stripes):
                    base_byte_offset = stripe_id * stripe_data_size
                    
                    stripe_blocks = []
                    for k_idx in range(k_data):
                        data = src.read(CHUNK_MAX)
                        # Zero padding if needed
                        if len(data) < CHUNK_MAX:
                            data += b'\x00' * (CHUNK_MAX - len(data))
                            
                        # Encrypt block
                        nonce = os.urandom(12)
                        cipher_data = aesgcm.encrypt(nonce, data, None)
                        stripe_blocks.append(nonce + cipher_data)
                        
                    # erasure coding
                    encoded_blocks = enc.encode(stripe_blocks)
                    
                    # distribute
                    for block_idx in range(m_total):
                        chunk_id = stripe_id * m_total + block_idx
                        chunk_filename = f"chunk_{chunk_id:06d}.bin"
                        chunk_path = os.path.join(staging_dir, chunk_filename)
                        
                        encoded_payload = encoded_blocks[block_idx]
                        final_size = len(encoded_payload)
                        
                        with open(chunk_path, "wb") as cf:
                            cf.write(encoded_payload)
                            
                        target_member = members[block_idx]
                        target_sid = target_member.get("sid")
                        target_username = target_member.get("username")
                        
                        b_off = base_byte_offset + (block_idx * CHUNK_MAX) if block_idx < k_data else base_byte_offset
                        
                        actual_message = {
                            "file_id": file_id,
                            "target_sid": target_sid,
                            "target_username": target_username,
                            "file_name": info["name"],
                            "file_extension": info["extension"],
                            "total_chunks": total_chunks,
                            "chunk_index": chunk_id,
                            "byte_offset": b_off,
                            "chunk_size": final_size,
                            "stripe_id": stripe_id,
                            "stripe_block_index": block_idx,
                            "is_parity": block_idx >= k_data,
                        }

                        prepared_chunks.append(
                            PreparedChunk(
                                index=chunk_id,
                                byte_offset=b_off,
                                size=final_size,
                                local_path=chunk_path,
                                target_sid=target_sid,
                                target_username=target_username,
                                actual_message=actual_message,
                                stripe_id=stripe_id,
                                stripe_block_index=block_idx,
                            )
                        )
    else:
        # standard fallback logic
        if size_bytes == 0:
            total_chunks = 0
        else:
            total_chunks = math.ceil(size_bytes / CHUNK_MAX)
            if total_chunks == 0 and size_bytes > 0:
                total_chunks = 1  # File < 8MB is 1 chunk

        if total_chunks > 0:
            user_count = len(members) if members else 1
            base_chunks_per_user = total_chunks // user_count
            remainder_chunks = total_chunks % user_count
            
            chunk_to_user_idx = []
            for u in range(user_count):
                alloc = base_chunks_per_user + (1 if u < remainder_chunks else 0)
                chunk_to_user_idx.extend([u] * alloc)
            
            with open(info["path"], "rb") as src:
                for chunk_id in range(total_chunks):
                    byte_offset = chunk_id * CHUNK_MAX
                    chunk_size = min(CHUNK_MAX, size_bytes - byte_offset)
                    
                    src.seek(byte_offset)
                    data = src.read(chunk_size)
                    
                    nonce = os.urandom(12)
                    cipher_data = aesgcm.encrypt(nonce, data, None)
                    payload_data = nonce + cipher_data
                    final_size = len(payload_data)

                    chunk_filename = f"chunk_{chunk_id:06d}.bin"
                    chunk_path = os.path.join(staging_dir, chunk_filename)
                    with open(chunk_path, "wb") as cf:
                        cf.write(payload_data)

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
                        "chunk_size": final_size,
                    }

                    prepared_chunks.append(
                        PreparedChunk(
                            index=chunk_id,
                            byte_offset=byte_offset,
                            size=final_size,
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
        chunk_size=CHUNK_MAX, 
        total_chunks=total_chunks,
        pool_size=len(members) if members else 1,
        staging_dir=staging_dir,
        chunks=prepared_chunks,
        is_raid6=is_raid6,
        k_data=k_data,
        m_total=m_total,
        total_stripes=total_stripes,
        is_encrypted=True,
        encryption_key=file_key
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
            if not os.listdir(prepared.staging_dir):
                os.rmdir(prepared.staging_dir)
    except OSError:
        pass

