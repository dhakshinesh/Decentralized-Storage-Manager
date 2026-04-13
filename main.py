#!/usr/bin/env python3
"""
Standalone File Management Module
Simulates file upload process in a distributed storage system.
Menu-driven test harness — no UI, no real network.
"""

import json
import math
import os
import uuid
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any, Optional

# --- Constants (bytes) ---
MB = 1024 * 1024
GB = 1024 * 1024 * 1024
CHUNK_8_MB = 8 * MB
CHUNK_32_MB = 32 * MB
CHUNK_128_MB = 128 * MB
THRESHOLD_100_MB = 100 * MB
THRESHOLD_1_GB = 1 * GB


@dataclass
class FileInfo:
    """Extracted file information from user path."""

    path: str
    name: str
    size_bytes: int
    extension: str

    def __str__(self) -> str:
        return (
            f"  Path: {self.path}\n"
            f"  Name: {self.name}\n"
            f"  Size: {self.size_bytes} bytes\n"
            f"  Extension: {self.extension or '(none)'}"
        )


@dataclass
class ChunkInfo:
    """Simulated chunk: ID, byte offset, size (in-memory only)."""

    chunk_id: int
    byte_offset: int
    chunk_size: int

    def __str__(self) -> str:
        return (
            f"  Chunk ID: {self.chunk_id}  |  "
            f"Offset: {self.byte_offset}  |  "
            f"Size: {self.chunk_size} bytes"
        )


@dataclass
class FileMetadata:
    """File metadata for distributed storage."""

    file_id: str
    original_size: int
    chunk_size: int
    number_of_chunks: int
    chunk_map: dict[int, int]  # chunk_id -> byte_offset

    def __str__(self) -> str:
        lines = [
            f"  File ID: {self.file_id}",
            f"  Original size: {self.original_size} bytes",
            f"  Chunk size: {self.chunk_size} bytes",
            f"  Number of chunks: {self.number_of_chunks}",
            "  Chunk map (chunk_id → offset):",
        ]
        for cid, off in sorted(self.chunk_map.items()):
            lines.append(f"    Chunk {cid} → offset {off}")
        return "\n".join(lines)


def compute_chunk_size_for_pool(file_size_bytes: int, pool_size: int = 1) -> int:
    """
    If file < 8 MB, do not chunk (0 chunks generated).
    If file >= 8 MB, chunk based on number of people in the storage pool.
    """
    if file_size_bytes < CHUNK_8_MB:
        return 0  # 0 indicates no chunking
        
    if pool_size <= 0:
        pool_size = 1

    # Divide file evenly among pool. If rounding causes last chunk anomaly, 
    # it's handled by build_chunks taking the minimum of chunk size and remaining.
    return math.ceil(file_size_bytes / pool_size)


def extract_file_info(file_path: str) -> Optional[FileInfo]:
    """
    Accept a file path and extract: file name, size (bytes), extension.
    Returns None if path invalid or file not found.
    """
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
    return FileInfo(path=path, name=name, size_bytes=size, extension=ext)


def compute_number_of_chunks(file_size: int, chunk_size: int) -> int:
    """number_of_chunks = ceil(file_size / chunk_size). Handles zero-byte files."""
    if file_size <= 0:
        return 0
    if chunk_size <= 0:
        return 0
    return math.ceil(file_size / chunk_size)


def build_chunks(file_size: int, chunk_size: int) -> list[ChunkInfo]:
    """
    Simulate chunk creation: assign Chunk ID, byte offset, chunk size.
    Does NOT write to disk; in-memory simulation only.
    Handles: zero-byte, file smaller than chunk, exactly divisible.
    """
    num_chunks = compute_number_of_chunks(file_size, chunk_size)
    if num_chunks == 0:
        return []
    chunks: list[ChunkInfo] = []
    for i in range(num_chunks):
        offset = i * chunk_size
        # Last chunk may be smaller if file size not divisible by chunk_size
        size = min(chunk_size, file_size - offset)
        chunks.append(ChunkInfo(chunk_id=i, byte_offset=offset, chunk_size=size))
    return chunks


def build_metadata(
    file_id: str,
    original_size: int,
    chunk_size: int,
    number_of_chunks: int,
    chunk_map: dict[int, int],
) -> FileMetadata:
    """Generate file metadata for distributed storage."""
    return FileMetadata(
        file_id=file_id,
        original_size=original_size,
        chunk_size=chunk_size,
        number_of_chunks=number_of_chunks,
        chunk_map=chunk_map,
    )


class FileUploadSimulator:
    """
    Simulates the file upload process: file selection, chunking, metadata,
    progress, and cancellation. State is kept in memory for menu-driven testing.
    """

    def __init__(self) -> None:
        self._file_info: Optional[FileInfo] = None
        self._pool_size: int = 1
        self._chunk_size_bytes: int = 0
        self._chunks: list[ChunkInfo] = []
        self._metadata: Optional[FileMetadata] = None
        self._file_id: Optional[str] = None
        self._cancelled: bool = False

    @property
    def has_file(self) -> bool:
        return self._file_info is not None

    @property
    def is_cancelled(self) -> bool:
        return self._cancelled

    def select_file(self, file_path: str, pool_size: int = 1) -> bool:
        """
        Select file for upload: extract info, choose chunk size, build chunks
        and metadata. Handles zero-byte and small files. Returns True on success.
        """
        self._cancelled = False
        self._pool_size = pool_size
        info = extract_file_info(file_path)
        if info is None:
            print("[File Management] Invalid path or file not found. No state changed.")
            return False
        self._file_info = info

        self._chunk_size_bytes = compute_chunk_size_for_pool(info.size_bytes, self._pool_size)
        if self._chunk_size_bytes == 0:
            print("[File Management] File < 8MB — storing locally (0 fragments).")
            num_chunks = 0
            self._chunks = []
        else:
            num_chunks = compute_number_of_chunks(info.size_bytes, self._chunk_size_bytes)
            self._chunks = build_chunks(info.size_bytes, self._chunk_size_bytes)
            # Edge case: file smaller than chunk size → single chunk with full file size
            if info.size_bytes > 0 and num_chunks == 1 and info.size_bytes < self._chunk_size_bytes:
                print("[File Management] File smaller than chunk size — 1 chunk (full file).")
        
        self._file_id = str(uuid.uuid4())
        chunk_map = {c.chunk_id: c.byte_offset for c in self._chunks}
        self._metadata = build_metadata(
            self._file_id,
            info.size_bytes,
            self._chunk_size_bytes,
            num_chunks,
            chunk_map,
        )
        print("[File Management] File selected for upload. Chunks and metadata prepared.")
        return True

    def get_chunk_size_display(self) -> str:
        """Display chosen chunk size (for menu option 2)."""
        if not self.has_file:
            return "No file selected. Choose option 1 first."
        return (
            f"Chunk size for this file: {self._chunk_size_bytes} bytes "
            f"({self._chunk_size_bytes / MB:.2f} MB)"
        )

    def get_chunk_breakdown(self) -> str:
        """Show chunk breakdown (for menu option 3)."""
        if not self.has_file:
            return "No file selected. Choose option 1 first."
        lines = [
            f"Chunk breakdown for: {self._file_info.name}",
            f"Total chunks: {len(self._chunks)}",
            "---",
        ]
        for c in self._chunks:
            lines.append(str(c))
        return "\n".join(lines)

    def get_metadata_display(self) -> str:
        """Show metadata (for menu option 4)."""
        if not self.has_file or self._metadata is None:
            return "No file selected. Choose option 1 first."
        return f"File metadata:\n{self._metadata}"

    def simulate_upload_progress(self) -> None:
        """Simulate upload progress with clear prints; respects cancellation."""
        if not self.has_file:
            print("No file selected. Choose option 1 first.")
            return
        if self._cancelled:
            print("Upload was cancelled. Select a new file to simulate again.")
            return
        total = len(self._chunks)
        print(f"[File Management] Simulating upload of {total} chunk(s)...")
        for i, chunk in enumerate(self._chunks):
            if self._cancelled:
                print(f"[File Management] Upload CANCELLED after chunk {i}.")
                return
            pct = (i + 1) / total * 100 if total else 100
            print(
                f"  Chunk {chunk.chunk_id + 1}/{total} uploaded "
                f"(offset {chunk.byte_offset}, size {chunk.chunk_size}) — {pct:.1f}%"
            )
        print("[File Management] Upload simulation complete.")

    def cancel_upload(self) -> None:
        """Set cancelled flag for current upload (edge case: user cancellation)."""
        if not self.has_file:
            print("No file selected. Nothing to cancel.")
            return
        self._cancelled = True
        print("[File Management] Upload cancelled by user. Progress stopped.")


def build_full_metadata_dict(sim: FileUploadSimulator) -> dict[str, Any]:
    """
    Build the complete metadata schema for distributed storage.
    Populates only fields applicable to this module; rest are null/empty.
    """
    if not sim.has_file or sim._file_info is None or sim._metadata is None:
        return {}
    info = sim._file_info
    meta = sim._metadata
    file_ext = f".{info.extension}" if info.extension else ""
    last_chunk_size = (
        sim._chunks[-1].chunk_size if sim._chunks else 0
    )
    now = datetime.now(timezone.utc).isoformat()
    # Chunk list: chunk_id, chunk_index, byte_offset, chunk_size; node/path/hash empty
    chunks_list = [
        {
            "chunk_id": str(uuid.uuid4()),  # unique id per chunk for schema
            "chunk_index": c.chunk_id,
            "storage_node_id": None,
            "storage_path": None,
            "byte_offset": c.byte_offset,
            "chunk_size": c.chunk_size,
            "chunk_hash": None,
        }
        for c in sim._chunks
    ]
    return {
        # File identity
        "file_id": meta.file_id,
        "file_name": info.name,
        "file_extension": file_ext,
        "owner_user_id": None,
        "storage_pool_id": None,
        "version": 1,
        "upload_timestamp": now,
        # Chunking
        "original_file_size": meta.original_size,
        "chunk_size": meta.chunk_size,
        "total_chunks": meta.number_of_chunks,
        "last_chunk_size": last_chunk_size,
        "chunking_strategy": "Adaptive",
        "chunks": chunks_list,
        # Redundancy (not implemented)
        "redundancy_scheme": None,
        "replication_factor": None,
        "parity_chunks": None,
        "parity_map": None,
        "recoverable_failures": None,
        "redundancy": None,
        # Encryption (not implemented)
        "encryption_algorithm": None,
        "encryption_key_id": None,
        "file_hash": None,
        "chunk_hash_algorithm": None,
        "signature": None,
        # Lock (not implemented)
        "lock_state": None,
        "lock_owner": None,
        "lock_timestamp": None,
        "transaction_id": None,
        # Upload state
        "upload_state": "Committed" if not sim._cancelled else "Cancelled",
        "uploaded_chunks": len(sim._chunks) if not sim._cancelled else 0,
        "failed_chunks": None,
        "last_sync_time": None,
        # Integrity (not implemented)
        "crc_map": None,
        "hamming_bits": None,
        "corruption_flag": False,
        "recovery_attempts": None,
        # Access (not implemented)
        "access_list": None,
        "last_accessed_by": None,
        "last_access_time": None,
        "operation_log": None,
    }


def save_metadata_file(sim: FileUploadSimulator, project_dir: str) -> Optional[str]:
    """
    Write full metadata schema to a JSON file in project_dir.
    Returns path of saved file, or None if no file selected.
    """
    data = build_full_metadata_dict(sim)
    if not data:
        return None
    path = os.path.join(project_dir, "metadata.json")
    with open(path, "w", encoding="utf-8") as f:
        json.dump(data, f, indent=2, ensure_ascii=False)
    return path


def format_size(b: int) -> str:
    """Helper: format byte count for display."""
    if b < 1024:
        return f"{b} B"
    if b < MB:
        return f"{b / 1024:.2f} KB"
    if b < GB:
        return f"{b / MB:.2f} MB"
    return f"{b / GB:.2f} GB"


def run_menu(sim: FileUploadSimulator) -> None:
    """Menu-driven CLI for step-by-step testing."""
    project_dir = os.path.dirname(os.path.abspath(__file__))
    while True:
        print()
        print("--- File Management Module (Distributed Storage Upload Simulator) ---")
        print("  1. Select file for upload")
        print("  2. Display chosen chunk size")
        print("  3. Show chunk breakdown")
        print("  4. Show metadata")
        print("  5. Simulate upload progress")
        print("  6. Cancel upload")
        print("  7. Save metadata file")
        print("  8. Exit")
        print("----------------------------------------------------------------------")
        try:
            choice = input("Enter option (1–8): ").strip()
        except EOFError:
            print("\nExiting.")
            break
        if not choice:
            continue
        if choice == "1":
            path = input("Enter file path: ").strip()
            pool = input("Enter pool size (number of peers): ").strip()
            try:
                pool_size = int(pool) if pool else 1
            except ValueError:
                pool_size = 1
            if path:
                sim.select_file(path, pool_size)
                if sim.has_file and sim._file_info:
                    print("\nExtracted file info:")
                    print(sim._file_info)
            else:
                print("No path entered.")
        elif choice == "2":
            print("\n" + sim.get_chunk_size_display())
        elif choice == "3":
            print("\n" + sim.get_chunk_breakdown())
        elif choice == "4":
            print("\n" + sim.get_metadata_display())
        elif choice == "5":
            print()
            sim.simulate_upload_progress()
        elif choice == "6":
            sim.cancel_upload()
        elif choice == "7":
            saved = save_metadata_file(sim, project_dir)
            if saved:
                print(f"[File Management] Metadata saved to: {saved}")
            else:
                print("No file selected. Choose option 1 first.")
        elif choice == "8":
            print("Exiting File Management Module.")
            break
        else:
            print("Invalid option. Enter 1–8.")


def main() -> None:
    print("File Management Module — upload simulation (standalone, no network).")
    sim = FileUploadSimulator()
    run_menu(sim)


if __name__ == "__main__":
    main()
