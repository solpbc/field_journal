# SPDX-License-Identifier: AGPL-3.0-only
# Copyright (c) 2026 sol pbc
from __future__ import annotations

import hashlib
import json
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parent.parent
DOCUMENTS_DIR = REPO_ROOT / "documents"
CORPUS_DIR = DOCUMENTS_DIR / "corpus"
DOC_MANIFEST_PATH = DOCUMENTS_DIR / "manifest.json"
REQUIRED_DOCUMENT_KEYS = {
    "file",
    "format",
    "source",
    "license",
    "encrypted",
    "bytes",
    "sha256",
    "source_url",
    "description",
}
REQUIRED_FORMATS = {
    "docx",
    "xlsx",
    "xlsb",
    "pptx",
    "doc",
    "xls",
    "ppt",
    "odt",
    "ods",
    "odp",
    "rtf",
    "epub",
    "csv",
    "html",
    "eml",
}


def test_document_manifest_valid() -> None:
    """documents/manifest.json exists, uses version 1, and carries complete metadata."""
    data = json.loads(DOC_MANIFEST_PATH.read_text(encoding="utf-8"))
    assert data["version"] == 1
    documents = data["documents"]
    assert isinstance(documents, list) and len(documents) >= len(REQUIRED_FORMATS)

    seen_files: set[str] = set()
    seen_formats: set[str] = set()
    for entry in documents:
        assert set(entry.keys()) == REQUIRED_DOCUMENT_KEYS, (
            f"Wrong keys in document manifest entry: {set(entry.keys())}"
        )
        rel_path = entry["file"]
        assert rel_path not in seen_files, f"Duplicate document entry: {rel_path}"
        seen_files.add(rel_path)
        seen_formats.add(entry["format"])
        assert isinstance(entry["encrypted"], bool)
        assert entry["license"].strip()
        assert entry["source_url"].startswith("https://")

    assert REQUIRED_FORMATS.issubset(seen_formats), (
        f"Missing formats: {REQUIRED_FORMATS - seen_formats}"
    )


def test_document_files_match_manifest_checksums() -> None:
    """Every manifest document exists on disk with matching byte count and SHA-256."""
    data = json.loads(DOC_MANIFEST_PATH.read_text(encoding="utf-8"))
    expected_paths: set[Path] = set()

    for entry in data["documents"]:
        path = DOCUMENTS_DIR / entry["file"]
        assert path.is_file(), f"Document missing: {path}"
        raw = path.read_bytes()
        assert len(raw) == entry["bytes"], f"Byte size mismatch for {path}"
        digest = hashlib.sha256(raw).hexdigest()
        assert digest == entry["sha256"], f"SHA-256 mismatch for {path}"
        expected_paths.add(path.resolve())

    actual_paths = {p.resolve() for p in CORPUS_DIR.iterdir() if p.is_file()}
    assert actual_paths == expected_paths, (
        f"Untracked or missing corpus files: extra={actual_paths - expected_paths}, "
        f"missing={expected_paths - actual_paths}"
    )
