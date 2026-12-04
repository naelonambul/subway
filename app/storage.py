from __future__ import annotations

import json
import uuid
from abc import ABC, abstractmethod
from pathlib import Path
from typing import Any
from urllib.parse import urlsplit, urlunsplit

import httpx

from app.config import settings


class StorageBackend(ABC):
    """Abstract storage layer mirroring HDFS /subway/... paths (no RDB)."""

    @abstractmethod
    def write_text(self, rel_path: str, content: str) -> str:
        """Write UTF-8 text to rel_path under /subway and return full path."""

    @abstractmethod
    def read_text(self, rel_path: str) -> str | None:
        """Read UTF-8 text from rel_path, or None if not found."""

    @abstractmethod
    def list_files(self, rel_dir: str, suffix: str = "") -> list[str]:
        """List relative paths of files in rel_dir sorted ascending."""

    def write_json(self, rel_path: str, data: Any) -> str:
        payload = json.dumps(data, ensure_ascii=False, indent=2)
        return self.write_text(rel_path, payload)

    def read_json(self, rel_path: str) -> Any | None:
        raw = self.read_text(rel_path)
        if raw is None:
            return None
        return json.loads(raw)


class LocalStorageBackend(StorageBackend):
    """Local filesystem storage mirroring HDFS directory layout."""

    def __init__(self, root: Path, base_prefix: str = "/subway") -> None:
        self.base_dir = root / base_prefix.lstrip("/")
        self.base_dir.mkdir(parents=True, exist_ok=True)

    def _resolve(self, rel_path: str) -> Path:
        return self.base_dir / rel_path.lstrip("/")

    def write_text(self, rel_path: str, content: str) -> str:
        target = self._resolve(rel_path)
        target.parent.mkdir(parents=True, exist_ok=True)
        tmp = target.with_name(f".{target.name}.{uuid.uuid4().hex[:8]}.tmp")
        tmp.write_text(content, encoding="utf-8")
        tmp.replace(target)
        return str(target)

    def read_text(self, rel_path: str) -> str | None:
        target = self._resolve(rel_path)
        if not target.exists():
            return None
        return target.read_text(encoding="utf-8")

    def list_files(self, rel_dir: str, suffix: str = "") -> list[str]:
        target_dir = self._resolve(rel_dir)
        if not target_dir.exists():
            return []
        files = []
        for p in sorted(target_dir.iterdir()):
            if p.is_file() and (not suffix or p.name.endswith(suffix)):
                files.append(str(p.relative_to(self.base_dir)))
        return files


class WebHDFSStorageBackend(StorageBackend):
    """Direct WebHDFS REST API storage with HA NameNode failover & DataNode redirect mapping."""

    def __init__(
        self,
        base_urls: list[str],
        hdfs_user: str,
        base_prefix: str = "/subway",
        host_map: dict[str, str] | None = None,
    ) -> None:
        self.base_urls = [u.rstrip("/") for u in base_urls]
        self.hdfs_user = hdfs_user
        self.base_prefix = "/" + base_prefix.strip("/")
        self.host_map = host_map or {}
        self._active_idx = 0

    def _hdfs_path(self, rel_path: str) -> str:
        return f"{self.base_prefix}/{rel_path.lstrip('/')}"

    def _rewrite_redirect(self, location: str) -> str:
        parts = urlsplit(location)
        mapped = self.host_map.get(parts.netloc)
        if not mapped:
            return location
        return urlunsplit((parts.scheme, mapped, parts.path, parts.query, parts.fragment))

    def _request_namenode(
        self,
        client: httpx.Client,
        method: str,
        hdfs_path: str,
        params: dict[str, str],
    ) -> httpx.Response:
        last_err: Exception | None = None
        order = [
            (self._active_idx + i) % len(self.base_urls)
            for i in range(len(self.base_urls))
        ]
        for idx in order:
            url = f"{self.base_urls[idx]}{hdfs_path}"
            try:
                resp = client.request(method, url, params=params)
                # Retry next NameNode on StandbyException (403) or transient 503
                if (resp.status_code == 403 and "StandbyException" in resp.text) or resp.status_code == 503:
                    continue
                self._active_idx = idx
                return resp
            except httpx.HTTPError as exc:
                last_err = exc
                continue
        if last_err:
            raise last_err
        raise RuntimeError("No active WebHDFS NameNode available")

    def write_text(self, rel_path: str, content: str) -> str:
        """Atomically publish file to HDFS via _staging upload + RENAME."""
        hdfs_path = self._hdfs_path(rel_path)
        parent_dir = "/" + "/".join(hdfs_path.strip("/").split("/")[:-1])
        staging_path = f"{self.base_prefix}/_staging/{uuid.uuid4().hex}.tmp"

        with httpx.Client(timeout=15.0, follow_redirects=False) as client:
            # 1. Ensure destination parent directory exists
            if parent_dir and parent_dir != "/":
                mk = self._request_namenode(
                    client,
                    "PUT",
                    parent_dir,
                    {"op": "MKDIRS", "user.name": self.hdfs_user},
                )
                mk.raise_for_status()

            # 2. Upload full payload to staging path (outside watched directories)
            resp = self._request_namenode(
                client,
                "PUT",
                staging_path,
                {
                    "op": "CREATE",
                    "user.name": self.hdfs_user,
                    "overwrite": "true",
                    "createparent": "true",
                },
            )
            if resp.status_code != 307:
                resp.raise_for_status()
                raise RuntimeError(f"Expected 307 redirect for WebHDFS CREATE, got {resp.status_code}")

            upload_url = self._rewrite_redirect(resp.headers["Location"])
            put_resp = client.put(
                upload_url,
                content=content.encode("utf-8"),
                headers={"Content-Type": "application/octet-stream"},
            )
            put_resp.raise_for_status()

            # 3. Remove existing target if overwriting, then atomic RENAME
            self._request_namenode(
                client,
                "DELETE",
                hdfs_path,
                {"op": "DELETE", "user.name": self.hdfs_user, "recursive": "false"},
            )
            ren = self._request_namenode(
                client,
                "PUT",
                staging_path,
                {"op": "RENAME", "user.name": self.hdfs_user, "destination": hdfs_path},
            )
            ren.raise_for_status()
            if not ren.json().get("boolean", False):
                raise RuntimeError(f"WebHDFS RENAME failed: {staging_path} -> {hdfs_path}")

        return f"{settings.HDFS_DEFAULT_FS}{hdfs_path}"

    def read_text(self, rel_path: str) -> str | None:
        hdfs_path = self._hdfs_path(rel_path)
        params = {"op": "OPEN", "user.name": self.hdfs_user}
        with httpx.Client(timeout=15.0, follow_redirects=False) as client:
            resp = self._request_namenode(client, "GET", hdfs_path, params)
            if resp.status_code == 404:
                return None
            if resp.status_code == 307:
                data_url = self._rewrite_redirect(resp.headers["Location"])
                data_resp = client.get(data_url)
                if data_resp.status_code == 404:
                    return None
                data_resp.raise_for_status()
                return data_resp.text
            resp.raise_for_status()
            return resp.text

    def list_files(self, rel_dir: str, suffix: str = "") -> list[str]:
        hdfs_dir = self._hdfs_path(rel_dir)
        params = {"op": "LISTSTATUS", "user.name": self.hdfs_user}
        with httpx.Client(timeout=15.0, follow_redirects=False) as client:
            resp = self._request_namenode(client, "GET", hdfs_dir, params)
            if resp.status_code == 404:
                return []
            resp.raise_for_status()
            statuses = resp.json().get("FileStatuses", {}).get("FileStatus", [])
        rel_clean = rel_dir.strip("/")
        names = [
            f"{rel_clean}/{item['pathSuffix']}"
            for item in statuses
            if item.get("type") == "FILE"
            and (not suffix or item["pathSuffix"].endswith(suffix))
        ]
        return sorted(names)


def create_storage() -> StorageBackend:
    if settings.STORAGE_BACKEND == "hdfs":
        return WebHDFSStorageBackend(
            base_urls=settings.WEBHDFS_URLS,
            hdfs_user=settings.HDFS_USER,
            base_prefix=settings.HDFS_BASE_PATH,
            host_map=settings.WEBHDFS_HOST_MAP,
        )
    return LocalStorageBackend(
        root=settings.DATA_LAKE_ROOT,
        base_prefix=settings.HDFS_BASE_PATH,
    )
