"""溯源方式一：旁路保存（side store）。

线上给旧端的仍然是**纯粹的 v1 帧**，一个额外字节都没有；
原始 v2 帧与溯源清单写到桥自己的旁路存储里，退回时按消息 id 取回。

代价与边界
----------
- 磁盘：每条消息多存一份原帧 + 清单，JSONL 落盘且每条 ``flush``，
  真实占用可直接量文件大小（见 demo）。
- 生命周期：旁路记录会无限增长，需要 TTL/GC 配合；本实现提供
  :meth:`SideStore.evict`，但删除后再退回的消息将无法溯源。
- 身份：以消息 ``id`` 为主键，重复投递要求内容幂等；同一 id
  出现不同原帧时抛 :class:`ConflictingProvenanceError`，拒绝覆盖。
- 依赖：旧端完全无感知，兼容性与“直接发 v1”完全相同——
  这是它相对信封方式最大的优势。
"""
from __future__ import annotations

import json
import os
from dataclasses import dataclass
from typing import Any

from .converter import digest_frame
from .schema import canonical_bytes


class ConflictingProvenanceError(Exception):
    """同一消息 id 已绑定另一份原帧，疑似 id 冲突或串单。"""


@dataclass
class SideRecord:
    id: str
    original_v2: dict[str, Any]
    manifest: dict[str, Any]
    original_digest: str

    def to_jsonl(self) -> str:
        return json.dumps(
            {
                "id": self.id,
                "original_digest": self.original_digest,
                "original_v2": self.original_v2,
                "manifest": self.manifest,
            },
            sort_keys=True,
            separators=(",", ":"),
            ensure_ascii=False,
        )

    @classmethod
    def from_jsonl(cls, line: str) -> "SideRecord":
        obj = json.loads(line)
        return cls(
            id=obj["id"],
            original_v2=obj["original_v2"],
            manifest=obj["manifest"],
            original_digest=obj["original_digest"],
        )


class SideStore:
    """JSONL 旁路存储；append-only，崩溃后可逐条重读重建索引。"""

    def __init__(self, path: str):
        self.path = path
        self._index: dict[str, SideRecord] = {}
        if os.path.exists(path):
            self._rebuild_index()

    def _rebuild_index(self) -> None:
        with open(self.path, "r", encoding="utf-8") as fh:
            for line in fh:
                line = line.strip()
                if not line:
                    continue
                record = SideRecord.from_jsonl(line)
                self._index[record.id] = record

    def put(self, original_v2: dict[str, Any], manifest: dict[str, Any]) -> SideRecord:
        msg_id = original_v2["id"]
        record = SideRecord(
            id=msg_id,
            original_v2=original_v2,
            manifest=manifest,
            original_digest=digest_frame(original_v2),
        )
        existing = self._index.get(msg_id)
        if existing is not None:
            if existing.original_digest != record.original_digest:
                raise ConflictingProvenanceError(
                    f"id={msg_id} 已绑定另一份原帧，拒绝覆盖溯源记录"
                )
            # 完全相同的重复投递：幂等返回，不重复落盘
            return existing

        # 每条 flush：模拟同步刷盘的耐久性语义，demo 里的字节数即真实磁盘占用
        with open(self.path, "a", encoding="utf-8") as fh:
            fh.write(record.to_jsonl() + "\n")
            fh.flush()
            os.fsync(fh.fileno())
        self._index[msg_id] = record
        return record

    def get(self, msg_id: str) -> SideRecord | None:
        return self._index.get(msg_id)

    def evict(self, msg_id: str) -> bool:
        """TTL/GC 入口：删除后该消息若再被退回，将失去溯源。"""
        if msg_id not in self._index:
            return False
        del self._index[msg_id]
        kept = [r for r in self._index.values()]
        with open(self.path, "w", encoding="utf-8") as fh:
            for record in kept:
                fh.write(record.to_jsonl() + "\n")
        return True

    def disk_bytes(self) -> int:
        return os.path.getsize(self.path) if os.path.exists(self.path) else 0

    def __len__(self) -> int:
        return len(self._index)

    def average_record_bytes(self) -> float:
        return self.disk_bytes() / len(self) if self._index else 0.0

    def wire_overhead_per_msg(self) -> int:
        """对线上 v1 帧的额外开销：恒为 0——额外成本全在磁盘上。"""
        return 0
