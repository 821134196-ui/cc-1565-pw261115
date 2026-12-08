"""溯源方式二：把原始帧封回 v1 信封（envelope / header passthrough）。

做法：在 v1 帧上挂一个旧端约定“不认识就原样透传”的扩展键
``x_provenance``，里面放原帧摘要、原始 v2 帧和清单。退回时解开信封即可。

兼容性风险（与旁路保存的核心差异）
----------------------------------
旧端对陌生键的态度并不统一，本模块模拟三种真实情况：

- :class:`PassthroughEndpoint`：透传型，陌生键随消息原样返回——信封可用；
- :class:`TypedReserializeEndpoint`：按 v1 类型定义反序列化再序列化，
  陌生键被静默丢弃——消息能退回，但溯源没了，字段重新变成 ambiguous；
- :class:`RejectingEndpoint`：严格校验未知字段，直接拒收——
  消息根本走不通，这是信封方式最硬的兼容边界。
"""
from __future__ import annotations

import hashlib
from typing import Any

from .converter import digest_frame
from .schema import V1, canonical_bytes

PROVENANCE_KEY = "x_provenance"


class OldEndpointRejection(Exception):
    """严格旧端拒绝携带未知字段的帧。"""


def wrap(frame_v1: dict[str, Any], original_v2: dict[str, Any],
         manifest: dict[str, Any]) -> dict[str, Any]:
    """把溯源信息封进 v1 帧的扩展键，并附上两帧摘要用于防篡改。"""
    envelope = dict(frame_v1)
    envelope[PROVENANCE_KEY] = {
        "v1_digest": digest_frame(frame_v1),
        "original_digest": digest_frame(original_v2),
        "original_v2": original_v2,
        "manifest": manifest,
    }
    return envelope


def unwrap(envelope: dict[str, Any]) -> tuple[dict[str, Any], dict[str, Any], dict[str, Any]]:
    """解开信封，返回 ``(裸 v1 帧, 原始 v2 帧, 清单)``。

    摘要不匹配说明信封在旧端被改动过，拒绝还原。
    """
    if PROVENANCE_KEY not in envelope:
        raise KeyError("该帧不携带溯源信封（可能经过了类型化重序列化的旧端）")
    prov = envelope[PROVENANCE_KEY]
    bare = {k: v for k, v in envelope.items() if k != PROVENANCE_KEY}
    if digest_frame(bare) != prov["v1_digest"]:
        raise OldEndpointRejection("v1 帧摘要不匹配，信封内容在链路上被篡改")
    if digest_frame(prov["original_v2"]) != prov["original_digest"]:
        raise OldEndpointRejection("原始 v2 帧摘要不匹配，信封内容在链路上被篡改")
    return bare, prov["original_v2"], prov["manifest"]


def envelope_overhead_bytes(frame_v1: dict[str, Any], original_v2: dict[str, Any],
                            manifest: dict[str, Any]) -> int:
    """信封相对裸 v1 帧在线路上多出的字节数。"""
    return len(canonical_bytes(wrap(frame_v1, original_v2, manifest))) - len(
        canonical_bytes(frame_v1)
    )


# ---- 三种旧端行为模拟 --------------------------------------------------

class PassthroughEndpoint:
    """透传型旧端：只处理自己认识的 v1 键，扩展键原样带回。

    ALERT 兜底码同样接受（把它当作不透明字符串处理）。
    """

    label = "passthrough"

    def process(self, frame: dict[str, Any]) -> dict[str, Any]:
        # 模拟“处理后退回同一消息”：回显全部键，仅规范化空白
        out = dict(frame)
        out["text"] = out["text"].strip()
        return out


class TypedReserializeEndpoint:
    """类型化旧端：按 v1 schema 反序列化 → 处理 → 再序列化。

    未知扩展键在反序列化阶段被丢弃；此外 ALERT 不在封闭枚举内，
    这样的帧会被该端拒收（演示 fallback 枚举的另一种兼容边界）。
    """

    label = "typed-reserialize"

    def process(self, frame: dict[str, Any]) -> dict[str, Any]:
        if frame.get("kind") not in ("INFO", "WARN", "ERROR"):
            raise OldEndpointRejection(
                f"类型化旧端拒绝封闭枚举之外的 kind={frame.get('kind')!r}"
            )
        return {
            "version": V1,
            "id": frame["id"],
            "kind": frame["kind"],
            "text": frame["text"].strip(),
        }


class RejectingEndpoint:
    """严格旧端：帧上出现任何 schema 之外的字段直接拒收。"""

    label = "rejecting"
    _ALLOWED = {"version", "id", "kind", "text"}

    def process(self, frame: dict[str, Any]) -> dict[str, Any]:
        unknown = set(frame) - self._ALLOWED
        if unknown:
            raise OldEndpointRejection(
                f"严格旧端拒绝未知字段 {sorted(unknown)}；信封方式与该端不兼容"
            )
        if frame["kind"] not in ("INFO", "WARN", "ERROR"):
            raise OldEndpointRejection(
                f"严格旧端拒绝未知枚举 kind={frame['kind']!r}"
            )
        return dict(frame)
