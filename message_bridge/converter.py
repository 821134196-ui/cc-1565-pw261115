"""v2 ↔ v1 纯转换逻辑与溯源清单（loss manifest）。

设计要点
========
1. 每次降级都产出一份**溯源清单**，逐字段记录四类去向：
   ``mapped``（v1 能原样承载）、``enums``（开放枚举的处理）、
   ``dropped``（v1 没有对应字段，值被剥离）、``absent``（v2 帧里本来就没填）、
   ``unknown_fields``（本端转换器都不认识的前向兼容字段）。
2. 新端拿到退回的 v1 消息时，**单凭 v1 帧无法区分“没填”和“丢了”**，
   必须配合溯源清单（旁路保存或信封带回，见 sidestore.py / envelope.py）。
   :func:`classify_fields` 给出每个字段的最终判定。
3. 未知枚举有两种策略：
   - ``strict``：抛 :class:`DowngradeError`，原帧进入重试队列，一个字节都不丢；
   - ``fallback``：映射成 v1 兜底码 ``ALERT``，原值由清单保存，可还原。
"""
from __future__ import annotations

import hashlib
from dataclasses import dataclass, field
from typing import Any

from .schema import (
    V1,
    V2,
    V1_FALLBACK_KIND,
    V1_KINDS,
    V2_KIND_TO_V1,
    V2_ONLY_FIELDS,
    canonical_bytes,
    get_path,
    has_path,
    set_path,
    validate,
)

STRICT = "strict"
FALLBACK = "fallback"
POLICIES = (STRICT, FALLBACK)

DEFAULT_BRIDGE_ID = "message-bridge/1.0"
MANIFEST_VERSION = 1

# v2 已知的顶层键；不在其中的键视为前向兼容的未知字段
_V2_KNOWN_TOP_KEYS = {
    "version",
    "id",
    "kind",
    "text",
    "trace_id",
    "ttl_ms",
    "attributes",
    "labels",
}
_V2_ONLY_TOP_LEVEL = ("trace_id", "ttl_ms", "attributes", "labels")
_V1_TO_V2_KIND = {v: k for k, v in V2_KIND_TO_V1.items()}


class DowngradeError(Exception):
    """strict 策略下，未知枚举无法在 v1 表达。

    失败记录里保留完整原帧，调用方应把它放进重试队列，
    而不是落一个残缺的 v1 帧。
    """

    def __init__(self, frame: dict[str, Any], path: str, unknown_value: Any):
        self.frame = frame
        self.path = path
        self.unknown_value = unknown_value
        super().__init__(
            f"strict 策略拒绝降级：{path}={unknown_value!r} 在 v1 封闭枚举中无对应项"
        )


class ProvenanceMismatchError(Exception):
    """退回的 v1 帧与溯源清单对不上（被旧端改动过或清单张冠李戴）。"""


def digest_frame(frame: dict[str, Any]) -> str:
    return hashlib.sha256(canonical_bytes(frame)).hexdigest()


def _new_manifest(policy: str, bridge_id: str) -> dict[str, Any]:
    return {
        "manifest_version": MANIFEST_VERSION,
        "bridge_id": bridge_id,
        "policy": policy,
        # 公共字段：v1 可承载、值原样搬运
        "mapped": [],
        # 开放枚举：known -> 正常映射；unknown -> 兜底或拒绝
        "enums": [],
        # v1 无对应字段而被剥离的值（含嵌套叶子）
        "dropped": [],
        # v2 帧中本来就缺失的可选字段——这是“没填 vs 丢了”的判定依据
        "absent": [],
        # 转换器自身都不认识的前向兼容字段
        "unknown_fields": [],
    }


def downgrade(
    frame_v2: dict[str, Any],
    *,
    policy: str = FALLBACK,
    bridge_id: str = DEFAULT_BRIDGE_ID,
) -> tuple[dict[str, Any], dict[str, Any]]:
    """v2 帧降级为 v1 帧，同时返回溯源清单。

    返回 ``(v1_frame, manifest)``；strict 遇到未知枚举时抛
    :class:`DowngradeError`（异常对象携带原帧）。
    """
    if policy not in POLICIES:
        raise ValueError(f"未知策略 {policy!r}，可选 {POLICIES}")
    validate(frame_v2)
    if frame_v2["version"] != V2:
        raise ValueError("downgrade 只接受 v2 帧")

    manifest = _new_manifest(policy, bridge_id)

    # 1) 公共字段原样搬运并记账
    for path in ("id", "text"):
        manifest["mapped"].append({"path": path, "value": frame_v2[path]})

    # 2) 开放枚举 -> v1 封闭枚举
    kind = frame_v2["kind"]
    if kind in V2_KIND_TO_V1:
        v1_kind = V2_KIND_TO_V1[kind]
        manifest["enums"].append(
            {"path": "kind", "original": kind, "mapped_to": v1_kind,
             "status": "mapped"}
        )
    else:
        enum_record = {
            "path": "kind",
            "original": kind,
            "mapped_to": V1_FALLBACK_KIND,
            "status": "fallback",
        }
        if policy == STRICT:
            # 不产出任何残缺 v1 帧；原帧完整留给重试队列
            raise DowngradeError(frame_v2, "kind", kind)
        manifest["enums"].append(enum_record)
        v1_kind = V1_FALLBACK_KIND

    # 3) v2 独有可选字段：在则剥离并保存值，不在则明确登记 absent
    for path in _V2_ONLY_TOP_LEVEL:
        if not has_path(frame_v2, path):
            manifest["absent"].append({"path": path})
            continue
        value = get_path(frame_v2, path)
        if path == "attributes":
            # 容器在 v1 无对应物；逐叶子保存，还原时重建容器
            for leaf_key, leaf_value in value.items():
                manifest["dropped"].append(
                    {"path": f"attributes.{leaf_key}", "value": leaf_value,
                     "reason": "v1_no_field"}
                )
        else:
            manifest["dropped"].append(
                {"path": path, "value": value, "reason": "v1_no_field"}
            )

    # 4) 前向兼容：本转换器不认识的 v2 顶层键，值也要留痕
    for key, value in frame_v2.items():
        if key not in _V2_KNOWN_TOP_KEYS:
            manifest["unknown_fields"].append({"path": key, "value": value})

    frame_v1 = {
        "version": V1,
        "id": frame_v2["id"],
        "kind": v1_kind,
        "text": frame_v2["text"],
    }
    validate(frame_v1) if v1_kind in V1_KINDS else _validate_alert(frame_v1)
    return frame_v1, manifest


def _validate_alert(frame_v1: dict[str, Any]) -> None:
    """ALERT 是降级兜底码，不在 v1 封闭枚举内，单独校验结构。"""
    for key in ("version", "id", "kind", "text"):
        if key not in frame_v1:
            raise ValueError(f"兜底 v1 帧缺少字段 {key}")
    if frame_v1["kind"] != V1_FALLBACK_KIND:
        raise ValueError("非 ALERT 的 v1 帧应通过常规校验")


def upgrade(frame_v1: dict[str, Any]) -> dict[str, Any]:
    """无溯源的裸升级：只能恢复 v1 表达过的信息。

    ``ALERT`` 兜底码在这里无法还原成具体 v2 枚举——这正是
    “没有溯源就不能往返”的现场证明，调用方应改用 :func:`restore`。
    """
    validate(frame_v1)
    kind = frame_v1["kind"]
    if kind not in _V1_TO_V2_KIND:
        raise ValueError(
            f"v1 kind={kind!r} 没有对应的 v2 枚举码；裸升级无法还原，"
            "需要溯源清单（fallback 枚举的原值只存在清单里）"
        )
    return {
        "version": V2,
        "id": frame_v1["id"],
        "kind": _V1_TO_V2_KIND[kind],
        "text": frame_v1["text"],
    }


def verify_wire(frame_v1: dict[str, Any], manifest: dict[str, Any]) -> None:
    """核对退回的 v1 帧是否仍是降级时发出去的那一帧。

    旧端若改动过 id/text/kind，这里会抛 :class:`ProvenanceMismatchError`，
    避免把别人的字段还原到一条被篡改过的消息上。
    """
    for rec in manifest["mapped"]:
        if frame_v1.get(rec["path"]) != rec["value"]:
            raise ProvenanceMismatchError(
                f"v1 字段 {rec['path']} 与溯源清单不一致："
                f"线上={frame_v1.get(rec['path'])!r}，清单={rec['value']!r}"
            )
    for rec in manifest["enums"]:
        if frame_v1.get(rec["path"]) != rec["mapped_to"]:
            raise ProvenanceMismatchError(
                f"v1 枚举 {rec['path']} 与溯源清单不一致："
                f"线上={frame_v1.get(rec['path'])!r}，"
                f"清单期望={rec['mapped_to']!r}"
            )


@dataclass
class RestoreResult:
    """:func:`restore` 的结果，显式区分每个字段的来历。"""

    frame: dict[str, Any]
    restored: list[str] = field(default_factory=list)
    originally_absent: list[str] = field(default_factory=list)
    unresolved: list[dict[str, Any]] = field(default_factory=list)
    enum_restored: list[dict[str, Any]] = field(default_factory=list)
    provenance: str = "none"  # sidestore | envelope | none

    def ambiguous_fields(self) -> list[str]:
        """无法判定“没填还是丢了”的字段：无溯源时的全部 v2 独有字段。"""
        if self.provenance != "none":
            return [r["path"] for r in self.unresolved]
        return list(V2_ONLY_FIELDS)


def restore(
    frame_v1: dict[str, Any],
    manifest: dict[str, Any] | None = None,
    *,
    provenance: str = "sidestore",
) -> RestoreResult:
    """带溯源的还原：v1 退回帧 + 清单 -> 尽可能完整的 v2 帧。

    清单为 ``None`` 时退化为裸 :func:`upgrade`，所有 v2 独有字段
    都会落入 ``ambiguous``——无法区分生产者没填还是转换时丢的。
    """
    if manifest is None:
        bare = upgrade(frame_v1)
        return RestoreResult(frame=bare, provenance="none")

    verify_wire(frame_v1, manifest)

    frame_v2: dict[str, Any] = {
        "version": V2,
        "id": frame_v1["id"],
        "text": frame_v1["text"],
    }

    # 枚举：fallback 记录里存着原始整数码，直接还原
    enum_restored: list[dict[str, Any]] = []
    kind_restored = False
    for rec in manifest["enums"]:
        if rec["status"] in ("mapped", "fallback"):
            frame_v2["kind"] = rec["original"]
            kind_restored = True
            if rec["status"] == "fallback":
                enum_restored.append(rec)
        else:
            manifest["unresolved"] = manifest.get("unresolved", [])
            manifest["unresolved"].append(rec)
    if not kind_restored:
        # 清单来自更新版本、枚举记录格式不认识
        raise ProvenanceMismatchError(
            f"清单中的枚举记录无法被本版本理解: {manifest['enums']!r}"
        )

    restored: list[str] = []
    unresolved: list[dict[str, Any]] = []

    # 剥离字段：认识的 reason 才能还原；跨版本遇到新 reason 则留为未决
    for rec in manifest["dropped"]:
        if rec.get("reason") == "v1_no_field":
            set_path(frame_v2, rec["path"], rec["value"])
            restored.append(rec["path"])
        else:
            unresolved.append(rec)

    # 前向兼容字段同理
    for rec in manifest["unknown_fields"]:
        set_path(frame_v2, rec["path"], rec["value"])
        restored.append(rec["path"])

    originally_absent = [rec["path"] for rec in manifest["absent"]]
    validate(frame_v2)
    return RestoreResult(
        frame=frame_v2,
        restored=restored,
        originally_absent=originally_absent,
        unresolved=unresolved,
        enum_restored=enum_restored,
        provenance=provenance,
    )


def classify_fields(manifest: dict[str, Any] | None) -> dict[str, list[str]]:
    """根据清单给出 v2 独有字段的三分类。

    - ``present_and_restored``：生产者填了、降级时剥离、已还原；
    - ``originally_absent``：生产者本来就没填（清单 absent 为证）；
    - ``ambiguous``：没有清单或清单解释不了，无法区分前两种情况。
    """
    if manifest is None:
        return {
            "present_and_restored": [],
            "originally_absent": [],
            "ambiguous": list(V2_ONLY_FIELDS),
        }
    dropped_paths = [r["path"] for r in manifest["dropped"]]
    unknown_paths = [r["path"] for r in manifest["unknown_fields"]]
    return {
        "present_and_restored": dropped_paths + unknown_paths,
        "originally_absent": [r["path"] for r in manifest["absent"]],
        "ambiguous": [
            r["path"]
            for r in manifest.get("unresolved", [])
            if r.get("reason") != "v1_no_field"
        ],
    }
