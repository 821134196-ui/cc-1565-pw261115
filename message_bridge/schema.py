"""两种本地消息格式的结构定义。

帧（frame）统一用 JSON 兼容的 dict 表示，便于落到磁盘/日志/网络。

**v1（旧端）** —— 固定枚举、无可选字段，旧端只能读写这几个键：

    {"version": 1, "id": str, "kind": "INFO"|"WARN"|"ERROR",
     "text": str}

**v2（新端）** —— 扩展了枚举与可选字段，且允许出现未知枚举值
（新枚举由更新的生产者引入；本端不认识时必须保留其数值，
不能在往返中悄悄写成自己认识的值）：

    {"version": 2, "id": str, "kind": int, "text": str,
     # 以下全部可选，键不存在 == 生产者本来就没填：
     "trace_id": str, "ttl_ms": int,
     "attributes": {"region": str, "priority": int, ...},
     "labels": [str, ...]}
"""
from __future__ import annotations

from typing import Any

# 协议常量
V1 = 1
V2 = 2

# v1 的封闭枚举（字符串）。v2 的 kind 改为开放的整数码。
V1_KINDS = ("INFO", "WARN", "ERROR")
# v2 中与 v1 对应的已知码；大于 3 的码都是“本端未知枚举”。
V2_KNOWN_KINDS = (1, 2, 3)
V2_KIND_TO_V1 = {1: "INFO", 2: "WARN", 3: "ERROR"}
# 未知枚举降级时的兜底码
V1_FALLBACK_KIND = "ALERT"

# v2 相比 v1 多出的可选字段（点路径形式）。
# 注意：attributes.region / attributes.priority 也是 v2 新增，
# 但 attributes 这个容器整体在 v1 没有对应物，按顶层容器记录即可；
# 这里保留叶子路径用于逐字段还原核对。
V2_ONLY_FIELDS: tuple[str, ...] = (
    "trace_id",
    "ttl_ms",
    "attributes",
    "attributes.region",
    "attributes.priority",
    "labels",
)
V1_REQUIRED_FIELDS: tuple[str, ...] = ("version", "id", "kind", "text")
V2_REQUIRED_FIELDS: tuple[str, ...] = ("version", "id", "kind", "text")


def canonical_bytes(frame: dict[str, Any]) -> bytes:
    """规范序列化：排序键、紧凑分隔、无多余空白。

    所有磁盘占用、信封摘要、比较都以这串字节为准，避免格式噪声。
    """
    import json

    return json.dumps(
        frame, sort_keys=True, separators=(",", ":"), ensure_ascii=False
    ).encode("utf-8")


def v1_frame(id: str, kind: str, text: str) -> dict[str, Any]:
    """构造一帧合法的 v1 消息。"""
    if kind not in V1_KINDS:
        raise ValueError(f"v1 是封闭枚举，{kind!r} 不合法，仅支持 {V1_KINDS}")
    return {"version": V1, "id": id, "kind": kind, "text": text}


def v2_frame(
    id: str,
    kind: int,
    text: str,
    *,
    trace_id: str | None = None,
    ttl_ms: int | None = None,
    attributes: dict[str, Any] | None = None,
    labels: list[str] | None = None,
) -> dict[str, Any]:
    """构造一帧 v2 消息；可选参数保持 None 时键根本不会出现。

    这一点很关键：``"trace_id" not in frame`` 才表示“原来没填”，
    值为 ``None`` 是另一种显式状态，桥不做混淆。
    """
    frame: dict[str, Any] = {"version": V2, "id": id, "kind": kind, "text": text}
    if trace_id is not None:
        frame["trace_id"] = trace_id
    if ttl_ms is not None:
        frame["ttl_ms"] = ttl_ms
    if attributes is not None:
        frame["attributes"] = dict(attributes)
    if labels is not None:
        frame["labels"] = list(labels)
    return frame


def frame_version(frame: dict[str, Any]) -> int:
    version = frame.get("version")
    if version not in (V1, V2):
        raise ValueError(f"无法识别的帧版本: {version!r}")
    return version


def validate(frame: dict[str, Any]) -> None:
    """结构校验，批处理里用于把坏帧归入失败而不是炸掉整批。"""
    version = frame_version(frame)
    required = V1_REQUIRED_FIELDS if version == V1 else V2_REQUIRED_FIELDS
    missing = [k for k in required if k not in frame]
    if missing:
        raise ValueError(f"v{version} 帧缺少必填字段: {missing}")
    if not isinstance(frame["id"], str) or not frame["id"]:
        raise ValueError("id 必须是非空字符串")
    if not isinstance(frame["text"], str):
        raise ValueError("text 必须是字符串")
    if version == V1:
        if frame["kind"] not in V1_KINDS:
            raise ValueError(f"v1 kind 必须是 {V1_KINDS} 之一")
    else:
        if not isinstance(frame["kind"], int) or isinstance(frame["kind"], bool):
            raise ValueError("v2 kind 必须是整数枚举码（开放枚举）")
        if "attributes" in frame and not isinstance(frame["attributes"], dict):
            raise ValueError("attributes 必须是对象")
        if "labels" in frame and not all(isinstance(x, str) for x in frame["labels"]):
            raise ValueError("labels 必须是字符串数组")


# ---- 点路径小工具：溯源清单按点路径记录字段，还原时同样按路径写回 ----

def get_path(obj: dict[str, Any], path: str) -> Any:
    cur: Any = obj
    for part in path.split("."):
        if not isinstance(cur, dict) or part not in cur:
            raise KeyError(path)
        cur = cur[part]
    return cur


def has_path(obj: dict[str, Any], path: str) -> bool:
    try:
        get_path(obj, path)
        return True
    except KeyError:
        return False


def set_path(obj: dict[str, Any], path: str, value: Any) -> None:
    parts = path.split(".")
    cur = obj
    for part in parts[:-1]:
        cur = cur.setdefault(part, {})
    cur[parts[-1]] = value
