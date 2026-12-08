"""本地消息格式桥：v1（旧端）与 v2（新端）双向转换。

公共入口：
- :class:`MessageBridge`       转换门面，含批处理与重试
- :class:`SideStore`           旁路保存溯源
- :mod:`message_bridge.envelope`  封回原始帧方式与模拟旧端
- :class:`DowngradeError`      严格策略下的降级失败
"""
from .bridge import (
    BatchResult,
    DowngradeFailure,
    MessageBridge,
    RestoreResult,
)
from .converter import (
    FALLBACK,
    STRICT,
    DowngradeError,
    ProvenanceMismatchError,
    classify_fields,
    downgrade,
    restore,
    upgrade,
)
from .envelope import (
    OldEndpointRejection,
    PassthroughEndpoint,
    RejectingEndpoint,
    TypedReserializeEndpoint,
    unwrap,
    wrap,
)
from .schema import V1, V2, V2_ONLY_FIELDS, canonical_bytes, v1_frame, v2_frame
from .sidestore import ConflictingProvenanceError, SideStore

__all__ = [
    "MessageBridge",
    "BatchResult",
    "DowngradeFailure",
    "RestoreResult",
    "SideStore",
    "ConflictingProvenanceError",
    "DowngradeError",
    "ProvenanceMismatchError",
    "FALLBACK",
    "STRICT",
    "downgrade",
    "upgrade",
    "restore",
    "classify_fields",
    "wrap",
    "unwrap",
    "PassthroughEndpoint",
    "TypedReserializeEndpoint",
    "RejectingEndpoint",
    "OldEndpointRejection",
    "canonical_bytes",
    "v1_frame",
    "v2_frame",
    "V1",
    "V2",
    "V2_ONLY_FIELDS",
]
