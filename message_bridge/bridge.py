"""转换门面：单条/批处理、重试队列，以及两种溯源方式的统一接线。"""
from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any

from .converter import (
    DEFAULT_BRIDGE_ID,
    FALLBACK,
    DowngradeError,
    RestoreResult,
    classify_fields,
    downgrade,
    restore,
    upgrade,
)
from .envelope import PROVENANCE_KEY, unwrap, wrap
from .schema import V1, V2, frame_version, validate
from .sidestore import SideStore


@dataclass
class DowngradeFailure:
    """半批失败中的单条失败记录；原帧完整保留在重试队列里。"""

    frame: dict[str, Any]
    bridge_id: str
    path: str
    unknown_value: Any
    reason: str


@dataclass
class DeliveredItem:
    id: str
    wire: dict[str, Any]            # 实际发给旧端的帧（裸 v1 或信封）
    manifest: dict[str, Any] | None
    original: dict[str, Any] | None # 原 v2 帧；v1 直通时为 None
    mode: str                       # "downgraded" | "v1_passthrough"


@dataclass
class BatchResult:
    delivered: list[DeliveredItem] = field(default_factory=list)
    failures: list[DowngradeFailure] = field(default_factory=list)

    @property
    def half_failed(self) -> bool:
        return bool(self.delivered) and bool(self.failures)

    def summary(self) -> str:
        return (
            f"共 {len(self.delivered) + len(self.failures)} 条："
            f"成功 {len(self.delivered)}，失败 {len(self.failures)}"
            + ("（半批失败）" if self.half_failed else "")
        )


class MessageBridge:
    """消息桥实例。

    Parameters
    ----------
    policy:
        ``fallback``（默认）未知枚举兜底为 ALERT；``strict`` 拒绝降级并入队。
    side_store:
        传入 :class:`SideStore` 即启用旁路保存；线上帧保持纯 v1。
    use_envelope:
        True 时把溯源封进 v1 扩展键（见 envelope.py 的兼容风险）。
    """

    def __init__(
        self,
        *,
        policy: str = FALLBACK,
        bridge_id: str = DEFAULT_BRIDGE_ID,
        side_store: SideStore | None = None,
        use_envelope: bool = False,
    ):
        self.policy = policy
        self.bridge_id = bridge_id
        self.side_store = side_store
        self.use_envelope = use_envelope
        # strict 失败的完整原帧队列；重试前一个字节都不会丢
        self.retry_queue: list[dict[str, Any]] = []

    # ---- 新端 -> 旧端 --------------------------------------------------

    def to_old(self, frame_v2: dict[str, Any]) -> DeliveredItem:
        frame_v1, manifest = downgrade(
            frame_v2, policy=self.policy, bridge_id=self.bridge_id
        )
        if self.side_store is not None:
            self.side_store.put(frame_v2, manifest)
        wire = (
            wrap(frame_v1, frame_v2, manifest)
            if self.use_envelope
            else frame_v1
        )
        return DeliveredItem(
            id=frame_v2["id"],
            wire=wire,
            manifest=manifest,
            original=frame_v2,
            mode="downgraded",
        )

    def send_batch(self, frames: list[dict[str, Any]]) -> BatchResult:
        """混合格式批处理：v1 校验后直通，v2 逐条降级，失败不拖垮整批。"""
        result = BatchResult()
        for frame in frames:
            try:
                validate(frame)
                version = frame_version(frame)
                if version == V1:
                    result.delivered.append(
                        DeliveredItem(
                            id=frame["id"], wire=dict(frame),
                            manifest=None, original=None,
                            mode="v1_passthrough",
                        )
                    )
                    continue
                result.delivered.append(self.to_old(frame))
            except DowngradeError as exc:
                self.retry_queue.append(exc.frame)
                result.failures.append(
                    DowngradeFailure(
                        frame=exc.frame,
                        bridge_id=self.bridge_id,
                        path=exc.path,
                        unknown_value=exc.unknown_value,
                        reason="strict_unknown_enum",
                    )
                )
            except ValueError as exc:
                # 坏帧不进重试队列（重试也不会好），单独失败
                result.failures.append(
                    DowngradeFailure(
                        frame=frame, bridge_id=self.bridge_id,
                        path="-", unknown_value=None, reason=f"invalid_frame: {exc}",
                    )
                )
        return result

    # ---- 旧端 -> 新端 --------------------------------------------------

    def from_old(self, wire_frame: dict[str, Any]) -> RestoreResult:
        """旧端退回消息的还原入口，自动识别信封 / 旁路 / 无溯源三种情况。"""
        # 1) 信封方式：溯源随帧回来
        if PROVENANCE_KEY in wire_frame:
            bare_v1, _original_v2, manifest = unwrap(wire_frame)
            return restore(bare_v1, manifest, provenance="envelope")

        # 2) 旁路方式：按 id 查本地溯源
        record = self.side_store.get(wire_frame["id"]) if self.side_store else None
        if record is not None:
            return restore(wire_frame, record.manifest, provenance="sidestore")

        # 3) 裸退回：只能裸升级，v2 独有字段全部 ambiguous
        return RestoreResult(frame=upgrade(wire_frame), provenance="none")

    # ---- 跨版本重试 ----------------------------------------------------

    def retry_pending(self, other: "MessageBridge") -> list[DeliveredItem]:
        """把本桥 strict 失败的原帧交给另一个转换器重试。

        队列里保存的是**完整 v2 原帧**而非残缺 v1 帧，因此重试成功时
        信息无损；若另一转换器也失败，原帧仍保留在其队列中。
        """
        pending = self.retry_queue
        self.retry_queue = []
        delivered: list[DeliveredItem] = []
        for frame in pending:
            try:
                delivered.append(other.to_old(frame))
            except DowngradeError as exc:
                other.retry_queue.append(exc.frame)
                raise
        return delivered

    @staticmethod
    def field_classification(manifest: dict[str, Any] | None) -> dict[str, list[str]]:
        return classify_fields(manifest)
