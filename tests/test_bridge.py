"""消息桥单元测试：python3 -I -m unittest -v tests.test_bridge"""
from __future__ import annotations

import os
import sys
import tempfile
import unittest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from message_bridge import (
    FALLBACK,
    STRICT,
    ConflictingProvenanceError,
    DowngradeError,
    MessageBridge,
    OldEndpointRejection,
    ProvenanceMismatchError,
    SideStore,
    canonical_bytes,
    classify_fields,
    restore,
    unwrap,
    upgrade,
    v1_frame,
    v2_frame,
    wrap,
)
from message_bridge.envelope import (
    PassthroughEndpoint,
    RejectingEndpoint,
    TypedReserializeEndpoint,
)


class ConverterTests(unittest.TestCase):
    def setUp(self):
        self.full = v2_frame(
            "m1", 3, "过热", trace_id="t1", ttl_ms=500,
            attributes={"region": "east", "priority": 2}, labels=["a", "b"],
        )
        self.sparse = v2_frame("m2", 1, "心跳")

    def test_downgrade_records_absent_vs_dropped(self):
        bridge = MessageBridge()
        item_full = bridge.to_old(self.full)
        item_sparse = bridge.to_old(self.sparse)
        cls_full = classify_fields(item_full.manifest)
        cls_sparse = classify_fields(item_sparse.manifest)

        self.assertIn("trace_id", cls_full["present_and_restored"])
        self.assertIn("attributes.region", cls_full["present_and_restored"])
        self.assertIn("labels", cls_full["present_and_restored"])
        self.assertEqual(cls_full["originally_absent"], [])

        self.assertEqual(
            sorted(cls_sparse["originally_absent"]),
            ["attributes", "labels", "trace_id", "ttl_ms"],
        )
        self.assertEqual(cls_sparse["present_and_restored"], [])

    def test_roundtrip_with_sidestore_is_byte_identical(self):
        with tempfile.TemporaryDirectory() as tmp:
            bridge = MessageBridge(side_store=SideStore(os.path.join(tmp, "s.jsonl")))
            for frame in (self.full, self.sparse):
                item = bridge.to_old(frame)
                back = bridge.from_old(item.wire)
                self.assertEqual(back.frame, frame)
                self.assertEqual(canonical_bytes(back.frame), canonical_bytes(frame))

    def test_no_provenance_all_optional_fields_ambiguous(self):
        bridge = MessageBridge()
        item = bridge.to_old(self.full)
        result = bridge.from_old(item.wire)
        self.assertEqual(result.provenance, "none")
        self.assertIn("trace_id", result.ambiguous_fields())
        # 裸升级只保留 v1 表达过的公共字段
        self.assertEqual(set(result.frame), {"version", "id", "kind", "text"})

    def test_unknown_enum_fallback_roundtrip(self):
        frame = v2_frame("m3", 99, "新设备", trace_id="t9")
        bridge = MessageBridge(policy=FALLBACK)
        item = bridge.to_old(frame)
        self.assertEqual(item.wire["kind"], "ALERT")
        result = restore(item.wire, item.manifest)
        self.assertEqual(result.frame, frame)
        self.assertEqual(result.enum_restored[0]["original"], 99)

    def test_unknown_enum_strict_keeps_full_frame(self):
        frame = v2_frame("m4", 99, "新设备", labels=["x"])
        bridge = MessageBridge(policy=STRICT)
        with self.assertRaises(DowngradeError):
            bridge.to_old(frame)
        batch = bridge.send_batch([frame])
        self.assertTrue(batch.half_failed or len(batch.failures) == 1)
        self.assertIs(bridge.retry_queue[0], frame)  # 原帧本身，未被改写

    def test_bare_upgrade_cannot_recover_alert(self):
        with self.assertRaises(ValueError):
            upgrade({"version": 1, "id": "x", "kind": "ALERT", "text": "y"})

    def test_forward_compat_unknown_field_is_preserved_in_manifest(self):
        frame = v2_frame("m5", 1, "x")
        frame["future_field"] = {"nested": [1, 2, 3]}
        bridge = MessageBridge()
        item = bridge.to_old(frame)
        self.assertEqual(item.manifest["unknown_fields"],
                         [{"path": "future_field", "value": frame["future_field"]}])
        result = restore(item.wire, item.manifest)
        self.assertEqual(result.frame["future_field"], frame["future_field"])

    def test_cross_version_unknown_reason_stays_unresolved(self):
        manifest = {
            "manifest_version": 1, "bridge_id": "bridge/9.9", "policy": FALLBACK,
            "mapped": [{"path": "id", "value": "m"}, {"path": "text", "value": "x"}],
            "enums": [{"path": "kind", "original": 7, "mapped_to": "ALERT",
                       "status": "fallback"}],
            "dropped": [{"path": "trace_id", "value": "t",
                         "reason": "future_renamed_reason"}],
            "absent": [{"path": "labels"}], "unknown_fields": [],
        }
        result = restore(
            {"version": 1, "id": "m", "kind": "ALERT", "text": "x"}, manifest
        )
        self.assertEqual(result.unresolved[0]["path"], "trace_id")
        self.assertEqual(result.frame["kind"], 7)  # 枚举仍可还原
        self.assertNotIn("trace_id", result.frame)
        self.assertEqual(result.originally_absent, ["labels"])


class SideStoreTests(unittest.TestCase):
    def test_persistence_rebuild_and_conflict(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = os.path.join(tmp, "s.jsonl")
            store = SideStore(path)
            frame = v2_frame("m1", 1, "x", trace_id="t")
            _, manifest = __import__(
                "message_bridge.converter", fromlist=["downgrade"]
            ).downgrade(frame)
            store.put(frame, manifest)
            self.assertGreater(store.disk_bytes(), 0)

            # 幂等重复投递不重复落盘
            size_before = store.disk_bytes()
            store.put(frame, manifest)
            self.assertEqual(store.disk_bytes(), size_before)
            self.assertEqual(len(store), 1)

            # 同 id 不同内容拒绝覆盖
            other = v2_frame("m1", 1, "完全不同的正文", trace_id="t2")
            with self.assertRaises(ConflictingProvenanceError):
                store.put(other, manifest)

            # 重建实例后索引可恢复
            reopened = SideStore(path)
            self.assertEqual(reopened.get("m1").original_v2, frame)

            self.assertTrue(reopened.evict("m1"))
            self.assertIsNone(reopened.get("m1"))


class EnvelopeTests(unittest.TestCase):
    def test_three_old_endpoint_behaviors(self):
        frame = v2_frame("m1", 2, "x", trace_id="t", labels=["l"])
        bridge = MessageBridge(use_envelope=True)
        envelope = bridge.to_old(frame).wire

        # 透传：溯源完整，可还原
        back = PassthroughEndpoint().process(envelope)
        bare, original, manifest = unwrap(back)
        self.assertEqual(original, frame)
        self.assertEqual(restore(bare, manifest, provenance="envelope").frame, frame)

        # 类型化重序列化：扩展键被剥，消息本身还在但溯源没了
        back2 = TypedReserializeEndpoint().process(envelope)
        self.assertNotIn("x_provenance", back2)
        lost = MessageBridge().from_old(back2)
        self.assertEqual(lost.provenance, "none")

        # 严格旧端：直接拒收
        with self.assertRaises(OldEndpointRejection):
            RejectingEndpoint().process(envelope)
        # 同端接受裸 v1 -> 旁路保存可规避
        plain = MessageBridge().to_old(frame).wire
        self.assertEqual(RejectingEndpoint().process(plain), plain)

    def test_envelope_tamper_detection(self):
        frame = v2_frame("m1", 2, "x", trace_id="t")
        bridge = MessageBridge(use_envelope=True)
        envelope = bridge.to_old(frame).wire
        envelope["text"] = "被改过的正文"
        with self.assertRaises(OldEndpointRejection):
            unwrap(envelope)

    def test_sidestore_tamper_detection(self):
        item = MessageBridge().to_old(v2_frame("m1", 2, "x", trace_id="t"))
        wire = item.wire
        wire["id"] = "m1"
        wire["text"] = "被改过的正文"
        with self.assertRaises(ProvenanceMismatchError):
            restore(wire, item.manifest)


class BatchAndRetryTests(unittest.TestCase):
    def test_mixed_batch_half_failure_and_retry_with_other_converter(self):
        frames = [
            v1_frame("old", "INFO", "旧消息"),
            v2_frame("ok1", 1, "新消息", trace_id="t"),
            v2_frame("bad", 99, "未知枚举"),
            {"version": 2, "id": "", "kind": 1, "text": "坏帧"},
        ]
        strict = MessageBridge(policy=STRICT, bridge_id="bridge/1.0")
        result = strict.send_batch(frames)
        self.assertTrue(result.half_failed)
        self.assertEqual([d.id for d in result.delivered], ["old", "ok1"])
        self.assertEqual(len(result.failures), 2)
        self.assertEqual(len(strict.retry_queue), 1)  # 坏帧不入队
        self.assertEqual(strict.retry_queue[0], frames[2])

        with tempfile.TemporaryDirectory() as tmp:
            v11 = MessageBridge(
                policy=FALLBACK, bridge_id="bridge/1.1",
                side_store=SideStore(os.path.join(tmp, "v11.jsonl")),
            )
            retried = strict.retry_pending(v11)
            self.assertEqual(len(retried), 1)
            self.assertEqual(v11.bridge_id, "bridge/1.1")
            restored = v11.from_old(retried[0].wire)
            self.assertEqual(restored.frame, frames[2])  # 原帧无损还原
            self.assertEqual(strict.retry_queue, [])

    def test_strict_retry_failure_remains_queued_in_other_bridge(self):
        strict_a = MessageBridge(policy=STRICT, bridge_id="bridge/1.0")
        strict_b = MessageBridge(policy=STRICT, bridge_id="bridge/1.1")
        frame = v2_frame("bad", 99, "x")
        strict_a.send_batch([frame])
        with self.assertRaises(DowngradeError):
            strict_a.retry_pending(strict_b)
        self.assertEqual(strict_b.retry_queue, [frame])
        self.assertEqual(strict_a.retry_queue, [])


if __name__ == "__main__":
    unittest.main()
