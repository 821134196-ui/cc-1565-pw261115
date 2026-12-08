#!/usr/bin/env python3
"""消息桥端到端演示。

运行（在 /workspace 下）：
    python3 -I demo.py

覆盖：
  1. 字段溯源：区分“原来没填”与“转换时丢了”
  2. 未知枚举：fallback 可往返 / strict 进重试队列
  3. 两种溯源方式的磁盘与线路开销实测
  4. 混合格式批处理的半批失败
  5. 跨版本转换器重试的输入核对
  6. 旧端三种行为对信封方式的兼容性
  7. 不可往返信息清单与防篡改
"""
from __future__ import annotations

import os
import sys
import tempfile

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from message_bridge import (  # noqa: E402
    BatchResult,
    FALLBACK,
    STRICT,
    MessageBridge,
    OldEndpointRejection,
    SideStore,
    canonical_bytes,
    v1_frame,
    v2_frame,
)
from message_bridge.envelope import (  # noqa: E402
    PROVENANCE_KEY,
    PassthroughEndpoint,
    RejectingEndpoint,
    TypedReserializeEndpoint,
    envelope_overhead_bytes,
)

SEP = "=" * 78


def hr(title: str) -> None:
    print(f"\n{SEP}\n{title}\n{SEP}")


def show(title: str, obj) -> None:
    print(f"-- {title}")
    print("   " + canonical_bytes(obj).decode("utf-8"))


def main() -> None:
    tmp = tempfile.mkdtemp(prefix="msgbridge-")
    side_path = os.path.join(tmp, "provenance.jsonl")

    # 三类 v2 消息：全字段 / 部分字段 / 枚举未知
    full = v2_frame(
        "m-full", 2, "磁盘水位 87%",
        trace_id="tr-9f31", ttl_ms=60_000,
        attributes={"region": "cn-north", "priority": 7},
        labels=["infra", "p0"],
    )
    sparse = v2_frame("m-sparse", 1, "心跳正常")  # 可选字段全部没填
    unknown_enum = v2_frame(
        "m-enum", 91, "新设备类型上报",
        trace_id="tr-77", labels=["iot"],
    )  # kind=91 是本端不认识的开放枚举码

    # ------------------------------------------------------------------
    hr("场景 1：“原来没填” vs “转换时丢了”——必须靠溯源清单区分")
    bridge = MessageBridge(policy=FALLBACK, side_store=SideStore(side_path))
    delivered_full = bridge.to_old(full)
    delivered_sparse = bridge.to_old(sparse)
    show("full 降级后的裸 v1（线上帧，trace_id/labels 等全部消失）",
         delivered_full.wire)
    show("sparse 降级后的裸 v1（线上看起来同样没有任何可选字段）",
         delivered_sparse.wire)

    print("\n退回后的字段三分类（有旁路溯源）：")
    for name, item in (("full", delivered_full), ("sparse", delivered_sparse)):
        cls = bridge.field_classification(item.manifest)
        print(f"  {name:7s} 已填并还原={cls['present_and_restored']}")
        print(f"  {'':7s} 原本就 absent={cls['originally_absent']}")
        print(f"  {'':7s} 无法判定    ={cls['ambiguous']}")

    restored_full = bridge.from_old(delivered_full.wire)
    restored_sparse = bridge.from_old(delivered_sparse.wire)
    assert restored_full.frame == full, "full 应字节级还原"
    assert restored_sparse.frame == sparse, "sparse 应字节级还原（含“没填”状态）"
    print("  => 两帧均字节级还原；裸 v1 完全相同的两帧，靠清单区分了来历。")

    print("\n对照：没有溯源的裸退回（模拟旁路记录被 GC 后消息才退回）")
    bare_bridge = MessageBridge(policy=FALLBACK)
    bare_result = bare_bridge.from_old(delivered_full.wire)
    print(f"  provenance={bare_result.provenance}，"
          f"ambiguous 字段={bare_result.ambiguous_fields()}")
    assert bare_result.provenance == "none"
    assert set(bare_result.ambiguous_fields()) >= {"trace_id", "labels", "ttl_ms"}
    print("  => 无溯源时新端只能回答“不知道”，不能断言字段原本 absent。")

    # ------------------------------------------------------------------
    hr("场景 2：未知枚举 kind=91 —— fallback 可往返，strict 保原帧入队")
    fallback_bridge = MessageBridge(policy=FALLBACK)
    item = fallback_bridge.to_old(unknown_enum)
    show("fallback：降级为 ALERT 兜底码，原值在清单里", item.wire)
    # fallback_bridge 没挂溯源存储，这里直接用清单演示带溯源的还原路径
    from message_bridge.converter import restore

    r = restore(item.wire, item.manifest)
    assert r.frame == unknown_enum and r.enum_restored, "枚举应随清单还原"
    print(f"  => 还原 kind={r.frame['kind']}（来自清单原值，"
          f"而不是把 ALERT 当成新的合法枚举），枚举还原记录={r.enum_restored}")

    strict_bridge = MessageBridge(policy=STRICT, bridge_id="message-bridge/1.0")
    strict_batch = strict_bridge.send_batch([full, unknown_enum, sparse])
    print(f"\nstrict 批处理：{strict_batch.summary()}")
    print(f"  重试队列长度={len(strict_bridge.retry_queue)}，"
          f"队头原帧 kind={strict_bridge.retry_queue[0]['kind']}（91 原样保留）")
    assert strict_bridge.retry_queue == [unknown_enum]
    assert strict_bridge.retry_queue[0] is unknown_enum

    # ------------------------------------------------------------------
    hr("场景 3：旁路保存 vs 封回原始帧 —— 磁盘 / 线路 / 旧端兼容实测")
    n_msgs = 50
    many = [
        v2_frame(
            f"m-{i:03d}", (i % 3) + 1, f"消息文本 {i} " * 2,
            trace_id=f"tr-{i}", ttl_ms=1000 * i,
            attributes={"region": "cn-east", "priority": i % 9},
            labels=["batch", f"tag-{i % 5}"],
        )
        for i in range(n_msgs)
    ]
    store_path_a = os.path.join(tmp, "a.jsonl")
    side_bridge = MessageBridge(side_store=SideStore(store_path_a))
    # 信封方式不需要旁路盘；这里刻意不挂 SideStore，磁盘占用记 0
    env_bridge = MessageBridge(use_envelope=True)
    side_wires, env_wires = [], []
    for f in many:
        side_wires.append(side_bridge.to_old(f).wire)
        env_wires.append(env_bridge.to_old(f).wire)

    side_disk = side_bridge.side_store.disk_bytes()
    side_wire_total = sum(len(canonical_bytes(w)) for w in side_wires)
    env_wire_total = sum(len(canonical_bytes(w)) for w in env_wires)
    print(f"消息数={n_msgs}")
    print(f"{'指标':<34}{'旁路保存':>14}{'封回原始帧':>14}")
    print("-" * 62)
    print(f"{'旁路磁盘占用 (字节)':<32}{side_disk:>14}{0:>14}")
    print(f"{'线路总字节 (发给旧端)':<30}{side_wire_total:>14}{env_wire_total:>14}")
    print(f"{'每条线路额外开销 (字节)':<28}"
          f"{0:>14}{env_wire_total - side_wire_total:>14}")
    print(f"{'单帧信封膨胀示例 (字节)':<28}"
          f"{0:>14}{envelope_overhead_bytes(item.wire, unknown_enum, item.manifest):>14}")
    print(f"{'旧端看到的帧':<32}{'纯 v1':>14}{'v1+未知键':>14}")
    print("\n结论：")
    print("  旁路：线上零膨胀、旧端零感知；成本是每消息一份磁盘（"
          f"实测均 {side_disk // n_msgs} B/条）与 TTL/GC 运维。")
    print("  信封：不占旁路盘，但每条线路携带完整原帧+清单（"
          f"实测均多 {(env_wire_total - side_wire_total) // n_msgs} B/条），")
    print("        且能否工作完全取决于旧端对未知字段的态度（见场景 6）。")

    # ------------------------------------------------------------------
    hr("场景 4：混合格式半批失败 —— 成功的投递，失败的原帧入队")
    mixed_batch: list = [
        v1_frame("old-1", "INFO", "一条旧格式消息"),
        full,
        unknown_enum,                       # strict 下失败
        v2_frame("m-badkind", 2, "坏枚举", trace_id="tr-x"),
        v1_frame("old-2", "ERROR", "另一条旧格式"),
        {"version": 2, "id": "", "kind": 1, "text": "坏帧：空 id"},  # 结构失败
    ]
    strict_mixed = MessageBridge(policy=STRICT, bridge_id="message-bridge/1.0")
    result: BatchResult = strict_mixed.send_batch(mixed_batch)
    print(result.summary())
    for d in result.delivered:
        print(f"  成功 id={d.id:<10} mode={d.mode}")
    for fail in result.failures:
        print(f"  失败 id={fail.frame.get('id') or '<空>'!r:<10} "
              f"reason={fail.reason} value={fail.unknown_value!r}")
    assert result.half_failed
    # m-badkind 的 kind=2 是合法码、只是名字吓人，正常投递；坏帧不入重试队列
    assert [d.id for d in result.delivered] == [
        "old-1", "m-full", "m-badkind", "old-2",
    ]
    assert len(strict_mixed.retry_queue) == 1
    assert strict_mixed.retry_queue[0] is unknown_enum  # 完整原帧，非残缺 v1

    # ------------------------------------------------------------------
    hr("场景 5：另一个版本转换器重试 —— 输入核对与可还原信息")
    # v1.1 转换器：认识新枚举 91 -> ALERT 的官方映射表，采用 fallback
    v11 = MessageBridge(policy=FALLBACK, bridge_id="message-bridge/1.1",
                        side_store=SideStore(os.path.join(tmp, "v11.jsonl")))
    retried = strict_mixed.retry_pending(v11)
    retried_item = retried[0]
    print(f"重试输入：队列中原帧 == 初始 v2 原帧？"
          f" {retried_item.original == unknown_enum}")
    print(f"清单由谁产出：{retried_item.manifest['bridge_id']}（"
          f"失败于 {strict_mixed.bridge_id}），策略={retried_item.manifest['policy']}")
    rr = v11.from_old(retried_item.wire)
    print(f"还原结果：{canonical_bytes(rr.frame).decode()}")
    assert rr.frame == unknown_enum, "完整原帧重试应无损还原"
    print("  => 可还原：全部字段（队列存的是原帧，不是降级残帧）。")

    print("\n跨版本清单前向/后向核对：v1.1 写入一个 v1.0 不认识的 dropped reason")
    future_manifest = {
        "manifest_version": 1,
        "bridge_id": "message-bridge/1.3",
        "policy": FALLBACK,
        "mapped": [
            {"path": "id", "value": "m-future"},
            {"path": "text", "value": "x"},
        ],
        "enums": [{"path": "kind", "original": 5, "mapped_to": "ALERT",
                   "status": "fallback"}],
        "dropped": [
            {"path": "trace_id", "value": "tr-1", "reason": "v1_no_field"},
            {"path": "quantum_hint", "value": [1, 2],
             "reason": "v13_schema_renamed"},  # 老版本没见过的 reason
        ],
        "absent": [{"path": "ttl_ms"}, {"path": "attributes"}, {"path": "labels"}],
        "unknown_fields": [],
    }
    old_v1 = {"version": 1, "id": "m-future", "kind": "ALERT", "text": "x"}
    cross = v11.from_old  # 复用桥实例；直接调 restore 演示
    from message_bridge.converter import restore as do_restore

    cross_result = do_restore(old_v1, future_manifest)
    print(f"  已还原={cross_result.restored}")
    print(f"  原本 absent={cross_result.originally_absent}")
    print(f"  未决（不能往返的部分）={cross_result.unresolved}")
    assert cross_result.frame.get("trace_id") == "tr-1"
    assert "quantum_hint" not in cross_result.frame
    assert cross_result.unresolved[0]["reason"] == "v13_schema_renamed"
    print("  => trace_id 按稳定 reason 还原；新 reason 字段保持未决而不是静默丢弃。")

    # ------------------------------------------------------------------
    hr("场景 6：三种旧端行为 —— 信封方式的兼容边界")
    env_item = MessageBridge(use_envelope=True).to_old(full)
    assert PROVENANCE_KEY in env_item.wire
    endpoints = [PassthroughEndpoint(), TypedReserializeEndpoint(),
                 RejectingEndpoint()]
    plain_item = MessageBridge().to_old(full)
    for ep in endpoints:
        print(f"\n[{ep.label}]")
        try:
            back_env = ep.process(env_item.wire)
            back_plain = ep.process(plain_item.wire)
            has_prov = PROVENANCE_KEY in back_env
            print(f"  信封帧：通过，溯源保留={has_prov}；裸 v1 帧：通过")
            if not has_prov:
                print("  => 溯源被类型化重序列化剥离，from_old 退化为裸升级，"
                      "可选字段全部 ambiguous")
                lost = MessageBridge().from_old(back_env)
                assert lost.provenance == "none"
        except OldEndpointRejection as exc:
            print(f"  信封帧：拒收（{exc}）")
            # 同样的旧端对裸 v1 的态度
            try:
                ep.process(plain_item.wire)
                print("  裸 v1 帧：通过 —— 换成旁路保存即可规避该兼容问题")
            except OldEndpointRejection as exc2:
                print(f"  裸 v1 帧同样拒收（{exc2}）——属于枚举兜底码问题，与溯源方式无关")

    # ------------------------------------------------------------------
    hr("场景 7：不能往返的信息汇总 + 防篡改")
    print("以下信息一旦失去溯源就无法从 v1 退回帧恢复：")
    print("  1) v2 独有可选字段的值（trace_id/ttl_ms/attributes/labels）")
    print("  2) 字段“原本 absent”这一事实本身（裸帧里 absent 与 dropped 同形）")
    print("  3) fallback 枚举的原始整数码（v1 只剩 ALERT 字符串）")
    print("  4) 前向兼容的未知字段（老转换器连键名都不认识）")
    print("  5) 被 GC 的旁路记录 / 被旧端剥离的信封，等同溯源永久丢失")

    tampered = dict(plain_item.wire)
    tampered["text"] = "磁盘水位 12%（被旧端外的系统改过）"
    from message_bridge.converter import ProvenanceMismatchError

    try:
        do_restore(tampered, plain_item.manifest)
    except ProvenanceMismatchError as exc:
        print(f"\n防篡改生效：{exc}")
    else:
        raise AssertionError("篡改帧必须被摘要/字段核对拦下")

    print("\n全部断言通过。临时旁路文件目录：" + tmp)


if __name__ == "__main__":
    main()
