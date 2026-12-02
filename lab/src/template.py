"""LAB 18 Starter Template — Day 18: Data Pipelines (LogiX-VN Zero-Key Edition).

Complete the 7 numbered TODO functions across the 5 Core Milestones:
- Milestone 1 (Core): run_delete_visibility_drill
- Milestone 2 (Core): write_order_and_outbox_atomic, route_outbox_event
- Milestone 3 (Core — Primary Grading Proof): consume_batch_with_sink, run_crash_and_replay_proof
- Milestone 4 (Core): run_slot_hygiene_drill
- Milestone 5 (Core): check_schema_evolution_backward

Run smoke test anytime:
    python lab/src/template.py
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any, Dict, List, Optional

from pipeline_engine import (
    CodSinkTable,
    KafkaMessage,
    LocalKafkaBroker,
    LocalSchemaRegistry,
    SimulatedCrashError,
    SourceDatabase,
)

RAW_DATA_DIR = Path(__file__).resolve().parent.parent / "raw-data"


# =============================================================================
# MILESTONE 1 (Core · 15m): Delete Visibility — Batch vs. Log-Based CDC
# =============================================================================
def run_delete_visibility_drill(
    seed_path: Optional[Path] = None,
    delete_shipment_id: str = "LX-DEL-001",
    hop_shipment_id: str = "LX-HOP-001",
) -> Dict[str, Any]:
    """TODO 1: Demonstrate that nightly batch misses hard-delete & intermediate states,
    while log-based CDC emits intermediate updates, delete event (op='d'), and tombstone (value=None).

    Expected return keys:
        - batch_shipment_ids: List[str]
        - batch_saw_delete: bool  (should be False)
        - batch_saw_intermediate_failed: bool  (should be False)
        - cdc_delete_events: List[Dict[str, Any]]  (events with op == 'd' for delete_shipment_id)
        - tombstone_events: List[Dict[str, Any]]  (events with key == delete_shipment_id and value is None)
        - cdc_hop_statuses: List[str]  (ordered statuses captured in WAL for hop_shipment_id)
    """
    # TODO 1: Implement Milestone 1 using SourceDatabase:
    # 1. Load seed shipments from seed_path (default: RAW_DATA_DIR / "logix_shipments_seed.json")
    # 2. Create replication slot "logix_m1_slot" at start_lsn=0
    # 3. Insert all seed shipments
    # 4. Update hop_shipment_id: IN_TRANSIT -> DELIVERY_FAILED -> COD_COLLECTED
    # 5. Hard-delete delete_shipment_id
    # 6. Compare extract_nightly_batch() vs. read_cdc_events("logix_m1_slot", include_tombstones=True)
    path = Path(seed_path) if seed_path is not None else RAW_DATA_DIR / "logix_shipments_seed.json"
    seed_rows: List[Dict[str, Any]] = json.loads(path.read_text(encoding="utf-8"))

    db = SourceDatabase()
    # Slot phải tồn tại trước mọi lần ghi để CDC bắt được toàn bộ lịch sử từ LSN 0.
    slot_name = "logix_m1_slot"
    db.create_replication_slot(slot_name, start_lsn=0)

    for row in seed_rows:
        db.insert_shipment(row)

    # Vận đơn đi qua trạng thái trung gian DELIVERY_FAILED rồi mới tới trạng thái cuối.
    for status, ts_ms in (
        ("IN_TRANSIT", 1764661000000),
        ("DELIVERY_FAILED", 1764662000000),
        ("COD_COLLECTED", 1764663000000),
    ):
        db.update_shipment_status(hop_shipment_id, status, ts_ms)

    db.hard_delete_shipment(delete_shipment_id, 1764664000000)

    # Luồng 1 — nightly batch: chỉ thấy ảnh chụp trạng thái hiện tại của bảng.
    batch_rows = db.extract_nightly_batch(since_ts_ms=0)
    batch_shipment_ids = [r["shipment_id"] for r in batch_rows]
    batch_hop_statuses = [r["status"] for r in batch_rows if r["shipment_id"] == hop_shipment_id]

    # Luồng 2 — log-based CDC: đọc WAL qua replication slot, gồm cả delete và tombstone.
    cdc_events = db.read_cdc_events(slot_name, include_tombstones=True, advance_slot=True)

    cdc_delete_events: List[Dict[str, Any]] = []
    tombstone_events: List[Dict[str, Any]] = []
    cdc_hop_statuses: List[str] = []
    for event in cdc_events:  # read_cdc_events trả về theo thứ tự LSN tăng dần
        value = event["value"]
        if value is None:
            # Tombstone có value=None: xử lý trước khi truy cập payload.
            if event["key"] == delete_shipment_id:
                tombstone_events.append(event)
            continue
        if event["key"] == delete_shipment_id and value.get("op") == "d":
            cdc_delete_events.append(event)
        if event["key"] == hop_shipment_id and value.get("after"):
            cdc_hop_statuses.append(value["after"]["status"])

    return {
        "batch_shipment_ids": batch_shipment_ids,
        "batch_saw_delete": delete_shipment_id in batch_shipment_ids,
        "batch_saw_intermediate_failed": "DELIVERY_FAILED" in batch_hop_statuses,
        "cdc_delete_events": cdc_delete_events,
        "tombstone_events": tombstone_events,
        "cdc_hop_statuses": cdc_hop_statuses,
    }


# =============================================================================
# MILESTONE 2 (Core · 20m): Transactional Outbox & Keyed Routing
# =============================================================================
def write_order_and_outbox_atomic(
    db: SourceDatabase,
    order: Dict[str, Any],
    event_id: str,
    event_type: str = "ShipmentCreated",
    fail_after_order: bool = False,
) -> bool:
    """TODO 2: Insert order into `cod_shipments` and outbox record into `outbox_events`
    inside ONE atomic SQLite transaction (`with db.transaction():`).

    If `fail_after_order=True`, raise RuntimeError AFTER inserting the order and BEFORE
    inserting the outbox record so the transaction rolls back BOTH writes.
    Return True on commit.
    """
    # Một transaction duy nhất: hoặc cả order lẫn outbox cùng COMMIT, hoặc cùng ROLLBACK.
    # db.transaction() tự ROLLBACK khi có exception; các lệnh insert bên trong dùng lại
    # transaction đang mở (không tự commit riêng).
    with db.transaction():
        db.insert_shipment(order)
        if fail_after_order:
            # Tiêm lỗi đúng giữa hai lần ghi — điểm mà dual write sẽ để lại order "mồ côi".
            raise RuntimeError("Simulated mid-tx failure between order and outbox writes")
        outbox_event: Dict[str, Any] = {
            "id": event_id,
            "aggregatetype": "Shipment",
            "aggregateid": order["shipment_id"],
            "type": event_type,
            "payload": order,
        }
        if "updated_at_ms" in order:
            outbox_event["created_at_ms"] = order["updated_at_ms"]
        db.insert_outbox_event(outbox_event)
    return True


def route_outbox_event(
    broker: LocalKafkaBroker,
    outbox_record: Dict[str, Any],
    topic_prefix: str = "logix",
) -> KafkaMessage:
    """TODO 3: Simulate Debezium Outbox Event Router SMT.

    Routing rules:
        - Destination topic: f"{topic_prefix}.outbox.event.{outbox_record['aggregatetype']}"
        - Kafka message key: outbox_record["aggregateid"] (guarantees per-shipment partition ordering)
        - Kafka message value: parsed JSON dict from outbox_record["payload"]
        - Headers: {"event_id": outbox_record["id"], "event_type": outbox_record["type"]}
    """
    topic = f"{topic_prefix}.outbox.event.{outbox_record['aggregatetype']}"
    # Key = aggregateid: mọi sự kiện của cùng một vận đơn vào cùng partition -> giữ thứ tự.
    key = str(outbox_record["aggregateid"])
    payload = outbox_record["payload"]
    value = json.loads(payload) if isinstance(payload, (str, bytes)) else payload
    headers = {
        "event_id": str(outbox_record["id"]),
        "event_type": str(outbox_record["type"]),
    }
    return broker.produce(topic=topic, key=key, value=value, headers=headers)


# =============================================================================
# MILESTONE 3 (Core · 30m — Primary Grading Proof): Crash-and-Replay Proof
# =============================================================================
def consume_batch_with_sink(
    broker: LocalKafkaBroker,
    topic: str,
    group_id: str,
    sink: CodSinkTable,
    crash_after_n: Optional[int] = None,
) -> int:
    """TODO 4: Consume uncommitted messages from `broker` (in LSN order via `poll_ordered_by_lsn`)
    and apply them to `sink` using at-least-once semantics (write sink BEFORE committing offset).

    Requirements:
        1. Safely skip tombstone records (`msg.value is None`).
        2. For sink.mode == 'merge':
           - op in ('c', 'u', 'r'): call sink.upsert_shipment(...) using `after` fields + `lsn`
           - op == 'd': call sink.delete_shipment(shipment_id, lsn)
        3. For sink.mode == 'append':
           - op in ('c', 'u', 'r'): call sink.append_shipment(...) using `after` fields + `lsn`
           - op == 'd': ignore (append-only sink cannot delete existing rows)
        4. If `crash_after_n` is set and processed_count == crash_after_n:
           raise SimulatedCrashError(...) BEFORE committing offsets!
        5. After the batch completes without crashing, commit the next offset (`msg.offset + 1`)
           for every touched partition.
        6. Return number of processed messages.
    """
    messages = broker.poll_ordered_by_lsn(topic, group_id)
    processed = 0
    max_offset_by_partition: Dict[int, int] = {}

    for msg in messages:
        prev = max_offset_by_partition.get(msg.partition, -1)
        max_offset_by_partition[msg.partition] = max(prev, msg.offset)

        value = msg.value
        if value is not None:
            # Tombstone (value=None) chỉ báo cho Kafka compaction; không có payload để ghi sink.
            op = value["op"]
            lsn = int(value["lsn"])
            after = value.get("after") or {}
            if op in ("c", "u", "r"):
                row_args = (
                    after["shipment_id"],
                    after["depot_id"],
                    int(after["cod_amount_vnd"]),
                    after["status"],
                    lsn,
                )
                if sink.mode == "merge":
                    sink.upsert_shipment(*row_args)  # idempotent nhờ khóa shipment_id + LSN guard
                else:
                    sink.append_shipment(*row_args)  # INSERT mù: replay sẽ tạo dòng trùng
            elif op == "d" and sink.mode == "merge":
                before = value.get("before") or {}
                sink.delete_shipment(before.get("shipment_id", msg.key), lsn)
            # op == "d" với append sink: bỏ qua, append-only không xóa được dòng cũ.
        processed += 1

        # Crash SAU khi đã ghi sink nhưng TRƯỚC khi commit offset -> replay sẽ đọc lại các tin này.
        if crash_after_n is not None and processed == crash_after_n:
            raise SimulatedCrashError(
                f"Simulated consumer crash after {processed} messages, before offset commit"
            )

    # At-least-once: chỉ commit offset sau khi toàn bộ batch đã ghi vào sink.
    for partition, highest_offset in max_offset_by_partition.items():
        broker.commit_offset(topic, group_id, partition, highest_offset + 1)
    return processed


def run_crash_and_replay_proof(
    events_path: Optional[Path] = None,
    crash_after_n: int = 4,
) -> Dict[str, Any]:
    """TODO 5: Run the primary LAB 18 grading proof on `raw-data/logix_cod_events.jsonl`:
    1. Golden Run (Merge Sink, no crash) -> golden_count, golden_total_cod_vnd, golden_sha256
    2. Crash-and-Replay on Merge Sink (crash after `crash_after_n` msgs before offset commit,
       catch SimulatedCrashError, then replay from prior uncommitted offsets) -> merge_* metrics
    3. Append WITHOUT crash -> append_baseline_* control metrics
    4. Crash-and-Replay on Append Sink -> append_* metrics and replay_extra_rows

    Expected return keys:
        - golden_count: int
        - golden_total_cod_vnd: int
        - golden_sha256: str
        - merge_count: int
        - merge_total_cod_vnd: int
        - merge_sha256: str
        - merge_matches_golden: bool
        - append_count: int
        - append_total_cod_vnd: int
        - append_sha256: str
        - append_corrupted: bool
        - append_baseline_count: int (same append workload, no crash)
        - append_baseline_total_cod_vnd: int
        - append_baseline_sha256: str
        - replay_extra_rows: int (append_count - append_baseline_count)
    """
    path = Path(events_path) if events_path is not None else RAW_DATA_DIR / "logix_cod_events.jsonl"
    events: List[Dict[str, Any]] = [
        json.loads(line)
        for line in path.read_text(encoding="utf-8").splitlines()
        if line.strip()
    ]
    topic = "logix.public.cod_shipments"

    def _run(mode: str, crash_at: Optional[int]) -> CodSinkTable:
        """Một lượt độc lập: broker mới + sink mới, tùy chọn crash rồi replay."""
        broker = LocalKafkaBroker()
        broker.create_topic(topic, num_partitions=6)
        for event in events:
            broker.produce(topic, key=event["key"], value=event["value"])

        sink = CodSinkTable(mode=mode)
        group_id = f"cod-settlement-{mode}"
        if crash_at is None:
            consume_batch_with_sink(broker, topic, group_id, sink)
        else:
            try:
                consume_batch_with_sink(broker, topic, group_id, sink, crash_after_n=crash_at)
            except SimulatedCrashError:
                # Consumer khởi động lại: offset chưa commit nên đọc lại từ đầu (replay).
                consume_batch_with_sink(broker, topic, group_id, sink)
        return sink

    golden = _run("merge", None)            # 1. merge, không crash
    merge = _run("merge", crash_after_n)    # 2. merge, crash + replay
    append_base = _run("append", None)      # 3. append, không crash (đối chứng)
    append = _run("append", crash_after_n)  # 4. append, crash + replay

    golden_count, golden_total, golden_sha = golden.row_count(), golden.total_cod_vnd(), golden.sha256_checksum()
    merge_count, merge_total, merge_sha = merge.row_count(), merge.total_cod_vnd(), merge.sha256_checksum()
    base_count, base_total, base_sha = (
        append_base.row_count(), append_base.total_cod_vnd(), append_base.sha256_checksum()
    )
    append_count, append_total, append_sha = append.row_count(), append.total_cod_vnd(), append.sha256_checksum()

    return {
        "golden_count": golden_count,
        "golden_total_cod_vnd": golden_total,
        "golden_sha256": golden_sha,
        "merge_count": merge_count,
        "merge_total_cod_vnd": merge_total,
        "merge_sha256": merge_sha,
        "merge_matches_golden": (merge_count, merge_total, merge_sha)
        == (golden_count, golden_total, golden_sha),
        "append_count": append_count,
        "append_total_cod_vnd": append_total,
        "append_sha256": append_sha,
        # Append bị sai lệch so với golden (khác count / tổng COD / checksum).
        "append_corrupted": (append_count, append_total, append_sha)
        != (golden_count, golden_total, golden_sha),
        "append_baseline_count": base_count,
        "append_baseline_total_cod_vnd": base_total,
        "append_baseline_sha256": base_sha,
        # Phần dòng tăng thêm chỉ do replay (tách khỏi ảnh hưởng của kiểu sink append).
        "replay_extra_rows": append_count - base_count,
    }


# =============================================================================
# MILESTONE 4 (Core · 15m): Replication Slot Hygiene Drill
# =============================================================================
def run_slot_hygiene_drill(
    wal_alert_threshold_bytes: int = 32768,
    noise_writes: int = 12,
) -> Dict[str, Any]:
    """TODO 6: Simulate stopped connector -> WAL retention alert -> recovery via heartbeat & drop slot.

    Steps:
        1. Create SourceDatabase and replication slot "logix_cod_slot" at LSN 0.
        2. Pause connector (`pause_connector`), then generate non-CDC WAL load (`write_noise_events`).
        3. Measure `lag_while_paused_bytes` and check `alert_triggered = lag_while_paused_bytes > wal_alert_threshold_bytes`.
        4. Recovery A (Heartbeat): `resume_connector` -> `emit_heartbeat` -> measure `lag_after_heartbeat_bytes`.
        5. Recovery B (Long-term stop): `drop_replication_slot` -> `reclaim_wal` -> measure `retained_wal_after_drop_bytes`.
    """
    db = SourceDatabase()
    slot_name = "logix_cod_slot"
    db.create_replication_slot(slot_name, start_lsn=0)

    # Connector dừng nhưng slot vẫn còn -> slot "ghim" WAL, trong khi nguồn vẫn ghi
    # (bảng audit_noise không thuộc publication nên CDC không có sự kiện để tiến LSN).
    db.pause_connector(slot_name)
    db.write_noise_events(count=noise_writes, bytes_each=4096)

    lag_while_paused_bytes = db.get_slot_lag_bytes(slot_name)
    alert_triggered = lag_while_paused_bytes > wal_alert_threshold_bytes

    # Phục hồi A — connector chạy lại + heartbeat: ghi vào bảng heartbeat (thuộc publication)
    # để confirmed_flush_lsn tiến qua đoạn WAL chỉ toàn nhiễu.
    db.resume_connector(slot_name)
    db.emit_heartbeat(slot_name)
    lag_after_heartbeat_bytes = db.get_slot_lag_bytes(slot_name)

    # Phục hồi B — không cần duy trì luồng CDC này nữa: drop slot rồi thu hồi WAL.
    db.drop_replication_slot(slot_name)
    db.reclaim_wal()
    retained_wal_after_drop_bytes = db.total_retained_wal_bytes()

    return {
        "lag_while_paused_bytes": lag_while_paused_bytes,
        "alert_triggered": alert_triggered,
        "lag_after_heartbeat_bytes": lag_after_heartbeat_bytes,
        "retained_wal_after_drop_bytes": retained_wal_after_drop_bytes,
    }


# =============================================================================
# MILESTONE 5 (Core · 15m): Schema Evolution Compatibility Check (BACKWARD)
# =============================================================================
def check_schema_evolution_backward(
    registry: LocalSchemaRegistry,
    subject: str,
    candidate_schema: Dict[str, Any],
) -> Dict[str, Any]:
    """TODO 7: Validate `candidate_schema` against the latest registered schema under BACKWARD compatibility.

    BACKWARD rules (new consumer reading old producer data):
        - If no previous schema exists for `subject`: compatible=True, register and return.
        - Adding a new field WITH a `"default"` key (or `required=False` with default): ALLOWED.
        - Adding a new field WITHOUT `"default"` when `required=True`: BREAKING (reject).
        - Changing an existing field's `"type"`: BREAKING (reject).
        - If compatible, register via `registry.register_raw(subject, candidate_schema)`.

    Expected return keys:
        - compatible: bool
        - registered_version: Optional[int]
        - breaking_fields: List[str]
        - reasons: List[str]
    """
    prev_schema = registry.get_latest_schema(subject)
    if prev_schema is None:
        # Chưa có version nào: schema đầu tiên luôn được chấp nhận làm baseline.
        version = registry.register_raw(subject, candidate_schema)
        return {
            "compatible": True,
            "registered_version": version,
            "breaking_fields": [],
            "reasons": [],
        }

    prev_fields = {f["name"]: f for f in prev_schema.get("fields", [])}
    breaking_fields: List[str] = []
    reasons: List[str] = []

    for field in candidate_schema.get("fields", []):
        name = field["name"]
        if name not in prev_fields:
            # Consumer mới đọc dữ liệu cũ (không có trường này) -> cần default để điền vào.
            if field.get("required", False) and "default" not in field:
                breaking_fields.append(name)
                reasons.append(
                    f"Field '{name}' is new and required but has no default: "
                    "new consumers cannot read old records that lack it"
                )
        else:
            old_type = prev_fields[name].get("type")
            new_type = field.get("type")
            if new_type != old_type:
                breaking_fields.append(name)
                reasons.append(
                    f"Field '{name}' changed type from '{old_type}' to '{new_type}': "
                    "old records cannot be decoded with the new type"
                )

    if breaking_fields:
        # Bị từ chối: không đăng ký, version của subject giữ nguyên.
        return {
            "compatible": False,
            "registered_version": None,
            "breaking_fields": breaking_fields,
            "reasons": reasons,
        }

    version = registry.register_raw(subject, candidate_schema)
    return {
        "compatible": True,
        "registered_version": version,
        "breaking_fields": [],
        "reasons": [],
    }


def main() -> None:
    """Smoke runner so the starter executes cleanly out of the box (Gate G7)."""
    print("=== LAB 18 Smoke Run (Starter Template) ===")
    m1 = run_delete_visibility_drill()
    print(f"[M1 Delete Visibility]  batch_saw_delete={m1['batch_saw_delete']} | tombstones={len(m1['tombstone_events'])}")

    db = SourceDatabase()
    m2_ok = write_order_and_outbox_atomic(
        db,
        {"shipment_id": "LX-SMOKE-1", "depot_id": "HN-CG", "cod_amount_vnd": 100000, "status": "CREATED"},
        event_id="evt-smoke-1",
    )
    print(f"[M2 Outbox Atomic]      committed={m2_ok}")

    m3 = run_crash_and_replay_proof()
    print(
        f"[M3 Crash & Replay]     merge_matches_golden={m3['merge_matches_golden']} "
        f"| append_corrupted={m3['append_corrupted']}"
    )

    m4 = run_slot_hygiene_drill()
    print(
        f"[M4 Slot Hygiene]       alert_triggered={m4['alert_triggered']} "
        f"| lag_after_hb={m4['lag_after_heartbeat_bytes']}"
    )

    schema_file = RAW_DATA_DIR / "schema_versions.json"
    if schema_file.exists():
        schemas = json.loads(schema_file.read_text(encoding="utf-8"))
        reg = LocalSchemaRegistry(compatibility="BACKWARD")
        r1 = check_schema_evolution_backward(reg, schemas["subject"], schemas["v1_baseline"])
        print(f"[M5 Schema BACKWARD]    v1_compatible={r1['compatible']}")
    print("Starter template ran cleanly without crashing. Now complete TODO 1-7!")


if __name__ == "__main__":
    main()
