# Báo cáo cá nhân — Lab 18

## 1. Thông tin

- Họ và tên: Đặng Đức Cương
- MSSV: 2A202603680
- Lớp: L3A-Track 2
- Repo bài nộp: https://github.com/cuong281/K5-L3L4-Track2-DAY18-DangDucCuong-2A202603680-Data-Pipelines
- Commit được nộp: `<điền hash commit cuối>`
- Python, hệ điều hành và phiên bản dependency thực tế: Python 3.11.9, Windows 11, pytest 8.4.2 (đúng bản ghim trong `lab/config/requirements.txt`), chạy trong `.venv`. Không dùng thêm thư viện ngoài; engine chỉ dùng `sqlite3` và thư viện chuẩn.

## 2. Tóm tắt cách làm

Luồng dữ liệu mô phỏng bài toán đối soát COD của LogiX-VN:

1. **Nguồn (SourceDatabase, SQLite)**: bảng `cod_shipments` và `outbox_events`. Mỗi lần ghi sinh một bản ghi WAL có LSN tăng dần; replication slot giữ vị trí `confirmed_flush_lsn` của connector.
2. **CDC**: `read_cdc_events` đọc WAL qua slot, sinh sự kiện dạng Debezium (`op` = c/u/d, `before`, `after`, `lsn`) và tombstone (`value=None`) sau mỗi delete.
3. **Outbox**: order và outbox event được ghi trong **một** transaction; `route_outbox_event` đóng vai Outbox Event Router SMT, đẩy sang topic `logix.outbox.event.<aggregatetype>` với key là `aggregateid`.
4. **Kafka (LocalKafkaBroker)**: topic 6 partition, consumer group có offset commit riêng.
5. **Sink (CodSinkTable)**: hai chế độ, `merge` (upsert theo `shipment_id` + chặn LSN cũ) và `append` (INSERT mù).

Bốn lượt đối chứng trong M3, mỗi lượt dùng broker và sink mới, đọc cùng 14 thông điệp trong `raw-data/logix_cod_events.jsonl` (6 `c`, 6 `u`, 1 `d`, 1 tombstone):

| Lượt | Sink | Crash? | Mục đích |
|---|---|---|---|
| 1. Golden | merge | không | Kết quả chuẩn |
| 2. Merge replay | merge | crash sau 4 tin, rồi replay | Chứng minh idempotent |
| 3. Append baseline | append | không | Tách sai số do bản chất append |
| 4. Append replay | append | crash sau 4 tin, rồi replay | Đo phần sai số tăng thêm do replay |

Đã hoàn thành đủ 5 checkpoint M1–M5 (7 hàm TODO).

**Giới hạn của mô phỏng:** SQLite thay cho PostgreSQL nên không có logical decoding hay `pgoutput` thật; WAL và LSN là bộ đếm trong engine, kích thước byte là con số mô phỏng chứ không phải segment 16 MB. Kafka là broker trong bộ nhớ, chạy một tiến trình, không có replication, rebalance, retention hay log compaction thật (tombstone chỉ được sinh ra, không có compaction để xóa key). "Crash" là một exception do code tự ném, không phải tiến trình chết giữa chừng. Schema Registry chỉ so sánh `type`/`default`/`required` theo luật đơn giản hóa, không phải bộ kiểm tra Avro đầy đủ.

## 3. Kết quả và bằng chứng

- Code: [`../../lab/src/template.py`](../../lab/src/template.py)
- Log pytest: [`../../lab/results/pytest-core.txt`](../../lab/results/pytest-core.txt) (10 passed), [`../../lab/results/pytest-edge.txt`](../../lab/results/pytest-edge.txt) (18 passed), commit `4f6a543`

Lệnh đã chạy (Git Bash, từ thư mục gốc repo):

```bash
.venv/Scripts/python.exe lab/tools/check_frozen.py
# FROZEN OK: 17/17 protected files match.
.venv/Scripts/python.exe lab/tools/test_lab.py lab/tests/autograder -q 2>&1 | tee lab/results/pytest-core.txt
# 10 passed in 0.03s
.venv/Scripts/python.exe lab/tools/test_lab.py lab/tests/test_edge_cases.py lab/tests/test_frozen.py -q 2>&1 | tee lab/results/pytest-edge.txt
# 18 passed in 0.78s
```

Các số liệu chi tiết dưới đây là giá trị trả về của các hàm trong `template.py`; có thể tái hiện bằng `python lab/src/template.py` (smoke run) hoặc gọi trực tiếp từng hàm.

| Milestone | Commit |
|---|---|
| M1 | `61d59fd` |
| M2 | `96ac33f` |
| M3 | `48c93c8` |
| M4 | `f332f7d` |
| M5 | `007e4bf` |
| Log pytest | `4f6a543` |

### M1 — Delete Visibility

Commit: `61d59fd`. Log: `lab/results/pytest-core.txt` (commit `4f6a543`).

Test: `test_m1_batch_misses_hard_delete_and_intermediate_state`, `test_m1_cdc_captures_delete_tombstone_and_intermediate_hops`: PASSED.

Kết quả quan sát được:

- **Batch** (`extract_nightly_batch`) trả về 9 vận đơn: `LX-1001 … LX-1008, LX-HOP-001`. Không có `LX-DEL-001`, nên `batch_saw_delete = False`. `LX-HOP-001` chỉ còn trạng thái cuối `COD_COLLECTED`, nên `batch_saw_intermediate_failed = False`.
- **CDC** (`read_cdc_events(..., include_tombstones=True)`):
  - `cdc_hop_statuses = ['CREATED', 'IN_TRANSIT', 'DELIVERY_FAILED', 'COD_COLLECTED']`: đủ cả trạng thái trung gian.
  - 1 sự kiện delete: `{'op': 'd', 'lsn': 14, 'before': {'shipment_id': 'LX-DEL-001', 'cod_amount_vnd': 1500000, 'status': 'CREATED', ...}, 'after': None}`.
  - 1 tombstone: `{'key': 'LX-DEL-001', 'value': None}`.

Giải thích: batch giống như chụp ảnh bảng vào ban đêm, nên chỉ thấy những gì *còn lại* lúc chụp. Dòng đã bị xóa thì không còn để chụp. Vận đơn đổi trạng thái nhiều lần trong ngày thì chỉ còn trạng thái cuối. Hậu quả: khoản COD 1.500.000 đ của `LX-DEL-001` và lần giao thất bại của `LX-HOP-001` không bao giờ đến được bên đối soát. CDC thì đọc nhật ký thay đổi (WAL) theo thứ tự, nên thấy đủ mọi bước, kể cả lệnh xóa. Slot phải được tạo trước khi ghi dữ liệu, nếu không sẽ mất các thay đổi đầu tiên.

### M2 — Transactional Outbox

Commit: `96ac33f`. Log: `lab/results/pytest-core.txt` (commit `4f6a543`).

Test: `test_m2_outbox_atomic_commit_writes_both_tables`, `test_m2_outbox_rolls_back_both_on_failure_preventing_dual_write`, `test_m2_outbox_router_keys_by_aggregateid_for_partition_ordering`: PASSED.

Kết quả quan sát được:

| Tình huống | `cod_shipments` | `outbox_events` |
|---|---:|---:|
| Ghi thành công (`write_order_and_outbox_atomic` trả `True`) | 1 | 1 |
| `fail_after_order=True` (RuntimeError giữa hai lần ghi) | 0 | 0 |

Routing của một outbox record `aggregatetype=Shipment, aggregateid=LX-M2-OK`:

```
KafkaMessage(topic='logix.outbox.event.Shipment', partition=5, offset=0, key='LX-M2-OK',
             value={'shipment_id': 'LX-M2-OK', ...},
             headers={'event_id': 'evt-1', 'event_type': 'ShipmentCreated'})
```

Giải thích: nếu ghi order và gửi sự kiện thành hai bước riêng (dual write), lỗi xảy ra ở giữa sẽ để lại order mà không có sự kiện nào báo đi. Outbox giải quyết bằng cách ghi cả order lẫn sự kiện vào database trong *cùng một transaction*: thành công thì có cả hai, lỗi thì không có gì (bảng trên cho thấy 0/0). Khi route sang Kafka, key là `aggregateid` (mã vận đơn), nên các sự kiện của cùng một vận đơn luôn vào cùng partition và giữ đúng thứ tự.

### M3 — Crash-and-Replay Proof

Commit: `48c93c8`. Log: `lab/results/pytest-core.txt` (commit `4f6a543`).

Test: `test_m3_crash_and_replay_merge_sink_matches_golden_checksum`, `test_m3_crash_and_replay_detects_append_sink_corruption`: PASSED. Edge test liên quan: `test_multiple_crashes_still_match_golden_checksum`, `test_append_control_isolates_replayed_rows`, `test_merge_sink_guards_against_stale_lsn_overwrite`, `test_delete_watermark_blocks_stale_and_equal_lsn_resurrection`, `test_tombstone_only_batch_does_not_crash_consumer`: PASSED.

Kết quả `run_crash_and_replay_proof()` (crash_after_n = 4):

| Lượt | Số dòng | Tổng COD (VND) | SHA-256 |
|---|---:|---:|---|
| 1. Golden (merge, không crash) | 5 | 2.650.000 | `f5f29671…98fa56` |
| 2. Merge crash + replay | 5 | 2.650.000 | `f5f29671…98fa56` |
| 3. Append baseline (không crash) | 12 | 7.850.000 | `36500a95…b17a9` |
| 4. Append crash + replay | 16 | 10.900.000 | `dee53df5…4b65b` |

`merge_matches_golden = True`, `append_corrupted = True`, `replay_extra_rows = 4`.

SHA-256 đầy đủ:
- golden = merge: `f5f296713454475e004e49ab7498628792136ceb80a7d33386b326610398fa56`
- append baseline: `36500a95a427a657bf933683aac3d732066c0058c726718eccfc95d3eb9b17a9`
- append replay: `dee53df504e0ee3aac0a9cf1693b59cbd8e6546148a0b3c4fa2dfb324e94b65b`

Phân biệt hai nguồn sai số:

- **Do bản chất append** (lượt 3 so với golden, +7 dòng): append không cập nhật mà luôn thêm dòng mới, nên 6 lệnh tạo và 6 lệnh cập nhật thành 12 dòng, và nó cũng không xóa được `LX-DEL-001`. Sai số này có sẵn kể cả khi không crash.
- **Do replay** (lượt 4 so với lượt 3, +4 dòng, +3.050.000 đ): consumer đã ghi 4 thông điệp vào sink rồi crash *trước khi* lưu offset. Khi chạy lại, nó không biết mình đã xử lý 4 tin đó nên đọc lại từ đầu, và append ghi chúng thêm lần nữa.

Merge thì không bị ảnh hưởng: nó cập nhật theo mã vận đơn và bỏ qua sự kiện có LSN cũ hơn hoặc bằng LSN đã lưu. Áp lại cùng một sự kiện bao nhiêu lần, kết quả vẫn như nhau (idempotent), nên sau replay vẫn khớp golden.

### M4 — Replication Slot Hygiene

Commit: `f332f7d`. Log: `lab/results/pytest-core.txt` (commit `4f6a543`).

Test: `test_m4_slot_hygiene_alerts_on_wal_growth_and_recovers`: PASSED.

| Thời điểm | Giá trị |
|---|---:|
| Lag khi connector dừng + 12 lần ghi noise × 4096 byte | **50.918 byte** (> ngưỡng 32.768, `alert_triggered = True`) |
| Lag sau `resume_connector` + `emit_heartbeat` | **0** |
| Retained WAL sau `drop_replication_slot` + `reclaim_wal` | **0** |

Giải thích: replication slot giữ lại WAL cho đến khi connector xác nhận đã đọc. Khi connector dừng mà database vẫn ghi (ở đây là bảng `audit_noise`, không nằm trong CDC), WAL cứ dồn lên. Trên production, việc này có thể làm đầy ổ đĩa của database. Heartbeat là ghi một dòng nhỏ vào bảng *có* trong CDC, để connector có cái xác nhận và slot tiến lên, nhờ vậy lag về 0. Nếu không dùng luồng CDC đó nữa thì phải xóa slot, khi đó WAL mới được dọn sạch.

### M5 — Schema Evolution BACKWARD

Commit: `007e4bf`. Log: `lab/results/pytest-core.txt` (commit `4f6a543`).

Test: `test_m5_schema_backward_accepts_additive_column_with_default`, `test_m5_schema_backward_rejects_required_column_without_default_and_type_change`: PASSED.

| Phiên bản | compatible | version | breaking_fields | Lý do |
|---|---|---|---|---|
| `v1_baseline` | True | 1 | – | Schema đầu tiên của subject |
| `v2_additive_with_default` | True | 2 | – | Thêm trường có `default` |
| `v3_breaking_required_no_default` | **False** | None | `customs_clearance_code` | Trường mới, required, không có default: consumer mới không đọc được bản ghi cũ thiếu trường này |
| `v4_breaking_type_change` | **False** | None | `cod_amount_vnd` | Đổi kiểu `int` → `string`: không decode được bản ghi cũ |

Giải thích: BACKWARD nghĩa là consumer dùng schema mới vẫn phải đọc được dữ liệu cũ. Thêm trường có giá trị mặc định thì được, vì dữ liệu cũ thiếu trường đó sẽ được điền mặc định. Thêm trường bắt buộc mà không có mặc định thì dữ liệu cũ không có giá trị để điền. Đổi kiểu dữ liệu thì không đọc được giá trị cũ. v3 và v4 bị từ chối và không được đăng ký, nên subject vẫn ở version 2.

### Tham khảo Docker/dbt (tùy chọn, không cộng điểm)

Bỏ qua phần này; không chạy Docker/dbt và không nộp log pytest stretch.

## 4. Quyết định kỹ thuật

**Ghi sink trước, lưu offset sau (at-least-once), và để sink tự chống trùng.**

- *Đầu vào*: các thông điệp chưa xử lý của consumer group, theo thứ tự LSN. *Đầu ra*: sink được cập nhật, sau đó offset mới được lưu, và hàm trả về số thông điệp đã xử lý.
- *Lý do chọn*: nếu lưu offset *trước* rồi mới ghi sink, crash ở giữa sẽ làm mất dữ liệu. Với tiền COD thì mất dữ liệu là không chấp nhận được. Ghi trước, lưu sau thì không mất, nhưng crash sẽ khiến một số tin bị đọc lại.
- *Đánh đổi*: vì không tránh được việc đọc lại, sink phải tự chịu được trùng lặp. Merge làm được điều đó, append thì không. Kết quả M3 cho thấy rõ: cùng một consumer, merge khớp golden còn append thừa 4 dòng. Em chọn lưu offset một lần sau cả batch cho đơn giản; đổi lại, crash sẽ làm đọc lại cả batch.
- *Production và mô phỏng*: thực tế sẽ dùng Postgres + Debezium + Kafka thật, và sink dùng `MERGE` hoặc `INSERT … ON CONFLICT`. Trong lab, Kafka, offset và LSN chỉ là mô phỏng trong bộ nhớ, còn "crash" là một exception do code tự ném ra.

## 5. Khó khăn và cách xử lý

1. **Rủi ro đã lường trước: tombstone có `value=None`.** Nếu đọc `msg.value["op"]` trên tombstone sẽ gây `TypeError`. Ngay từ lần viết đầu, code đã kiểm tra `value is None` trước khi đọc payload (cả ở consumer M3 và ở M1), đồng thời vẫn tính tombstone vào `processed` và offset để không bị đọc lại. Test xác nhận: `test_tombstone_only_batch_does_not_crash_consumer` PASSED.
2. **Rủi ro đã lường trước: payload outbox là chuỗi JSON hoặc dict.** `insert_outbox_event` lưu payload dạng chuỗi, còn record truyền tay có thể đã là dict. Ngay từ lần viết đầu, code chỉ gọi `json.loads` khi payload là `str`/`bytes`. Test xác nhận: `test_m2_outbox_router_keys_by_aggregateid_for_partition_ordering` PASSED, `value` ra đúng dict.
3. **Tách sai số replay khỏi sai số append.** Ban đầu, nếu chỉ so append replay với golden thì 16 − 5 = 11 dòng "thừa", trộn lẫn hai nguyên nhân. *Sửa*: thêm lượt append baseline không crash và tính `replay_extra_rows = append_count − append_baseline_count = 4`, khớp đúng `crash_after_n`. *Kiểm tra*: `test_append_control_isolates_replayed_rows` PASSED.
4. **Code đã làm chưa có trên GitHub.** Khi đối chiếu, GitHub vẫn dừng ở commit `a48b062`, trong đó `template.py` là bản starter; nếu chạy test trên commit đó thì toàn bộ test fail. Máy local đi trước 6 commit chưa push (M1–M5 và log). *Xử lý*: commit thêm báo cáo, push toàn bộ lên GitHub, rồi điền hash commit cuối vào mục 1.

## 6. Tự đánh giá và sử dụng AI

| CP | Điểm tối đa | Tự đánh giá | Bằng chứng |
|---|---:|---|---|
| CP1 / M1 | 15 | Đạt | 2 test M1 PASSED; batch không thấy LX-DEL-001 / DELIVERY_FAILED; CDC có delete (lsn 14), 1 tombstone, đủ 4 trạng thái |
| CP2 / M2 | 20 | Đạt | 3 test M2 PASSED; thành công 1/1 dòng, lỗi 0/0 dòng; topic, key, headers đúng |
| CP3 / M3 | 35 | Đạt | 2 test M3 + 5 edge test PASSED; merge 5 dòng / 2.650.000 đ / cùng SHA-256 với golden; append 12 → 16 dòng |
| CP4 / M4 | 15 | Đạt | Test M4 PASSED; lag 50.918 > 32.768, sau heartbeat 0, sau drop 0 |
| CP5 / M5 | 15 | Đạt | 2 test M5 PASSED; v1, v2 chấp nhận; v3 (`customs_clearance_code`), v4 (`cod_amount_vnd`) bị từ chối |
| **Tổng** | **100** | **100/100 (tự đánh giá)** | FROZEN OK 17/17 |

Phần chưa đạt / rủi ro: hash commit nộp bài chỉ điền được sau khi push. Không làm phần tham khảo Docker/dbt.

Sử dụng AI (công cụ: Claude Code, model Claude Opus 5.5 của Anthropic):

- **Code:** Claude gợi ý và viết code cho cả 7 hàm TODO 1–7 (M1–M5) trong `lab/src/template.py`.
- **Log:** Log ban đầu do PowerShell `Tee-Object` ghi ở UTF-16; Claude chạy lại cùng lệnh test bằng Git Bash để ghi log UTF-8. Kết quả do test chạy thật tạo ra, không sửa tay.
- **Tự kiểm chứng:** em đã đọc hiểu code của từng hàm, tự chạy `check_frozen.py` (FROZEN OK 17/17), autograder (10 passed) và edge test (18 passed) trên máy mình, và đối chiếu các con số trong báo cáo với log.

## 7. Tài liệu tham khảo

- Tài liệu trong repo: `docs/student_guide.md`, `docs/exercises.md`, `docs/CHECKPOINTS.md`, `docs/RUBRIC.md`, `docs/SUBMISSION.md`, docstring của `lab/src/pipeline_engine.py`.
- Debezium Documentation: PostgreSQL connector (replication slot, heartbeat, tombstone) và Outbox Event Router SMT.
- Confluent Schema Registry: Schema Evolution and Compatibility (BACKWARD).
- Không dùng nguồn ngoài nào khác.