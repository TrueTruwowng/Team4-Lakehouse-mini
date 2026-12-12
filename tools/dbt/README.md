# dbt trên Spark — DE CLI

Silver v4: WAP trên 8 bảng trực tiếp + 1 quarantine; 5 bảng incremental, 3 bảng Full giữ nguyên trong Incremental. Gold v2: 22 bảng Full, hai pha core → marts. Bronze v6 do PySpark nạp riêng từ Oracle, chỉ INSERT/UPDATE.

| File Python | Trách nhiệm |
| --- | --- |
| `state_store.py` | JSON, history, backup, checkpoint và quyền file chia sẻ. Thư viện chung để DataOps dùng sau. |
| `run_dbt.py` | CLI Silver/Gold, đọc control Bronze, giữ khóa, tạo dbt client, thu log và lưu kết quả. |
| `de_worker.py` | Chạy trong dbt client; nhận targets/phases/inputs qua JSON, gọi dbt rồi Spark Thrift thực thi. Không import helper của host. |

```bash
python3 -B tools/dbt/run_dbt.py silver full --batch-id "$BRONZE_BATCH_ID"
python3 -B tools/dbt/run_dbt.py silver next
python3 -B tools/dbt/run_dbt.py silver incremental
python3 -B tools/dbt/run_dbt.py gold full
python3 -B tools/dbt/run_dbt.py silver status
python3 -B tools/dbt/run_dbt.py gold status
python3 -B tools/dbt/run_dbt.py recover-state --confirm-writer-stopped
```

`status` đọc một bản state nguyên tử, không cần Docker/Postgres hoặc khóa ghi. `next` chỉ xem kế hoạch, không giữ khóa độc quyền; trả BUSY nếu có active_run. Lúc chạy thật launcher luôn kiểm lại dưới khóa.

Full Silver giữ checkpoint Gold cũ làm mốc thành công; `gold status` có `stale=true` khi đầu vào Silver đã thay đổi. Chỉ Gold thành công mới thay mốc Gold. Lỗi pha marts không làm mất mốc tốt trước đó.

Pha core dùng `--indirect-selection cautious`; pha marts dùng `eager` để chạy đủ FK mart → dim. Chi tiết test ở history; checkpoint chỉ giữ summary, tests_total/tests_passed và row_counts.

Host chỉ cần Python stdlib + Docker, dbt dùng image lakehouse-dbt:local; không cần cài dbt trên host. Giữ hỗ trợ DBT source container mount của platform. Chưa đồng bộ DAG/plugin Airflow/dashboard trong đợt này; lệnh cũ run_silver.py/run_gold.py đã bỏ.

Image dbt có patch cho adapter đã pin: giữ kết nối Thrift theo thread trong một lệnh dbt, đóng operation sau khi dùng và đóng session khi lệnh kết thúc. Các lệnh/target `dev` và `wap` vẫn tách session (`singleSession=false`). Spark JDBC catalog đặt `idle_session_timeout=120s` kèm reconnect cho `57P05/57P01`; không đổi timeout role PostgreSQL dùng chung với Trino hoặc control. Khi sửa Dockerfile cần rebuild dbt; cấu hình Spark mới cần restart Thrift sau khi writer đã dừng. Không coi cleanup Python là bảo đảm khi bị SIGKILL/OOM.

JSON/log ở tools/dbt/logs, local và Git ignore. Xem [Full](../../docs/de/runbooks/full-load.md), [incremental](../../docs/de/runbooks/incremental.md), [recovery](../../docs/de/runbooks/recovery.md), [test](../../tests/de/README.md).

WAP dùng target wap cho write/YAML tests, target dev cho đối soát snapshot trước và ứng viên. Audit đạt được lưu vào JSON trước publish; chỉ tiến checkpoint sau đủ 9 bảng. Quarantine tối đa 5% theo từng bảng, MERGE theo run/table/PK. Xem [runbook WAP + Quarantine](../../docs/de/runbooks/silver-wap-quarantine.md).
