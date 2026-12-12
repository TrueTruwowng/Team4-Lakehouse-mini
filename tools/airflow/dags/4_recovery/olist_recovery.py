"""DAG phục hồi Lakehouse (`olist_recovery`): chẩn đoán và gỡ tắc pipeline Bronze / Silver / Gold.

Mỗi lần Trigger chỉ làm **một** hành động (tham số `action`). DAG không tự retry (`retries=0`): phục hồi phải do người
vận hành chủ động chạy. Sau hành động, task `finalize_recovery` ghi sự kiện vào `iceberg.ops.run_failures` và cập nhật
`iceberg.ops.run_status` để Grafana thấy. Hướng dẫn theo tình huống: `docs/runbook.md` mục 5.

## Khái niệm

| Từ | Nghĩa |
|---|---|
| **diagnose** (chẩn đoán) | Chỉ ĐỌC, không sửa gì: quét bảng điều khiển Bronze (PostgreSQL), `state.json` của Silver/Gold và container writer đang chạy, rồi in báo cáo + gợi ý `action` và `target_id` nên dùng. Luôn chạy cái này trước khi chưa chắc. |
| **writer** | Tiến trình đang ghi dữ liệu (job Spark Bronze, container dbt `lakehouse-silver-*` / `lakehouse-gold-*`). Phục hồi khi writer còn chạy có thể làm hai bên cùng ghi một bảng, nên các hành động ghi đòi `confirm_writer_stopped=true`. |
| **retry** | Chạy lại đúng batch/run cũ (cùng mã) sau lỗi tạm thời (mạng, Spark). Không bỏ dữ liệu, không lùi gì. |
| **abandon** (bỏ run) | Đóng hẳn một batch/run bị lỗi để pipeline chạy tiếp. Bronze: trả các bảng đã ghi dở về snapshot trước batch rồi đánh dấu `ABANDONED`. Silver/Gold: chỉ áp dụng khi CHƯA publish (main chưa đổi), đánh dấu `ABANDONED`; dòng quarantine của run Silver đó chuyển `DEAD` "đã chấp nhận" (không bị đếm lại vào ngưỡng). Lần chạy sau đọc lại phần dữ liệu đó (đã sửa ở nguồn) mà **không cần Full**. Run đã abandon không chạy tiếp được nữa, phải trigger DAG run mới. |
| **resume_publish** | Run đã audit đạt và đang dở pha PUBLISH (một số bảng đã lên main): publish nốt bảng/hạng còn lại rồi commit. Idempotent, chạy lại không sao. |
| **recover_writer** | Run Bronze bị treo/chết làm control ghi `recovery_required`: giải phóng khóa để chạy tiếp. |
| **recover_state** | `state.json` của Silver/Gold hỏng/mất: dựng lại từ lịch sử `history/*.json`, đối chiếu snapshot thật trên Iceberg. |
| **quarantine_reject** | Bỏ hẳn dòng đang cách ly (PENDING/DEAD) không sửa được: đánh `REJECTED` (không xóa, còn lý do, người làm, thời điểm). |

## Hành động và tham số cần điền

| `action` | `target_id` | `confirm_writer_stopped` | Tham số khác |
|---|---|---|---|
| `diagnose` | để trống | không cần | — |
| `bronze_recover_writer` | `batch_id` Bronze | **true** | — |
| `bronze_retry_batch` | `batch_id` Bronze | không cần | — |
| `bronze_abandon_batch` | `batch_id` Bronze | **true** | `reason` nên ghi |
| `silver_abandon` / `gold_abandon` | `run_id` Silver/Gold | **true** | `reason` nên ghi |
| `silver_resume_publish` / `gold_resume_publish` | `run_id` | không cần | — |
| `recover_state` | để trống | **true** | — |
| `quarantine_reject` | `run_id` của dòng lỗi (cột `run_id` trên Grafana) | không cần | `reason` (bắt buộc, ≥ 10 ký tự), `record_pks` và/hoặc `reason_code`, `table_names` tùy chọn |

`target_id` lấy từ log task `validate_and_diagnose` (khi chạy `diagnose`), từ panel Grafana "Run lỗi và dòng lỗi",
hoặc bảng `iceberg.ops.run_status`. Bronze `batch_id` = Silver/Gold `run_id` = UUID của DAG run pipeline.

## quarantine_reject: chọn dòng nào

- `record_pks`: mỗi dòng một khóa chính dạng JSON, chép từ cột `record_pk` (Grafana hoặc
  `SELECT record_pk FROM iceberg.silver_quarantine.rejected_records`). Ví dụ:
  `{"order_id":"S3B-O3-future"}`, `{"order_id":"X","order_item_id":1}`, `{"review_id":"R","order_id":"X"}`.
  Hệ thống tự chuẩn hóa (khoảng trắng, thứ tự cột, số viết dạng chuỗi) nên gõ `{ "order_item_id": "1", "order_id": "X" }`
  vẫn khớp. Mỗi khóa tự cho biết nó thuộc bảng nào (bộ cột khóa của 8 bảng khác nhau), nên một lần chạy bỏ được dòng
  của **nhiều bảng**.
- `reason_code`: chọn MỌI dòng có mã lỗi đó (vd `INVALID_DATE`) trong các bảng đã chọn của run.
- `table_names` (tùy chọn, chọn nhiều): giới hạn bảng. Để trống: có `record_pks` thì lấy đúng các bảng của các khóa;
  chỉ có `reason_code` thì áp cho cả 8 bảng của run. Khóa thuộc bảng không được chọn sẽ bị báo lỗi.
- Điền cả `record_pks` và `reason_code` thì dòng phải khớp cả hai.
- Chỉ dòng `PENDING`/`DEAD` của đúng `run_id` bị đổi. Không khớp dòng nào thì fail `NOTHING_TO_REJECT` (không âm thầm bỏ qua);
  khớp thiếu thì log cảnh báo số khóa không tìm thấy. Bị từ chối khi đang có run Silver chưa kết thúc.
- Một khóa xuất hiện ở nhiều run (vd sửa nhiều lần vẫn sai) thì chạy lại cho từng `run_id`.
"""
from datetime import datetime, timedelta, timezone

from airflow.providers.standard.operators.python import BranchPythonOperator, PythonOperator
from airflow.sdk import DAG, Param

import recovery_tasks as rec
import dag_callbacks as tops

SPARK_POOL = "spark_slot"

with DAG(
    dag_id="olist_recovery",
    dag_display_name="40 · Lakehouse Recovery (Diagnose / Bronze / Silver / Gold)",
    description="Chẩn đoán và phục hồi toàn diện lỗi Bronze, Silver, Gold và JSON state.",
    doc_md=__doc__,
    start_date=datetime(2026, 12, 1, tzinfo=timezone.utc),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    params={
        "action": Param(
            "diagnose",
            type="string",
            enum=list(rec.ACTIONS),
            title="Hành động phục hồi",
            description=(
                "diagnose (chỉ đọc, khuyến nghị mặc định) | bronze_recover_writer | bronze_retry_batch | "
                "bronze_abandon_batch | silver_abandon | silver_resume_publish | gold_abandon | "
                "gold_resume_publish | recover_state | quarantine_reject"
            ),
        ),
        "target_id": Param(
            None,
            type=["string", "null"],
            title="Mã mục tiêu (UUID: batch_id hoặc run_id; quarantine_reject: run_id của dòng lỗi)",
            description=(
                "Để trống khi chạy diagnose / recover_state. Bắt buộc nhập UUID cho mọi action khác "
                "(lấy đúng UUID từ báo cáo của diagnose)."
            ),
        ),
        "confirm_writer_stopped": Param(
            False,
            type="boolean",
            title="Xác nhận mọi Spark/dbt writer đã dừng",
            description=(
                "Bắt buộc tick True cho: bronze_recover_writer, bronze_abandon_batch, "
                "silver_abandon, gold_abandon, recover_state."
            ),
        ),
        "reason": Param(
            None,
            type=["string", "null"],
            title="Ghi chú lý do phục hồi (bắt buộc ≥ 10 ký tự khi quarantine_reject)",
            description="Ví dụ: 'Đã sửa dòng ngày lỗi 0001-01-01 trên Oracle rồi abandon batch Bronze'.",
        ),
        "table_names": Param(
            None,
            type=["array", "null"],
            items={"type": "string", "enum": list(rec.SILVER_PK)},
            title="quarantine_reject: các bảng Silver (chọn nhiều, tùy chọn)",
            description=(
                "Để trống: lấy bảng theo record_pks, hoặc cả 8 bảng nếu chỉ chọn theo reason_code. "
                "Cột table_name trên panel Grafana 'Run lỗi và dòng lỗi'."
            ),
        ),
        "record_pks": Param(
            None,
            type=["array", "null"],
            items={"type": "string"},
            title="quarantine_reject: khóa của các dòng muốn bỏ (mỗi dòng một khóa)",
            description=(
                'Chép cột record_pk trên Grafana, ví dụ {"order_id":"S3B-O3-future"} hoặc {"order_id":"X","order_item_id":1}. '
                "Tự chuẩn hóa khoảng trắng/thứ tự cột; được trộn khóa của nhiều bảng. Có thể để trống nếu chọn theo reason_code."
            ),
        ),
        "reason_code": Param(
            None,
            type=["string", "null"],
            title="quarantine_reject: chọn mọi dòng có mã lỗi này (tùy chọn)",
            description="REQUIRED_NULL | INVALID_FORMAT | INVALID_RANGE | INVALID_DATE | INVALID_ORDER_STATUS | INVALID_PAYMENT_TYPE | ORPHAN_FK",
        ),
    },
    default_args={
        "owner": "dataops",
        "depends_on_past": False,
        "retries": 0,
        "on_failure_callback": tops.on_failure,
    },
    tags=["olist", "recovery", "bronze", "silver", "gold", "dataops"],
) as dag:
    validate_and_diagnose = BranchPythonOperator(
        task_id="validate_and_diagnose",
        python_callable=rec.validate_and_diagnose,
        doc_md=(
            "**Kiểm tra tham số & Chẩn đoán toàn hệ thống:**\n"
            "- Xác thực `action`, `target_id` (UUID) và `confirm_writer_stopped`.\n"
            "- Quét đồng thời PostgreSQL control (Bronze), `state.json` (Silver/Gold) và container writer đang chạy.\n"
            "- In bảng chẩn đoán + khuyến nghị vào log và rẽ nhánh tới đúng task hành động đã chọn."
        ),
        execution_timeout=timedelta(minutes=5),
    )

    diagnose_only = PythonOperator(
        task_id="diagnose_only",
        python_callable=rec.run_diagnose_only,
        doc_md=(
            "**Chỉ chẩn đoán (không thay đổi dữ liệu):**\n"
            "- Xem báo cáo chi tiết và danh sách `action` + `target_id` đề xuất trong log của task `validate_and_diagnose`."
        ),
        execution_timeout=timedelta(minutes=2),
    )

    bronze_recover_writer = PythonOperator(
        task_id="bronze_recover_writer",
        python_callable=rec.run_bronze_recover_writer,
        doc_md=(
            "**Bronze Recover Writer (`ingest_olist recover`):**\n"
            "- Giải phóng run Bronze bị treo/chết bất ngờ (`status=RUNNING` hoặc `recovery_required=true`).\n"
            "- Yêu cầu `target_id=<bronze_run_id>` và `confirm_writer_stopped=true`."
        ),
        pool=SPARK_POOL,
        execution_timeout=timedelta(minutes=15),
    )

    bronze_retry_batch = PythonOperator(
        task_id="bronze_retry_batch",
        python_callable=rec.run_bronze_retry_batch,
        doc_md=(
            "**Bronze Retry Batch (`ingest_olist retry`):**\n"
            "- Chạy tiếp một batch Bronze `FAILED`/`PENDING` do lỗi hạ tầng tạm thời (không rollback).\n"
            "- Yêu cầu `target_id=<batch_id>`."
        ),
        pool=SPARK_POOL,
        execution_timeout=timedelta(minutes=45),
    )

    bronze_abandon_batch = PythonOperator(
        task_id="bronze_abandon_batch",
        python_callable=rec.run_bronze_abandon_batch,
        doc_md=(
            "**Bronze Abandon Batch (`ingest_olist abandon-batch`):**\n"
            "- Dùng khi batch Bronze fail do lỗi schema/dữ liệu tại SCN cũ và bạn **đã sửa nguồn Oracle ở SCN mới**.\n"
            "- Kiểm tra 8 bảng Bronze: bảng nào lỡ ghi dở (`current_snapshot != input_snapshots[T]`) sẽ tự chạy "
            "`CALL iceberg.system.rollback_to_snapshot` về đúng watermark `S0`; bảng chưa ghi giữ nguyên.\n"
            "- Đánh dấu batch `ABANDONED` để lượt `olist_lakehouse_pipeline` kế tiếp chạy incremental `(S0, S2]` **không cần Full reload**.\n"
            "- Yêu cầu `target_id=<batch_id>` và `confirm_writer_stopped=true`."
        ),
        pool=SPARK_POOL,
        execution_timeout=timedelta(minutes=20),
    )

    silver_abandon = PythonOperator(
        task_id="silver_abandon",
        python_callable=rec.run_silver_abandon,
        doc_md=(
            "**Silver Abandon (`run_dbt.py silver abandon`):**\n"
            "- Đóng run Silver lỗi trước pha publish (vượt ngưỡng quarantine / lỗi cấu trúc).\n"
            "- Đánh dấu các dòng lỗi của run trong `rejected_records` là `DEAD` (đã chấp nhận) để không tính lại vào ngưỡng.\n"
            "- Lượt `olist_lakehouse_pipeline` kế tiếp tự đọc tích lũy theo `_source_scn` từ checkpoint cũ — **không cần Full Silver**.\n"
            "- Yêu cầu `target_id=<silver_run_id>` và `confirm_writer_stopped=true`."
        ),
        pool=SPARK_POOL,
        execution_timeout=timedelta(minutes=15),
    )

    silver_resume_publish = PythonOperator(
        task_id="silver_resume_publish",
        python_callable=rec.run_silver_resume_publish,
        doc_md=(
            "**Silver Resume Publish (`silver publish` × 8 bảng + `silver commit`):**\n"
            "- Dùng khi run Silver dừng giữa pha `PUBLISH` (một số bảng đã fast-forward lên `main`, số còn lại chưa).\n"
            "- Chạy idempotent tuần tự 8 bảng theo thứ tự cha → con (bảng đã publish bỏ qua `ALREADY_DONE`), rồi `silver commit`.\n"
            "- Yêu cầu `target_id=<silver_run_id>`."
        ),
        pool=SPARK_POOL,
        execution_timeout=timedelta(minutes=30),
    )

    gold_abandon = PythonOperator(
        task_id="gold_abandon",
        python_callable=rec.run_gold_abandon,
        doc_md=(
            "**Gold Abandon (`run_dbt.py gold abandon`):**\n"
            "- Đóng run Gold lỗi trước pha publish và dọn trạng thái chặn.\n"
            "- Yêu cầu `target_id=<gold_run_id>` và `confirm_writer_stopped=true`."
        ),
        pool=SPARK_POOL,
        execution_timeout=timedelta(minutes=15),
    )

    gold_resume_publish = PythonOperator(
        task_id="gold_resume_publish",
        python_callable=rec.run_gold_resume_publish,
        doc_md=(
            "**Gold Resume Publish (`gold publish` dims/facts/marts + `gold commit`):**\n"
            "- Dùng khi run Gold dừng giữa pha `PUBLISH`.\n"
            "- Publish idempotent nốt các hạng còn lại (`dims` → `facts` → `marts`) rồi `gold commit`.\n"
            "- Yêu cầu `target_id=<gold_run_id>`."
        ),
        pool=SPARK_POOL,
        execution_timeout=timedelta(minutes=30),
    )

    recover_state = PythonOperator(
        task_id="recover_state",
        python_callable=rec.run_recover_state,
        doc_md=(
            "**Khôi phục JSON State (`run_dbt.py recover-state`):**\n"
            "- Đối chiếu snapshot thực tế trên Iceberg để dựng lại `tools/dbt/logs/runs/state.json` từ `history/*.json`.\n"
            "- Yêu cầu `confirm_writer_stopped=true`."
        ),
        pool=SPARK_POOL,
        execution_timeout=timedelta(minutes=20),
    )

    quarantine_reject = PythonOperator(
        task_id="quarantine_reject",
        python_callable=rec.run_quarantine_reject,
        doc_md=(
            "**Quarantine Reject (bỏ hẳn dòng lỗi):**\n"
            "- Đánh `status = REJECTED` (ghi `rejected_at`, `rejected_by`, `rejected_reason`) cho các dòng `PENDING`/`DEAD` "
            "đã chọn trong `iceberg.silver_quarantine.rejected_records`; **không xóa** dòng (giữ dấu vết).\n"
            "- Chọn bằng `target_id=<run_id>` + `record_pks` (mỗi dòng một khóa, tự chuẩn hóa, được trộn nhiều bảng) "
            "và/hoặc `reason_code`; `table_names` (chọn nhiều) để giới hạn bảng; `reason` bắt buộc.\n"
            "- Log ghi số dòng REJECTED theo từng bảng; không khớp dòng nào thì fail `NOTHING_TO_REJECT`.\n"
            "- Từ chối nếu đang có run Silver chưa kết thúc (run đó có thể ghi lại quarantine và làm mất dấu REJECTED).\n"
            "- Dòng REJECTED không còn tính vào ngưỡng ở các run sau và bị ẩn khỏi panel Grafana."
        ),
        pool=SPARK_POOL,
        execution_timeout=timedelta(minutes=10),
    )

    finalize_recovery = PythonOperator(
        task_id="finalize_recovery",
        python_callable=rec.finalize_recovery,
        trigger_rule="none_failed_min_one_success",
        doc_md=(
            "**Ghi nhận kết quả phục hồi & Làm mới Metric:**\n"
            "- Cập nhật `iceberg.ops.run_status` (`ABANDONED` / `SUCCEEDED`) và ghi sự kiện vào `iceberg.ops.run_failures`.\n"
            "- Đặt lại metric `lakehouse_unresolved_run` trên Pushgateway để tắt cảnh báo Grafana."
        ),
        execution_timeout=timedelta(minutes=5),
        on_success_callback=tops.on_success,
    )

    branches = [
        diagnose_only,
        bronze_recover_writer,
        bronze_retry_batch,
        bronze_abandon_batch,
        silver_abandon,
        silver_resume_publish,
        gold_abandon,
        gold_resume_publish,
        recover_state,
        quarantine_reject,
    ]
    validate_and_diagnose >> branches >> finalize_recovery
