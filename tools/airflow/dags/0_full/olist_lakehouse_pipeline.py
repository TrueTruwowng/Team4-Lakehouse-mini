"""Pipeline thống nhất Olist Lakehouse (Bronze v6 -> Silver v5 WAP 3 pha -> Gold v3 WAP 3 pha).

Cách chạy trên giao diện Airflow 3 (nút Trigger DAG):
  - **Tab Single Run**:
    - `mode=daily` (mặc định, cũng là lịch chạy 02:00 giờ VN hằng ngày; SLA: dữ liệu Gold cập nhật xong trước 08:00): Bronze incremental -> Silver tích lũy -> Gold WAP.
    - `mode=full` (điền `confirm=FULL_RESYNC`): Bronze Full + cập nhật watermark -> Silver Full -> Gold WAP.
  - **Tab Backfill (`From` → `To`)**:
    - Dùng trực tiếp để replay theo khoảng ngày (trong giới hạn undo Oracle, tối đa ~7 ngày).
    - Không cần gõ `confirm`; không hỗ trợ `Run Backwards` hay mốc tương lai.
    - Run đầu tiên phủ cửa sổ từ mốc `From` tới hiện tại; các ngày kế tiếp trong cùng khoảng tự bỏ qua nhanh (`NO_CHANGES`).

Một UUID5 chung (`uuid5(ns, "<dag_id>:<airflow_run_id>")`) gắn xuyên suốt Bronze/Silver/Gold/quarantine/run_status.
Khi có lỗi cần bỏ qua batch/run cũ hoặc phục hồi writer, dùng DAG **40 · Lakehouse Recovery (`olist_recovery`)**.
"""
import os
from datetime import datetime, timedelta, timezone

from airflow.providers.standard.operators.python import PythonOperator
from airflow.sdk import DAG, CronTriggerTimetable, Param, TaskGroup

import bronze_audit_tasks as bronze_audit_mod
import bronze_ingest_tasks as bronze
import pipeline_dag_builder as tasks
import dbt_runner as runner
import dag_callbacks as tops

with DAG(
    dag_id="olist_lakehouse_pipeline",
    dag_display_name="00 · Olist Lakehouse Pipeline (Bronze → Silver → Gold)",
    description="Pipeline thống nhất: Bronze v6 upsert-only, Silver v5 WAP 3 pha + quarantine, Gold v3 WAP 3 pha.",
    doc_md=__doc__,
    start_date=datetime(2026, 12, 1, tzinfo=timezone.utc),
    schedule=CronTriggerTimetable("0 2 * * *", timezone=os.environ.get("LAKEHOUSE_TIMEZONE", "Asia/Ho_Chi_Minh")),
    catchup=False,
    max_active_runs=1,
    params={
        "mode": Param(
            "daily",
            type="string",
            enum=["daily", "full"],
            title="Chế độ chạy (Single Run)",
            description="daily (incremental hằng ngày) | full (full resync từ Oracle, cần confirm=FULL_RESYNC). Muốn replay theo khoảng ngày hãy dùng tab Backfill (From → To).",
        ),
        "confirm": Param(
            None,
            type=["string", "null"],
            title="Mã xác nhận (chỉ dùng cho mode=full)",
            description="Gõ FULL_RESYNC khi chọn mode=full; để trống khi chạy daily hoặc dùng tab Backfill.",
        ),
    },
    on_success_callback=tops.on_dag_success,
    on_failure_callback=tops.on_dag_failure,
    default_args={
        "owner": "dataops",
        "depends_on_past": False,
        "retries": tasks.INFRA_RETRIES,
        "retry_delay": tasks.INFRA_RETRY_DELAY,
        "retry_exponential_backoff": tasks.INFRA_RETRY_EXPONENTIAL_BACKOFF,
        "max_retry_delay": tasks.INFRA_MAX_RETRY_DELAY,
        "on_execute_callback": tops.on_task_start,
    },
    tags=["olist", "bronze", "silver", "gold", "pipeline", "wap", "dataops"],
) as dag:
    guard = PythonOperator(
        task_id="guard",
        python_callable=runner.guard_pipeline,
        doc_md=(
            "**Gác cổng đầu vào (chỉ đọc, không đụng Spark/Oracle):**\n"
            "- Sinh `UUID5` chung cho cả DAG run (dùng làm Bronze `batch_id`, Silver/Gold `run_id`, nhánh `wap_silver_<uuid>`/`wap_gold_<uuid>`).\n"
            "- Phân biệt `Single Run` (`daily`/`full` + kiểm `confirm=FULL_RESYNC`) và tab **Backfill** gốc (`run_type=backfill`: lấy `logical_date` làm mốc lùi, chặn mốc tương lai và `Run Backwards`).\n"
            "- Đọc `silver/gold status`: chặn sớm nếu đang có run **khác UUID** chưa xử lý và hướng dẫn dùng DAG `olist_recovery`."
        ),
        retries=tasks.INFRA_RETRIES,
        retry_delay=tasks.INFRA_RETRY_DELAY,
        retry_exponential_backoff=tasks.INFRA_RETRY_EXPONENTIAL_BACKOFF,
        max_retry_delay=tasks.INFRA_MAX_RETRY_DELAY,
        execution_timeout=timedelta(minutes=5),
        on_failure_callback=tops.on_failure,
    )

    with TaskGroup("bronze", prefix_group_id=False, tooltip="Tầng Bronze v6 (upsert-only từ Oracle, không WAP)"):
        bronze_ingest = PythonOperator(
            task_id="bronze_ingest",
            python_callable=bronze.run_bronze_for_mode,
            doc_md=(
                "**Ingest Oracle → Bronze v6 (upsert-only, không WAP):**\n"
                "- `daily`: đọc delta `(watermark_scn, current_scn]` với `--batch-id <UUID>` (idempotent).\n"
                "- **Tab Backfill (`From` → `To`)**: thăm dò `scn-window` tại `logical_date`; còn undo thì chạy `--lookback-scn`; các slot ngày đã được phủ bởi run trước trong cùng đợt Backfill tự bỏ qua nhanh (`NO_CHANGES`).\n"
                "- `full`: chụp lại toàn bộ 8 bảng tại SCN mới (`new --batch-id <UUID>`) và cập nhật watermark (`init-incremental`).\n"
                "- Khóa bị `DELETE` ở Oracle bị bỏ qua (`deleted_keys_ignored`). Nếu có dòng lỗi schema/định dạng ngày, quét và ghi log **đủ mọi dòng lỗi** rồi fail run (`BRONZE_SCHEMA_ERROR`)."
            ),
            pool=tasks.SPARK_POOL,
            retries=tasks.INFRA_RETRIES,
            retry_delay=tasks.INFRA_RETRY_DELAY,
            retry_exponential_backoff=tasks.INFRA_RETRY_EXPONENTIAL_BACKOFF,
            max_retry_delay=tasks.INFRA_MAX_RETRY_DELAY,
            execution_timeout=timedelta(minutes=45),
            on_failure_callback=bronze.on_failure,
        )
        bronze_audit = PythonOperator(
            task_id="bronze_audit",
            python_callable=bronze_audit_mod.audit_bronze_delta,
            op_kwargs={"source_task": "bronze_ingest"},
            doc_md=(
                "**Đối soát Bronze trên phần delta (không so toàn bảng với Oracle):**\n"
                "- Kiểm tra batch `SUCCEEDED` đúng contract `olist-v6-upsert-only` và đủ 8 bảng.\n"
                "- Xác minh `source_count == captured_count == upsert_count`, `payload_equal`, `pk_valid`, `metadata_valid` và số dòng `_batch_id = <UUID>` tại snapshot Iceberg khớp `captured_count`.\n"
                "- Đẩy metric Bronze Delta Completeness lên Pushgateway."
            ),
            pool=tasks.SPARK_POOL,
            retries=tasks.INFRA_RETRIES,
            retry_delay=tasks.INFRA_RETRY_DELAY,
            retry_exponential_backoff=tasks.INFRA_RETRY_EXPONENTIAL_BACKOFF,
            max_retry_delay=tasks.INFRA_MAX_RETRY_DELAY,
            execution_timeout=timedelta(minutes=15),
            on_failure_callback=bronze.on_failure,
        )
        bronze_ingest >> bronze_audit

    with TaskGroup("silver", prefix_group_id=False, tooltip="Tầng Silver v5 (WAP 3 pha: Write theo FK → Audit 8 bảng → Publish tuần tự)"):
        silver_begin, silver_commit = tasks.build_silver_tasks(tops.on_failure)

    with TaskGroup("gold", prefix_group_id=False, tooltip="Tầng Gold v3 (WAP 3 pha theo hạng: dims / facts / marts)"):
        gold_begin, gold_commit = tasks.build_gold_tasks(tops.on_failure)

    guard >> bronze_ingest
    bronze_audit >> silver_begin
    silver_commit >> gold_begin
