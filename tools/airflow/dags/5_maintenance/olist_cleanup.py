"""Dọn dẹp định kỳ: xóa nhánh `wap_*` của run đã kết thúc > 7 ngày, xóa sổ lỗi > 7 ngày,
và expire snapshot Iceberg cũ hơn 7 ngày (mặc định dry_run=true).
"""
import os
from datetime import datetime, timedelta, timezone

from airflow.providers.standard.operators.python import PythonOperator
from airflow.sdk import DAG, CronTriggerTimetable, Param

import cleanup_tasks as cops
import dag_callbacks as tops

with DAG(
    dag_id="olist_cleanup",
    dag_display_name="91 · Cleanup (WAP branches & Snapshots)",
    description="Xóa nhánh wap_* quá 7 ngày, dọn sổ lỗi quá 7 ngày, và expire snapshot Iceberg (mặc định dry-run).",
    doc_md=__doc__,
    start_date=datetime(2026, 12, 2, tzinfo=timezone.utc),
    schedule=CronTriggerTimetable("0 3 * * *", timezone=os.environ.get("LAKEHOUSE_TIMEZONE", "Asia/Ho_Chi_Minh")),
    catchup=False,
    max_active_runs=1,
    params={
        "dry_run": Param(
            True,
            type="boolean",
            description="true = chỉ đếm snapshot sẽ expire; false + confirm=EXPIRE_SNAPSHOTS = xóa thật trên MinIO.",
        ),
        "older_than_days": Param(
            7,
            type="integer",
            minimum=1,
            description="Giữ nhánh WAP, sổ lỗi và snapshot trong N ngày gần nhất (mặc định 7).",
        ),
        "include_bronze": Param(
            False,
            type="boolean",
            description="Thêm 8 bảng Bronze vào phạm vi expire khi không còn run Silver/Gold nào đang mở.",
        ),
        "confirm": Param("", type="string", description="Gõ EXPIRE_SNAPSHOTS khi dry_run=false."),
    },
    default_args={
        "owner": "dataops",
        "depends_on_past": False,
        "retries": 0,
        "on_failure_callback": tops.on_failure,
    },
    tags=["olist", "cleanup", "dataops"],
) as dag:
    drop_branches = PythonOperator(
        task_id="drop_expired_wap_branches_and_logs",
        python_callable=cops.run_drop_branches_and_logs,
        doc_md=(
            "**Dọn nhánh WAP cũ và sổ lỗi > N ngày:**\n"
            "- Xóa nhánh `wap_*` trên 8 bảng Silver và 22 bảng Gold thuộc các run đã kết thúc (`SUCCEEDED`/`ABANDONED`) quá `older_than_days` (không đụng run đang mở).\n"
            "- Xóa các bản ghi quá hạn trong `iceberg.ops.run_failures`."
        ),
        execution_timeout=timedelta(minutes=30),
    )
    expire = PythonOperator(
        task_id="expire_old_snapshots",
        python_callable=cops.run_expire,
        doc_md=(
            "**Expire snapshot Iceberg cũ (mặc định `dry_run=true`):**\n"
            "- Đếm và (khi `dry_run=false` + `confirm=EXPIRE_SNAPSHOTS`) gọi `iceberg.system.expire_snapshots` giải phóng file cũ trên MinIO.\n"
            "- Luôn giữ snapshot đang được `main`, checkpoint hoặc run đang mở tham chiếu."
        ),
        execution_timeout=timedelta(minutes=60),
        on_success_callback=tops.on_success,
    )
    drop_branches >> expire
