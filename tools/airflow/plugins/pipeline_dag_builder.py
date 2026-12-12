"""Task graph builders for unified olist_lakehouse_pipeline DAG (3 clean WAP phases with explicit gates)."""
from __future__ import annotations

from datetime import timedelta

SILVER_TABLE_ORDER = (
    "product_category_name_translation",
    "customers",
    "sellers",
    "products",
    "orders",
    "order_items",
    "order_payments",
    "order_reviews",
)

SILVER_WRITE_PARENTS = {
    "product_category_name_translation": (),
    "customers": (),
    "sellers": (),
    "products": ("product_category_name_translation",),
    "orders": ("customers",),
    "order_items": ("orders", "products", "sellers"),
    "order_payments": ("orders",),
    "order_reviews": ("orders",),
}

# Backwards-compatible alias for tests/imports
SILVER_AUDIT_PARENTS = SILVER_WRITE_PARENTS

GOLD_TIERS = ("dims", "facts", "marts")
GOLD_TIER_DESC = {
    "dims": "7 bảng dimension (`dim_category`, `dim_customer`, `dim_date`, `dim_order_status`, `dim_payment_type`, `dim_product`, `dim_seller`)",
    "facts": "4 bảng fact (`fct_order_items`, `fct_order_payments`, `fct_order_reviews`, `fct_orders`)",
    "marts": "11 bảng mart tổng hợp KPI (`mart_*`)",
}
SPARK_POOL = "spark_slot"
# Retry chỉ có tác dụng với lỗi hạ tầng (runner/Bronze ném AirflowException thường); lỗi dữ liệu, ngưỡng,
# cấu trúc, run khác đang chặn hay writer chưa chắc đã dừng ném AirflowFailException nên Airflow không retry.
INFRA_RETRIES = 2
# Backoff lũy thừa: chờ ~2 phút rồi ~4 phút (Airflow nhân đôi mỗi lần, có jitter), không quá 10 phút.
INFRA_RETRY_DELAY = timedelta(minutes=2)
INFRA_RETRY_EXPONENTIAL_BACKOFF = True
INFRA_MAX_RETRY_DELAY = timedelta(minutes=10)


def build_silver_tasks(on_failure_cb):
    """Build 3-stage Silver WAP graph with explicit Write-Done and Audit-Gate barrier nodes:

      silver_begin
        -> [silver_write: 8 tables in FK order]
        -> silver_write_done (gate: all 8 writes succeeded)
        -> [silver_audit: all 8 tables]
        -> silver_audit_gate (gate D3: all 8 audits passed -> allow publish; any fail -> block publish)
        -> [silver_publish: 8 tables sequentially parent -> child]
        -> silver_commit
    """
    from airflow.providers.standard.operators.empty import EmptyOperator
    from airflow.providers.standard.operators.python import PythonOperator
    from airflow.sdk import TaskGroup
    import dbt_runner as runner

    silver_begin = PythonOperator(
        task_id="silver_begin",
        python_callable=runner.silver_step,
        op_kwargs={"step": "begin"},
        doc_md=(
            "**Khởi tạo lượt chạy Silver WAP (`silver begin`):**\n"
            "- Chốt chuỗi batch Bronze tích lũy từ checkpoint (`_source_scn > scn_floor`) bằng `chain_to()`, đóng băng `bronze_inputs`, `as_of` và chính sách ngưỡng `quality_policy.json`.\n"
            "- Tạo nhánh `wap_silver_<uuid>` trên cả 8 bảng `iceberg.silver.*` từ `main` hiện tại và đảm bảo bảng quarantine `rejected_records` (`write.wap.enabled=false`).\n"
            "- Nếu retry cùng UUID thì trả lại nguyên đầu vào đã đóng băng; bảng không có dòng thay đổi được đánh dấu `NO_CHANGES`."
        ),
        pool=SPARK_POOL,
        retries=INFRA_RETRIES,
        retry_delay=INFRA_RETRY_DELAY,
        retry_exponential_backoff=INFRA_RETRY_EXPONENTIAL_BACKOFF,
        max_retry_delay=INFRA_MAX_RETRY_DELAY,
        execution_timeout=timedelta(minutes=15),
        on_failure_callback=on_failure_cb,
    )

    with TaskGroup(
        "silver_write",
        prefix_group_id=False,
        tooltip="Pha 1 — Write: ghi dòng sạch vào nhánh WAP theo thứ tự FK & đẩy dòng lỗi thẳng vào quarantine main",
    ) as write_group:
        writes = {}
        for tbl in SILVER_TABLE_ORDER:
            parents = SILVER_WRITE_PARENTS[tbl]
            dep_note = (
                f"Chạy sau khi bảng cha đã write: `{', '.join(parents)}`."
                if parents
                else "Bảng gốc (không phụ thuộc FK cha)."
            )
            writes[tbl] = PythonOperator(
                task_id=f"{tbl}_silver_write",
                python_callable=runner.silver_step,
                op_kwargs={"step": "write", "table": tbl},
                doc_md=(
                    f"**Silver Write — `{tbl}` (`silver write --table {tbl}`):**\n"
                    f"- {dep_note}\n"
                    f"- Chuẩn hóa và phân loại dữ liệu nguồn (`_source_scn > scn_floor` ở incremental, toàn snapshot ở full).\n"
                    f"- Ghi dòng sạch lên nhánh `wap_silver_<uuid>` của `iceberg.silver.{tbl}` (`main` không đổi).\n"
                    f"- Ghi dòng lỗi mức dòng thẳng vào `iceberg.silver_quarantine.rejected_records` trên `main` (delete+append theo `(run_id, table_name)`).\n"
                    f"- Nếu ghi lại bảng này, tự động xóa dấu `audited` của chính nó và các bảng con."
                ),
                pool=SPARK_POOL,
                retries=INFRA_RETRIES,
                retry_delay=INFRA_RETRY_DELAY,
                retry_exponential_backoff=INFRA_RETRY_EXPONENTIAL_BACKOFF,
                max_retry_delay=INFRA_MAX_RETRY_DELAY,
                execution_timeout=timedelta(minutes=30),
                on_failure_callback=on_failure_cb,
            )
        for tbl in SILVER_TABLE_ORDER:
            for parent in SILVER_WRITE_PARENTS[tbl]:
                writes[parent] >> writes[tbl]

    silver_write_done = EmptyOperator(
        task_id="silver_write_done",
        trigger_rule="all_success",
        doc_md=(
            "**Cổng chốt Pha Write (`all_success`):**\n"
            "- Chỉ mở khi **toàn bộ 8 bảng Silver** đã ghi xong ứng viên lên nhánh `wap_silver_<uuid>` (và dòng lỗi vào quarantine `main`).\n"
            "- Sau cổng này mới bắt đầu pha Audit cho cả 8 bảng."
        ),
    )

    with TaskGroup(
        "silver_audit",
        prefix_group_id=False,
        tooltip="Pha 2 — Audit: kiểm tra YAML tests, contract, đối soát delta và ngưỡng quarantine cho đủ 8 bảng",
    ) as audit_group:
        for tbl in SILVER_TABLE_ORDER:
            PythonOperator(
                task_id=f"{tbl}_silver_audit",
                python_callable=runner.silver_step,
                op_kwargs={"step": "audit", "table": tbl},
                doc_md=(
                    f"**Silver Audit — `{tbl}` (`silver audit --table {tbl}`):**\n"
                    f"- Chạy dbt YAML tests trên nhánh `wap_silver_<uuid>` và 2 contract test (`assert_silver_full_contract`, `assert_silver_quarantine_contract`) giới hạn cho `{tbl}`.\n"
                    f"- Kiểm lỗi cấu trúc (PK NULL/trùng → `STRUCTURAL`), đối soát chuỗi batch Bronze, và kiểm ngưỡng quarantine theo hạng + sàn 1000 + trần 10% (loại trừ bản `DEAD` đã abandon).\n"
                    f"- Đẩy metric `lakehouse_silver_input_rows`, `lakehouse_silver_rejected_rows`, `lakehouse_silver_threshold_rows` lên Pushgateway."
                ),
                pool=SPARK_POOL,
                retries=INFRA_RETRIES,
                retry_delay=INFRA_RETRY_DELAY,
                retry_exponential_backoff=INFRA_RETRY_EXPONENTIAL_BACKOFF,
                max_retry_delay=INFRA_MAX_RETRY_DELAY,
                execution_timeout=timedelta(minutes=20),
                on_failure_callback=on_failure_cb,
            )

    silver_audit_gate = EmptyOperator(
        task_id="silver_audit_gate",
        trigger_rule="all_success",
        doc_md=(
            "**Cổng quyết định Publish — Quy tắc D3 (`all_success`):**\n"
            "- **ĐẠT (cả 8 bảng audit PASS)**: mở cổng cho pha `silver_publish` đưa toàn bộ 8 bảng lên `main`.\n"
            "- **KHÔNG ĐẠT (chỉ cần 1 bảng audit FAIL)**: chặn toàn bộ pha `silver_publish` (`upstream_failed`); `main` hoàn toàn nguyên vẹn, không có trạng thái nửa vời."
        ),
    )

    with TaskGroup(
        "silver_publish",
        prefix_group_id=False,
        tooltip="Pha 3 — Publish: chỉ chạy khi silver_audit_gate xanh; fast-forward nhánh WAP lên main tuần tự cha → con",
    ) as publish_group:
        publishes = []
        for idx, tbl in enumerate(SILVER_TABLE_ORDER, 1):
            publishes.append(
                PythonOperator(
                    task_id=f"{tbl}_silver_publish",
                    python_callable=runner.silver_step,
                    op_kwargs={"step": "publish", "table": tbl},
                    doc_md=(
                        f"**Silver Publish ({idx}/8) — `{tbl}` (`silver publish --table {tbl}`):**\n"
                        f"- Chỉ chạy sau khi `silver_audit_gate` xanh (đủ 8 bảng audit đạt).\n"
                        f"- Thực hiện `fast_forward` nhánh `wap_silver_<uuid>` lên `main` của `iceberg.silver.{tbl}` (idempotent: nếu `main` đã ở đúng snapshot ứng viên thì bỏ qua, không tạo snapshot mới).\n"
                        f"- Tự động chuyển các dòng `PENDING`/`DEAD` cũ trong quarantine thành `RESOLVED` nếu khóa đó vừa được chấp nhận lên `main`."
                    ),
                    pool=SPARK_POOL,
                    retries=INFRA_RETRIES,
                    retry_delay=INFRA_RETRY_DELAY,
                    retry_exponential_backoff=INFRA_RETRY_EXPONENTIAL_BACKOFF,
                    max_retry_delay=INFRA_MAX_RETRY_DELAY,
                    execution_timeout=timedelta(minutes=15),
                    on_failure_callback=on_failure_cb,
                )
            )
        for prev_pub, next_pub in zip(publishes, publishes[1:]):
            prev_pub >> next_pub

    silver_commit = PythonOperator(
        task_id="silver_commit",
        python_callable=runner.silver_step,
        op_kwargs={"step": "commit"},
        doc_md=(
            "**Chốt checkpoint Silver (`silver commit`):**\n"
            "- Xác nhận đủ 8 bảng Silver đã publish xong, ghi nhận checkpoint Silver mới vào `state.json`, đóng `active_run`.\n"
            "- Cập nhật `iceberg.ops.run_status` sang `SUCCEEDED` (hoặc `NO_CHANGES`) và đẩy metric tổng kết tầng Silver."
        ),
        pool=SPARK_POOL,
        retries=INFRA_RETRIES,
        retry_delay=INFRA_RETRY_DELAY,
        retry_exponential_backoff=INFRA_RETRY_EXPONENTIAL_BACKOFF,
        max_retry_delay=INFRA_MAX_RETRY_DELAY,
        execution_timeout=timedelta(minutes=10),
        on_failure_callback=on_failure_cb,
    )

    silver_begin >> write_group >> silver_write_done >> audit_group >> silver_audit_gate >> publish_group >> silver_commit
    return silver_begin, silver_commit


def build_gold_tasks(on_failure_cb):
    """Build 3-stage Gold WAP graph with explicit Write-Done and Audit-Gate barrier nodes:

      gold_begin
        -> [gold_write: dims -> facts -> marts]
        -> gold_write_done
        -> [gold_audit: dims, facts, marts]
        -> gold_audit_gate
        -> [gold_publish: dims -> facts -> marts]
        -> gold_commit
    """
    from airflow.providers.standard.operators.empty import EmptyOperator
    from airflow.providers.standard.operators.python import PythonOperator
    from airflow.sdk import TaskGroup
    import dbt_runner as runner

    gold_begin = PythonOperator(
        task_id="gold_begin",
        python_callable=runner.gold_step,
        op_kwargs={"step": "begin"},
        doc_md=(
            "**Khởi tạo lượt chạy Gold WAP (`gold begin`):**\n"
            "- Đóng băng 8 snapshot từ checkpoint Silver vừa commit (nếu Silver không đổi so với checkpoint Gold cũ thì trả `NO_CHANGES` để đi nhanh).\n"
            "- Bootstrap bảng Gold còn thiếu (0 snapshot trên `main`) và tạo nhánh `wap_gold_<uuid>` trên toàn bộ 22 bảng `iceberg.gold.*`."
        ),
        pool=SPARK_POOL,
        retries=INFRA_RETRIES,
        retry_delay=INFRA_RETRY_DELAY,
        retry_exponential_backoff=INFRA_RETRY_EXPONENTIAL_BACKOFF,
        max_retry_delay=INFRA_MAX_RETRY_DELAY,
        execution_timeout=timedelta(minutes=20),
        on_failure_callback=on_failure_cb,
    )

    with TaskGroup(
        "gold_write",
        prefix_group_id=False,
        tooltip="Pha 1 — Write Gold trên nhánh WAP theo thứ tự dims → facts → marts",
    ) as write_group:
        w_tasks = [
            PythonOperator(
                task_id=f"gold_{tier}_write",
                python_callable=runner.gold_step,
                op_kwargs={"step": "write", "tier": tier},
                doc_md=(
                    f"**Gold Write — hạng `{tier}` (`gold write --tier {tier}`):**\n"
                    f"- Xây dựng {GOLD_TIER_DESC[tier]} trên nhánh `wap_gold_<uuid>` bằng `delete` + `append` (không đụng `main`).\n"
                    f"- Các bảng phụ thuộc đọc tầng trên trực tiếp trên nhánh ứng viên qua macro `gold_candidate()`."
                ),
                pool=SPARK_POOL,
                retries=INFRA_RETRIES,
                retry_delay=INFRA_RETRY_DELAY,
                retry_exponential_backoff=INFRA_RETRY_EXPONENTIAL_BACKOFF,
                max_retry_delay=INFRA_MAX_RETRY_DELAY,
                execution_timeout=timedelta(minutes=45),
                on_failure_callback=on_failure_cb,
            )
            for tier in GOLD_TIERS
        ]
        for a, b in zip(w_tasks, w_tasks[1:]):
            a >> b

    gold_write_done = EmptyOperator(
        task_id="gold_write_done",
        trigger_rule="all_success",
        doc_md="**Cổng chốt Pha Write Gold (`all_success`):** chỉ mở khi cả 3 hạng `dims`, `facts`, `marts` đã write xong trên nhánh `wap_gold_<uuid>`.",
    )

    with TaskGroup(
        "gold_audit",
        prefix_group_id=False,
        tooltip="Pha 2 — Audit Gold: chạy YAML tests và contract tests trên nhánh WAP cho đủ 3 hạng",
    ) as audit_group:
        for tier in GOLD_TIERS:
            extra_contract = {
                "dims": "Chạy toàn bộ dbt YAML schema tests của hạng `dims` trên nhánh `wap_gold_<uuid>`.",
                "facts": "Chạy dbt YAML tests + `assert_gold_core_contract` (đối chiếu tổng hợp `fct_orders` với 8 snapshot Silver).",
                "marts": "Chạy dbt YAML tests + `assert_gold_marts_contract` (đối chiếu nhất quán M01–M40 giữa 11 mart với các bảng fact).",
            }[tier]
            PythonOperator(
                task_id=f"gold_{tier}_audit",
                python_callable=runner.gold_step,
                op_kwargs={"step": "audit", "tier": tier},
                doc_md=(
                    f"**Gold Audit — hạng `{tier}` (`gold audit --tier {tier}`):**\n"
                    f"- {extra_contract}\n"
                    f"- Đếm số dòng tại snapshot ứng viên và xác minh `main` chưa hề thay đổi."
                ),
                pool=SPARK_POOL,
                retries=INFRA_RETRIES,
                retry_delay=INFRA_RETRY_DELAY,
                retry_exponential_backoff=INFRA_RETRY_EXPONENTIAL_BACKOFF,
                max_retry_delay=INFRA_MAX_RETRY_DELAY,
                execution_timeout=timedelta(minutes=30),
                on_failure_callback=on_failure_cb,
            )

    gold_audit_gate = EmptyOperator(
        task_id="gold_audit_gate",
        trigger_rule="all_success",
        doc_md=(
            "**Cổng quyết định Publish Gold (`all_success`):**\n"
            "- **ĐẠT (cả 3 hạng audit PASS)**: mở cổng cho `gold_publish` đưa cả 22 bảng lên `main`.\n"
            "- **KHÔNG ĐẠT**: chặn toàn bộ `gold_publish`, giữ nguyên `main` Gold cũ."
        ),
    )

    with TaskGroup(
        "gold_publish",
        prefix_group_id=False,
        tooltip="Pha 3 — Publish Gold: chỉ chạy khi gold_audit_gate xanh; fast-forward dims → facts → marts lên main",
    ) as publish_group:
        p_tasks = [
            PythonOperator(
                task_id=f"gold_{tier}_publish",
                python_callable=runner.gold_step,
                op_kwargs={"step": "publish", "tier": tier},
                doc_md=(
                    f"**Gold Publish — hạng `{tier}` (`gold publish --tier {tier}`):**\n"
                    f"- Chỉ chạy sau khi `gold_audit_gate` xanh.\n"
                    f"- `fast_forward` nhánh `wap_gold_<uuid>` lên `main` cho {GOLD_TIER_DESC[tier]} (idempotent)."
                ),
                pool=SPARK_POOL,
                retries=INFRA_RETRIES,
                retry_delay=INFRA_RETRY_DELAY,
                retry_exponential_backoff=INFRA_RETRY_EXPONENTIAL_BACKOFF,
                max_retry_delay=INFRA_MAX_RETRY_DELAY,
                execution_timeout=timedelta(minutes=15),
                on_failure_callback=on_failure_cb,
            )
            for tier in GOLD_TIERS
        ]
        for a, b in zip(p_tasks, p_tasks[1:]):
            a >> b

    gold_commit = PythonOperator(
        task_id="gold_commit",
        python_callable=runner.gold_step,
        op_kwargs={"step": "commit"},
        doc_md=(
            "**Chốt checkpoint Gold (`gold commit`):**\n"
            "- Xác nhận đủ 22 bảng Gold đã publish xong, cập nhật checkpoint Gold trong `state.json` và đóng `active_run`.\n"
            "- Cập nhật `iceberg.ops.run_status` sang `SUCCEEDED` (hoặc `NO_CHANGES`) và đẩy metric số dòng Gold."
        ),
        pool=SPARK_POOL,
        retries=INFRA_RETRIES,
        retry_delay=INFRA_RETRY_DELAY,
        retry_exponential_backoff=INFRA_RETRY_EXPONENTIAL_BACKOFF,
        max_retry_delay=INFRA_MAX_RETRY_DELAY,
        execution_timeout=timedelta(minutes=10),
        on_failure_callback=on_failure_cb,
    )

    gold_begin >> write_group >> gold_write_done >> audit_group >> gold_audit_gate >> publish_group >> gold_commit
    return gold_begin, gold_commit
