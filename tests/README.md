# Kiểm thử — code chia sẻ và bộ local

| Vị trí | Vai trò |
| --- | --- |
| [de/](de/README.md) | Unit test offline (stdlib), dbt parse, Spark smoke và stack smoke cho DE (Bronze v6 / Silver v4 WAP+Quarantine / Gold v2) |
| [oracle/test_loader.py](oracle/test_loader.py) | Unit test loader CSV → Oracle |
| [airflow/](airflow) | Unit test **offline** cho DAG/plugin Airflow (129 test): đối soát Bronze, chọn lệnh/phân loại lỗi Silver-Gold, tham số backfill, sổ lỗi và rollback. Không cần Airflow, Spark hay Docker |
| `tests/ingestion/` — local cá nhân | Unit/acceptance helpers của DE, không phân phối trong repo |
| `fixtures/` | Dữ liệu cố ý lỗi của lab mẫu |
| [tools/dbt/tests/silver](../tools/dbt/tests/silver), [gold](../tools/dbt/tests/gold) | Data tests dùng thực sự bởi launcher Silver/Gold; cần có trong repo |

Khởi tạo hệ thống theo [Full load](../docs/de/runbooks/full-load.md); kiểm kết quả theo [labs](../docs/de/labs/README.md). Checkout chung không cần bộ tests/ingestion để ingest.

## Quy ước: test nào được commit

Chỉ commit test **chạy một lệnh và lặp lại được mọi lúc** (unit test offline như `tests/airflow`, `tests/oracle`). Dữ liệu và kịch bản chạy tay trên máy (`tests/fixtures/olist_scenarios/`, `tests/local/`, `tests/synthetic_olist/work/`) nằm trong `.gitignore`, không đẩy lên remote.

Ngoại lệ có chủ ý: [tests/scenario/](scenario/) chứa các **kịch bản kiểm thử full pipeline** (dữ liệu thử sinh bằng SQL, kèm bằng chứng chạy) và **được commit**. Kịch bản 1: [scenario/dailyrun/](scenario/dailyrun/README.md) (200.000 dòng order, so KPI trước / dự kiến / thực tế).

## Unit test Airflow (DAG và plugin)

~~~bash
python -m pytest tests/airflow -q
~~~

Chạy từ gốc repo, chỉ cần Python và `pytest`. Các hàm thuần trong `tools/airflow/plugins/` được tách khỏi Airflow/Spark để test được ở đây; test **không** chứng minh DAG chạy đúng trên Airflow (việc đó kiểm bằng cách chạy DAG thật, kết quả ở [runbook mục 5-6](../docs/runbook.md)).

## Unit test Oracle

~~~bash
python3 -B -m unittest discover -s tests/oracle -v
~~~

Dùng stdlib và mock/dữ liệu tạm; không cần Oracle, .env hoặc CSV thật. Test xác nhận hành vi code, không thay đối soát hoặc diễn tập rollback trên database thật.

| Hàm kiểm thử | Nội dung kiểm tra |
| --- | --- |
| `test_values_preserve_zip_precision_and_normalize_blank_cells` | ZIP `"00123"` giữ nguyên; ô chỉ có khoảng trắng thành `None`; số tiền dùng `Decimal`; số nguyên và timestamp được chuyển đúng kiểu. |
| `test_values_reject_numeric_overflow_fraction_and_bad_timestamp` | Từ chối số âm, `NaN`, số vượt giới hạn Oracle, số lẻ ở cột nguyên và timestamp sai. |
| `test_config_uses_application_password_and_environment_precedence` | Dùng mật khẩu application; biến môi trường được ưu tiên hơn giá trị trong `.env` giả lập. |
| `test_config_never_uses_admin_password_as_application_password` | Thiếu mật khẩu application thì báo lỗi, không lấy mật khẩu SYS/SYSTEM thay thế. |
| `test_input_rejects_header_changes_and_duplicate_primary_keys` | Phát hiện CSV sai header và khóa chính bị trùng bằng các file thử nhỏ. |
| `test_nonempty_database_is_rejected` | Giả lập bảng đã có một dòng để xác nhận loader từ chối nạp chồng. |
| `test_reconciliation_compares_decimal_values_without_string_scale` | Xác nhận `Decimal("2")` và `Decimal("2.00")` được xem là cùng giá trị khi đối soát. |
| `test_failed_load_rolls_back_all_tables_without_committing` | Giả lập `copy_table` gặp lỗi; xác nhận loader gọi `rollback()` đúng một lần và không gọi `commit()`. |

## Kiểm chứng khác

Máy có bộ test ingestion cá nhân có thể chạy `python3 -B -m unittest discover -s tests/ingestion -v`. Không lấy kết quả bộ local làm điều kiện để đồng đội chạy pipeline.

Các verify tích hợp thuộc code chia sẻ được liệt kê tại [recovery](../docs/de/runbooks/recovery.md#reset-toàn-đầu-ra); chúng có thể tạo fixture riêng và không tự là nghiệm thu nghiệp vụ. Hai test tổng hợp mỗi tầng dbt chạy theo launcher; generic YAML dành cho audit khi cần.

Không tạo lại báo cáo JSON/Markdown evidence tự động hoặc commit dataset/log thô/credentials. Ghi kết quả chỉ theo lần chạy quan sát được trong đúng môi trường.

## DE CLI refactor

Xem [tests/de](de/README.md): unit test stdlib, dbt parse và kiểm thử PostgreSQL/Spark/CLI cô lập. Airflow tests ở trên vẫn thuộc contract trước refactor cho đến đợt đồng bộ DataOps.
