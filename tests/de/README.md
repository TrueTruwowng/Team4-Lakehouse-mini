# Kiểm thử DE — Bronze v6 / Silver v4 / Gold v2

Bộ kiểm tra gọn, không dùng dữ liệu hoặc volume dự án:

```bash
python3 -B -m unittest discover -s tests/de -p 'test_*.py' -v
python3 -B tests/de/run_isolated.py dbt
python3 -B tests/de/run_isolated.py spark
python3 -B tests/de/run_stack_smoke.py
```

| Bộ kiểm tra | Phạm vi |
| --- | --- |
| Unit | SCN/batch, state/backup, WAP journal, audit trước publish, publish-only retry, abandon và mất bằng chứng. |
| dbt parse | Model/macro/YAML hợp lệ, chưa thực thi dữ liệu. |
| Spark smoke | Nhánh WAP, snapshot Bronze cố định, Full rỗng với STATIC và publish; warehouse Hadoop trong container tạm. |
| Stack smoke | PostgreSQL + Spark Thrift tạm, CLI/dbt thật: Full Silver, Full Gold 22 model, INSERT/UPDATE lỗi, giữ bản cũ, FK quarantine, biên 5%, publish dở/retry và vượt ngưỡng/abandon. |

Stack smoke tạo dữ liệu tổng hợp 20 khóa để kiểm biên 5%; khi cố ý vượt ngưỡng sẽ xuất hiện dbt FAIL trong log rồi bài kiểm tra xác nhận run bị chặn và kết thúc PASS. Các container/network được dọn trong finally. JSON/log thử nằm ở thư mục tạm, không ở tools/dbt/logs của dự án.

Các test trong thư mục này phục vụ phát triển/nghiệm thu. Kiểm tra chạy mỗi batch nằm ở tools/dbt/tests và de_worker.py. Không lặp lại bộ kiểm thử sâu không liên quan. Không suy ra nghiệm thu Oracle/MinIO/JDBC Catalog thật từ fixture Hadoop.

[Hợp đồng](../../docs/de/contracts/silver-wap-quarantine.md) · [Runbook](../../docs/de/runbooks/silver-wap-quarantine.md)
