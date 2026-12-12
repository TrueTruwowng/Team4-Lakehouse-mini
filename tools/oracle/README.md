# Oracle — nguồn Olist giả lập backend

**Đầu vào:** 8 CSV Olist tại `tools/oracle/data/` hoặc thư mục được truyền qua `--data-dir`. **Đầu ra:** 8 bảng đã commit trong `OLIST/FREEPDB1`. Sau khởi tạo, pipeline lakehouse đọc Oracle qua JDBC.

Khởi tạo từ đầu theo **[Full load, bước chuẩn bị](../../docs/de/runbooks/full-load.md#1-chuẩn-bị)**. Mapping/schema/khóa: [contract nguồn](../../docs/de/contracts/source.md). Trạng thái đã kiểm chứng: [labs](../../docs/de/labs/README.md).

| File | Vai trò |
| --- | --- |
| [olist_source.sql](olist_source.sql) | DDL 8 bảng, PK/FK/check/index và comment; giữ tên cột CSV gốc |
| [init/01_create_olist_schema.sh](init/01_create_olist_schema.sh) | Init schema khi volume Oracle mới; không nạp CSV |
| [load_olist.py](load_olist.py) | Kiểm CSV, nạp theo transaction, đối soát rồi commit |
| [requirements.txt](requirements.txt) | Driver Thin và dotenv cho loader host |

## Giao diện loader

| Lệnh | Hành vi |
| --- | --- |
| `check` | Chỉ đọc CSV; stdlib Python 3.11+, không cần Oracle/driver |
| `load` | Kiểm nguồn, yêu cầu bảng rỗng, nạp/đối soát rồi commit; cần requirements và Oracle |
| `--data-dir / --env-file / --batch-size` | Chọn input/config/kích thước nạp; xem --help |

`Inserted ...` chưa phải commit. Loader từ chối nạp chồng; Oracle DDL tự commit và không được rollback cùng insert. Đối soát loader là tổng hợp count/NULL/min-max/PK/FK/checksum, khác đối soát payload đầy đủ của Bronze.

## Kết nối DBeaver

Driver Oracle, Basic, host `127.0.0.1`, port `ORACLE_PORT` (mặc định 1521), **Service Name FREEPDB1**, user OLIST, password `ORACLE_APP_PASSWORD`, role Normal. Quản trị dùng tài khoản riêng theo .env; không dùng SYS/SYSTEM làm credential loader.

User/schema, password và init scripts đã áp lên volume không tự thay đổi chỉ bằng restart hoặc sửa .env. Cần quản lý nguồn/marker có chủ đích khi restore/clone.

Kiểm thử loader và giới hạn mock ở [tests](../../tests/README.md). Cơ chế/hàm ở [bảng tra DE](../../docs/de/mechanisms.md).
