# ConfigStream · IT4043E

**Nhóm 4** · Phạm Công Hoàng · Lê Tiến Hợp · Mai Vũ Hoàng · Nguyễn Đức Dũng

[Báo cáo SoICT](docs/ConfigStream.pdf) · [Hướng dẫn demo và đọc code](docs/milestone-demo.md) · [Kết quả thực nghiệm](workloads/results/milestone/) · [Nhánh phát triển](https://github.com/kongwoang/ConfigStream/tree/dev)

Một router đổi `timeout=10` thành `timeout=20`. Kafka nhận lại cùng bản tin nhiều lần. Nếu Spark dừng ngay sau khi ghi dữ liệu, làm sao biết lịch sử vẫn chỉ có **hai phiên bản và một thay đổi**?

![Luồng từ Kafka qua Spark tới MinIO, Elasticsearch và API](docs/pipeline.png)

## Chạy nhanh

Cần Git, Make và Python có `venv`, `pip`. Lần đầu chạy cần mạng để cài môi trường Python 3.12.

```sh
git clone --branch final --single-branch https://github.com/kongwoang/ConfigStream.git
cd ConfigStream
make setup
make processing-demo
```

Ví dụ trên chạy cục bộ, chuẩn hoá hai cấu hình, che mật khẩu rồi in các dòng thay đổi. Để xem dashboard với kết quả đã lưu, dùng Node.js 24, chạy `(cd frontend && npm ci)`, sau đó `make demo-ui` và mở [trang tổng quan](http://127.0.0.1:13000/).

## Demo chính với 5.062.923 dòng RPKI

Trên máy đã chuẩn bị K3s, mở `make demo-live`, `make monitor` và `make rpki-demo RPKI_LIMIT=1000` trong ba terminal. Xem [cách chuẩn bị và đọc code](docs/milestone-demo.md) và [14 tệp nguồn](data/). Mở [RPKI States](http://127.0.0.1:13000/rpki/) và chọn ngày 14 để thấy 256 quyền được thêm, 453 quyền biến mất.

![Kết quả từ bảng Trino theo ngày](docs/rpki.png)

[Airflow](infra/airflow/dags/rpki.py) điều phối hai bước. [Spark trên K3s](src/spark/rpki_job.py) giữ 5.085 offset Kafka ở Bronze, loại 14 lần gửi lại, tách dòng ở Silver và tạo lịch sử 367.204 quyền ở Gold. [PyIceberg](infra/lakehouse/rpki.py) đăng ký tệp Parquet trên MinIO. [dbt chạy trên Trino](infra/lakehouse/dbt/models/rpki_daily.sql) tạo bảng 14 ngày cho dashboard. Sau Spark, [pod Trino](infra/trino/pod.yaml) chạy SQL trên cùng node K3s. Airflow, PyIceberg, dbt CLI và gateway chạy trên host.

Mở [demo Airflow trong 60 giây](docs/milestone-demo.md#demo-airflow-trong-60-giây) để xem Graph, XCom và log. Sau khi DAG thành công, `make rpki-show` đối chiếu số dòng trên MinIO với kết quả Trino và kiểm tra dashboard đang hiển thị lần chạy nào.

## Demo thử lỗi router và đọc code

| Thứ tự | Điểm cần chỉ trong code |
| --- | --- |
| 1. Gửi dữ liệu | [Producer](infra/k8s/application.py) gửi v1, v2, v1 vào [Kafka](src/messaging/kafka_producer.py). |
| 2. Chạy trên K3s | [submit.py](infra/k8s/scripts/submit.py) tạo lệnh `spark-submit` ở chế độ cluster, tách driver và executor. |
| 3. Biến đổi | [Spark](src/spark/streaming/identity.py) kiểm tra định danh, [state](src/processing/state.py) giữ phiên bản theo thiết bị, [diff](src/processing/diff.py) so sánh hai phiên bản liền kề. |
| 4. Ghi và phục hồi | [Lake sink](src/spark/streaming/sinks/lake.py) xác minh Parquet trên MinIO trước khi công bố manifest. [Demo](infra/k8s/scripts/demo.py) kiểm tra manifest và checkpoint sau khi khởi động lại. |
| 5. Truy vấn | [Elasticsearch](src/search/sink.py) lưu chỉ mục metadata để [FastAPI](src/api/service.py) trả lịch sử cho [dashboard](frontend/). |
| 6. Phân tích riêng | [Airflow](infra/airflow/dags/terrads.py) chạy [Spark MLlib và GraphFrames](src/analytics/terrads.py), sau đó [Trino](infra/trino/profiles.sql) đọc Parquet và đối chiếu kết quả. |

**Xem luồng trên [Operations](http://127.0.0.1:13000/operations/).** Nhấn **Replay flow** để phát lại tám bước từ Kafka đến API, chọn một khối để xem dữ liệu và mở code. Khi chạy trực tiếp, **Open live history** dẫn đến đúng thiết bị của lần chạy.

![Luồng xử lý và khôi phục trên Operations](docs/lakehouse.png)

Trên [máy đã chuẩn bị K3s](infra/k8s/), chạy `make lakehouse-setup` một lần. Chạy `make demo-live` rồi mở [Operations](http://127.0.0.1:13000/operations/). Trong terminal thứ hai chạy `make lakehouse-demo DEMO_COPIES=1000`. Elasticsearch tạm dừng để nhường RAM cho Spark rồi khởi động lại. Mỗi lần chạy có topic và checkpoint riêng. [DAG Airflow](infra/airflow/dags/configstream.py) kiểm tra bảng Iceberg trên MinIO bằng DuckDB, Trino và dbt rồi xuất metadata sang Elasticsearch. Chạy `make lakehouse-drill` để kiểm tra một cặp phiên bản sai hoặc `make monitor` để xem Prometheus và Grafana.

| Thí nghiệm đã chạy | Kết quả |
| --- | --- |
| [Thay executor trên K3s](workloads/results/milestone/rpki-k3s.json) | Bật `lose_executor` trong Airflow. Executor mới hoàn tất tác vụ bị ngắt, Trino trả đúng 14 ngày. |
| [Tải có producer](workloads/results/milestone/rpki-load.json) | `make rpki-load` đo ba lượt mỗi mức 200, 500 và 800 tin/giây. [Grafana](docs/rpki-paced.png) cho thấy ba đỉnh khi vượt giới hạn 500 offset mỗi giây. |
| [Khởi động lại Kafka và MinIO](workloads/results/milestone/rpki-restarts.json) | Thay từng pod khi cụm rảnh. UID của PVC và SHA-256 dữ liệu giữ nguyên. |
| [Pivot và cache trên 100 ASN](workloads/results/milestone/rpki-cohort.json) | `make rpki-cohort` kiểm tra 1.400 ô và 100 biên độ trên Spark local. |
| [Tải RPKI trên K3s](workloads/results/milestone/rpki-cluster.json) | Ba giới hạn 500, 1.000, 2.000 tin/lô cho cùng kết quả. [Grafana](docs/rpki-grafana.png) theo dõi lượng tin còn lại. |
| [Kế hoạch Spark local](workloads/results/milestone/rpki-plans.json) | Broadcast join và lọc phân vùng giảm số tệp đọc từ 14 xuống 7, trung vị từ 616 xuống 166 ms. |
| [HDFS và MinIO](workloads/results/milestone/rpki-replica.json) | Dừng một DataNode thử nghiệm, khôi phục đúng 14/14 tệp nguồn. Hai DataNode chạy chung một máy. |
| [DAG từ Kafka tới dashboard](frontend/public/research/lakehouse.json) | 5 tác vụ thành công trong 196 giây, 9 kiểm tra dbt đạt, gộp 2 file thành 1 và truy vấn lại phiên bản bảng cũ. |
| [Phục hồi trên một node K3s](workloads/results/milestone/recovery-3000.json) | 3.000 bản tin, 2 phiên bản, 1 thay đổi. Thử nghiệm này tăng số lần gửi trùng và kiểm tra lỗi ở driver. |
| [TerraDS](workloads/results/terrads/replay-validation.json) | 10.188 phiên bản, 3.683 thay đổi liền kề. [Trino](workloads/results/milestone/airflow-trino.json) kiểm tra 375 kho và 6.505 tệp. |
| [Lỗi thiếu bộ nhớ khi xử lý RIS](workloads/results/phase18-finalization/root-cause-analysis.json) | [Đọc lại lịch sử đã ghi](workloads/results/phase18-finalization/full-hour-validation.json) để khôi phục 4.725.156 sự kiện với heap 2 GiB. |

## Kiểm thử

```sh
make setup-full          # Cài thêm PySpark và các thư viện API
make check
make api-test
make spark-test          # Cần Java 21
```

Xem [hướng dẫn](docs/milestone-demo.md) để chạy Airflow và Trino. Repo chỉ lưu số liệu tổng hợp, metadata và mẫu thử. [Nhánh dev](https://github.com/kongwoang/ConfigStream/tree/dev) giữ hướng dẫn chuẩn bị nguồn dữ liệu, mã LaTeX và lịch sử thí nghiệm. Khi tra đường dẫn Python trong báo cáo, thêm `src/` trước tên package trên nhánh này.
