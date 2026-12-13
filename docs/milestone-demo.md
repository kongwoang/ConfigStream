# ConfigStream · Demo IT4043E nhóm 4

[Guideline của thầy](https://datalab.vn/teaching/it4043e-big-data-storage-and-processing) · [Báo cáo SoICT](ConfigStream.pdf) · [Mã nguồn LaTeX](https://github.com/kongwoang/ConfigStream/tree/dev/docs/final/report) · [Kết quả chạy](../workloads/results/milestone/)

**Câu hỏi mở đầu** — Router đổi `timeout=10` thành `timeout=20`. Kafka nhận v1, v2 rồi lại v1. Khi Spark gặp lỗi sau khi ghi MinIO, làm sao chứng minh hệ thống vẫn chỉ ghi nhận một thay đổi?

## Demo từ Kafka đến màn hình History

Trên máy đã chuẩn bị K3s, chạy `make lakehouse-setup` một lần sau khi cài môi trường Python. Dùng hai terminal từ thư mục gốc. Máy đã cài đủ phụ thuộc có thể chạy ngay hai lệnh sau.

```sh
# Terminal 1
make demo-live

# Terminal 2, sau khi thấy Static dashboard ready
make lakehouse-demo DEMO_COPIES=1000
```

Mở [Operations](http://127.0.0.1:13000/operations/). Sơ đồ cập nhật theo từng bước. Màu xanh dương chỉ bước đang chạy, xanh ngọc chỉ bước đã xong, cam đánh dấu lỗi driver có chủ đích. Màu đỏ báo lần chạy dừng ngoài dự kiến. Chọn một khối để xem dữ liệu và bằng chứng. **Replay flow** trình diễn lại kết quả theo từng bước, có thể tạm dừng để giải thích. Khi không có tệp kết quả tại máy, giao diện ghi rõ **Saved run** và dùng [bản ghi 3.000 bản tin](../frontend/public/research/lakehouse.json).

| Bước trong [DAG Airflow](../infra/airflow/dags/configstream.py) | Khi demo, mở phần này |
| --- | --- |
| `kafka_spark_recovery` | [Runner](../infra/k8s/scripts/demo.py) giữ toàn bộ thử lỗi trong một task để bảo đảm khôi phục Elasticsearch khi Spark dừng. Mỗi lần chạy có topic, checkpoint và mã thiết bị riêng. |
| `iceberg_and_duckdb` | [PyIceberg](../infra/lakehouse/tables.py) kiểm tra SHA-256 của manifest và file, chỉ lấy metadata. DuckDB đối chiếu offset. Bảng snapshot thêm cột `normalization_version` và gộp 2 file thành 1. |
| `trino_dbt_build` | [Trino](../infra/lakehouse/quality.py) truy vấn trực tiếp Iceberg trên MinIO, đọc lại snapshot đầu tiên và so sánh offset với DuckDB. [dbt](../infra/lakehouse/dbt/) kiểm tra khóa, quan hệ liền kề và tạo bảng Gold `asset_summary`. |
| `publish_elasticsearch` | [Publisher](../infra/lakehouse/pipeline.py) chỉ ghi metadata đã qua kiểm tra, dùng ID cố định để retry không tạo thêm bản ghi. |
| `verify_dashboard` | Khi thấy **Pipeline verified**, bấm **Open live history**. Đối chiếu ID thiết bị với mã lần chạy. Chuyển từ **Versions** sang **Adjacent diffs** để xem cặp v1 → v2. |

**Airflow UI.** Để trigger từ giao diện, khởi động `make demo-live`, sau đó chạy `make airflow-ui` trong terminal thứ hai. Mở [Airflow](http://127.0.0.1:18080/), đăng nhập với tài khoản local do Airflow tạo, bật DAG `configstream` và chọn Trigger DAG. Tham số `copies` nhận giá trị từ 1 đến 1.000. Chạy tuần tự trên một node, tránh kích hoạt đồng thời bằng dòng lệnh và giao diện. Mỗi task dùng tiến trình Python mới để tránh treo khi Airflow gọi `setproctitle` sau `fork` trên macOS.

**Sự cố thật trên máy.** Mở [Experiments](http://127.0.0.1:13000/experiments/) → **Negative findings**. Ở [lần chạy 358d5674ba](../frontend/public/research/guard.json), Spark đã ghi MinIO và đang khởi động lại. Ba mẫu swap-out cuối trên máy chủ đạt 21,80, 16,63 và 26,20 MiB/s. Cả ba đều vượt ngưỡng 16 MiB/s nên [bộ giám sát](../infra/k8s/scripts/safety.py) dừng job của lần chạy này. Elasticsearch được bật lại, API sẵn sàng và Airflow bỏ qua các bước xuất dữ liệu. Phân biệt lần dừng này với lỗi driver chủ đích màu cam. Chỉ số swap tính trên toàn máy, không thể quy nguyên nhân cho riêng Spark.

**Chạy lại cùng tải.** Nhóm tạm dừng Grafana, Prometheus và đợi Spark hoàn tất mới kiểm thử trình duyệt. Lần `b8b10a93b2` giữ nguyên ngưỡng, VM 3 vCPU và RAM 6 GiB, dùng topic và checkpoint mới. Trong 237 giây, Airflow hoàn thành 5 task, đối chiếu đủ 3.000 offset, hai phiên bản và một thay đổi. Trong chính lần chạy này Spark vẫn dừng có chủ đích và khôi phục từ checkpoint của nó. Khi demo, bấm **View code** ở từng ô hoặc **Open live history** để chỉ đúng thiết bị vừa xuất.

**Thử sai dữ liệu.** Sau khi DAG hoàn tất, chạy `make lakehouse-drill`. Trong một bản sao riêng, tác vụ đổi v1 → v2 thành v1 → v1. Số dòng giữ nguyên. Chỉ chấp nhận kết quả khi [kiểm tra liền kề](../infra/lakehouse/dbt/tests/adjacent_versions.sql) thất bại và dbt bỏ qua bảng tổng hợp. Bản đã xuất lên dashboard vẫn được giữ.

**Quan sát.** Có thể chạy thêm `make monitor` trên macOS ARM64, mở [Grafana](http://127.0.0.1:13001/d/configstream) và [Prometheus](http://127.0.0.1:19090/). Cài lần đầu tải khoảng 415 MiB. Các đồ thị lấy kết quả gần nhất từ `/metrics` mỗi 5 giây. Khi một bước chưa kết thúc, metric của bước đó có thể chưa xuất hiện. Dừng bằng Ctrl+C.

**Phạm vi.** Airflow chạy `dags test` cục bộ với năm task thật. XCom chỉ truyền mã lần chạy. K3s chạy Kafka, Spark, MinIO, Elasticsearch và API. PyIceberg, DuckDB, dbt, Trino và dashboard chạy trên máy chủ. Bảng Iceberg dùng catalog tạm, metadata và dữ liệu nằm trên MinIO. Thí nghiệm chỉ nạp tối đa 3.000 bản tin tổng hợp vào bộ nhớ cho bước phân tích. Thời gian DuckDB đo trên Arrow đã nạp, Trino đọc S3, Spark đọc Parquet trên cụm. Không dùng các số này để xếp hạng tốc độ.

## 1. Chạy riêng phần phục hồi trên K3s

Chạy từ thư mục gốc của nhánh `final`. Sau khi chuyển nhánh lần đầu, chạy `make setup-full` để cập nhật đường dẫn Python và `(cd frontend && npm ci)` để cài dashboard. Terminal thứ nhất giữ kết nối tới API của K3s.

```sh
make demo-live
```

Lệnh build dashboard, bật VM riêng `configstream-k8s` nếu đang tắt và chờ dịch vụ sẵn sàng. Khi thấy `Static dashboard ready`, mở [Operations](http://127.0.0.1:13000/operations/), bấm **Check API now**. Qua [Infrastructure History](http://127.0.0.1:13000/history/) tìm `k8s-owned-router` và mở v1, v2. Trở lại Operations. Bản ghi ở đầu trang hiển thị mã lần chạy và giờ UTC.

Terminal thứ hai chạy một trong hai mức tải. Mỗi bản sao có ba bản tin. Chạy tuần tự.

```sh
make k8s-demo DEMO_COPIES=1000
# Mức nhỏ hơn dùng make k8s-demo DEMO_COPIES=100
```

1. **Kafka** tạo topic riêng, gửi 3.000 bản tin của hai phiên bản. Dashboard kiểm tra tiến trình khoảng hai giây một lần.
2. **Spark driver** dừng có chủ đích sau khi ghi manifest. Trong kết quả `after_commit`, chỉ vào `driver_phase=Failed` và `checkpoint_ack=false`. Launcher có thể vẫn báo `Complete`.
3. **Restart** đọc lại checkpoint. So sánh `query_id` trước và sau, mở **Compare commit evidence** để xem SHA-256.
4. **Spark batch** đọc lại Parquet. Điều kiện đạt gồm 3.000 offset riêng, đúng hai phiên bản, một diff v1 → v2, một dòng đổi và `checkpoint_ack=true`. Chờ `Recovery verified`, kiểm tra API lần nữa.

Trong lúc Spark chạy, Elasticsearch tạm dừng để giữ ngân sách 6 GiB RAM. Dữ liệu trên PVC được giữ lại. Thẻ replay đọc kết quả thật của lần chạy từ `.cache/phase20-k8s-closure/demo-run.json`. Trang History đọc chỉ mục có sẵn sau khi dịch vụ phục hồi. Dữ liệu thử tải cách ly trong topic, prefix và checkpoint mới. Các Job, topic và bằng chứng vẫn được giữ sau demo.

Để chỉ cho thầy driver và executor riêng trên K3s, mở thêm terminal.

```sh
export KUBECONFIG="$PWD/.cache/phase20-k8s/kubeconfig"
.tools/k8s/kubectl get nodes
.tools/k8s/kubectl get pods -n cs-processing -l demo-run -L demo-run,demo-stage,spark-role
.tools/k8s/kubectl get pvc -A
```

Sau khi runner đã khôi phục dịch vụ, nhấn Ctrl+C ở terminal thứ nhất. Tắt riêng VM bằng lệnh dưới đây.

```sh
LIMA_HOME="$HOME/.configstream-k8s-lima" .tools/lima/bin/limactl stop configstream-k8s
```

Nếu máy chưa có cụm, xem [hướng dẫn triển khai](../infra/k8s/README.md). Demo này cần image được ghim trong `infra/k8s/versions.json`, PVC, credential và API đã cấu hình. `make demo-ui` chỉ chạy giao diện local, có thể xem kết quả đã lưu trên máy khi VM tắt. Nếu mất kết nối lúc khôi phục, kiểm tra `kubectl -n cs-app get sts,deploy,pods` trên đúng kubeconfig và [runbook phục hồi](https://github.com/kongwoang/ConfigStream/blob/dev/docs/kubernetes-recovery.md). Không xoá PVC hay sửa checkpoint để làm demo chạy lại.

## 2. Airflow, GraphFrames, MLlib và Trino

Chạy `make airflow-demo` khi Spark trên K3s đã kết thúc. Airflow chạy DAG bằng `dags test` trên máy, dùng hai tác vụ thật nối tiếp. Không cần tải lại mã Terraform. Có thể xem [kết quả đã lưu](../workloads/results/milestone/airflow-trino.json) khi trình bày.

- **spark_profiles** kiểm tra hai cạnh liên tiếp bằng GraphFrames. Có 2.218 bộ ba, thuộc 703 lịch sử, không có cạnh nối nhầm tệp. MLlib chuẩn hoá ba thuộc tính và chia 375 kho thành các nhóm 168, 62, 145. Nhóm 62 có trung bình 4,43 phiên bản/tệp, phù hợp để kiểm tra lịch sử sâu.
- **trino_check** dùng Hive connector đọc bản sao Parquet do Spark xuất. Mở [SQL](../infra/trino/profiles.sql), giải thích GROUP BY và COUNT DISTINCT. Ba giá trị cần thấy là 375 dòng, 375 ID kho riêng và 6.505 tệp. Kết quả mỗi lần nằm trong `.cache/airflow/results/<thời-gian-UTC>/`. Trino dừng sau kiểm tra.

Trên máy này các phụ thuộc đã được cài trong project. Để chuẩn bị môi trường mới, dùng Python 3.12, Java 21 cho Spark và Node.js 24. Máy ngoài macOS ARM64 cần đặt thêm `TRINO_JAVA_HOME` trỏ đến Java 25. Lần cài đầu tải Trino khoảng 812 MiB.

```sh
make setup-full
(cd frontend && npm ci)
make airflow-setup
make terrads-analytics-test
make airflow-demo
```

## 3. Mở code theo câu hỏi

| Thầy hỏi | Chỉ vào đâu và giải thích gì |
| --- | --- |
| Submit lên cluster như thế nào? | [submit.py](../infra/k8s/scripts/submit.py) dùng `spark_command` tạo lệnh `spark-submit`, master `k8s://`, deploy mode `cluster`, `--py-files` chuyển code đến executor. [demo_cluster.py](../infra/k8s/scripts/demo_cluster.py) gói các tệp Python Git đang theo dõi, đọc nội dung tại working tree. |
| Biến đổi dữ liệu ra sao? | [stream](../infra/k8s/application.py) → [identity](../src/spark/streaming/identity.py) → [stateful_records](../src/spark/streaming/stateful.py) → [accept_snapshot](../src/processing/state.py) → [compare_snapshots](../src/processing/diff.py). Nếu v1, v3, v2 đến khi state còn đủ, sinh 1→2 và 2→3. |
| Vì sao chạy lại không tăng số diff? | [publish_batch](../src/spark/streaming/outputs.py) → [write_lake_batch](../src/spark/streaming/sinks/lake.py) → [interrupt_once](../infra/k8s/application.py). Kiểm tra manifest v2, hàm `exceptAll` cả hai chiều và [điều kiện PASS](../infra/k8s/scripts/demo.py). |
| Batch và NoSQL ở đâu? | [all_jobs](../src/analytics/jobs.py) tính tám nhóm kết quả, baseline chỉ dùng cửa sổ quá khứ. [Elasticsearch](../src/search/sink.py) lưu metadata có thể dựng lại, [FastAPI](../src/api/service.py) phục vụ tra cứu. |
| Có dùng đủ sáu nhóm Spark? | [Ví dụ Spark](../src/spark/competency/examples.py) và [physical plans](../workloads/results/milestone/spark-competency.json) cho window, pivot, UDAF, UDF, join, pruning, bucketing, cache và output modes. [TerraDS](../src/analytics/terrads.py) cho graph và ML. [DAG](../infra/airflow/dags/terrads.py) gọi [Trino](../infra/trino/check.py). |
| Có lỗi thật với dữ liệu lớn? | [Bằng chứng OOM](../workloads/results/phase18-finalization/root-cause-analysis.json) → [bounded_projection](../src/spark/ris.py) và `DISK_ONLY` → [kết quả](../workloads/results/phase18-finalization/full-hour-validation.json). 151 batch đã commit, thiếu 33.554.416 byte cấp phát cho aggregation. Khôi phục 4.725.156 sự kiện trong 337,038 giây, giữ heap 2 GiB, không phát lại nguồn. |

**Giới hạn cần nói rõ** — MinIO qua S3A cung cấp kho chung cho các pod. Một node không chứng minh chịu mất node. Hai mức tải chỉ tăng số bản tin trùng. Cam kết replay áp dụng cho lake trong phạm vi checkpoint đã thử. Không có giao dịch nguyên tử giữa MinIO, Elasticsearch và Kafka. Các thử nghiệm dữ liệu thật có biên bản riêng, không phải lần chạy trực tiếp trên lớp.
