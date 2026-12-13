# ConfigStream · Demo IT4043E nhóm 4

[Guideline của thầy](https://datalab.vn/teaching/it4043e-big-data-storage-and-processing) · [Báo cáo SoICT](ConfigStream.pdf) · [Mã nguồn LaTeX](https://github.com/kongwoang/ConfigStream/tree/dev/docs/final/report) · [Kết quả chạy](../workloads/results/milestone/)

**Câu hỏi mở đầu** — Router đổi `timeout=10` thành `timeout=20`. Kafka nhận v1, v2 rồi lại v1. Khi Spark gặp lỗi sau khi ghi MinIO, làm sao chứng minh hệ thống vẫn chỉ ghi nhận một thay đổi?

## 1. Demo trực tiếp trên máy đã chuẩn bị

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

1. **Kafka** tạo topic riêng, gửi 3.000 bản tin của hai phiên bản. Dashboard cập nhật mỗi 5 giây.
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
