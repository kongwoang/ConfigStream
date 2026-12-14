# K3s trên máy demo

[Hướng dẫn chạy](../../docs/milestone-demo.md) · [Kết quả phục hồi](../../workloads/results/milestone/) · [Quy trình dựng cụm](https://github.com/kongwoang/ConfigStream/blob/dev/docs/kubernetes-deployment.md) · [Triển khai dashboard](https://github.com/kongwoang/ConfigStream/blob/dev/docs/phase20v-kubernetes-deployment.md)

Cụm dùng [cấu hình Lima ARM64](platform/lima.yaml) cho `configstream-k8s`, 3 CPU, 6 GiB RAM và đĩa 64 GiB. Demo cần image đã ghim trong [versions.json](versions.json), PVC, thông tin xác thực và kubeconfig riêng của cụm. Các tệp riêng tư nằm ngoài Git. Quy trình trên `dev` mô tả cả lần thử 7 GiB trước đây. Với `final`, dùng [bootstrap.py](platform/bootstrap.py) và các công cụ trong [platform/](platform/) cho cấu hình 6 GiB.

| Namespace | Thành phần |
| --- | --- |
| `cs-infra` | [Kafka qua Strimzi](overlays/local/kafka.yaml) và [MinIO](base/minio.yaml) |
| `cs-processing` | [Quyền của Spark và PVC](base/processing.yaml), [cấu hình stream](overlays/closure/configuration.yaml) và [pod Trino tạm](../trino/pod.yaml) |
| `cs-app` | [Elasticsearch và FastAPI](overlays/demo/), [dashboard](overlays/frontend/) |

Với RPKI, [Airflow trên host](../airflow/dags/rpki.py) chạy hai tác vụ. Tác vụ đầu nạp Kafka rồi submit Spark. Khi driver thành công và API sẵn sàng, tác vụ sau tạo một pod Trino với heap 768 MiB. Cần tải được image đã ghim trong manifest hoặc nạp sẵn image. Chừa dung lượng cho image mới ngoài ngưỡng trống 20 GiB của K3s. [Thử lỗi và đo tải](../../docs/milestone-demo.md#thử-lỗi-trên-cụm-và-chỉ-vào-log).

[platform/](platform/) chứa công cụ dựng VM, build image và triển khai dịch vụ. [scripts/](scripts/) chứa các bước chạy trên cụm đã sẵn sàng. Từ thư mục gốc, dùng `make rpki-demo` cho RPKI hoặc `make k8s-demo` cho router. Để xem tham số của một module, chạy `.venv/bin/python -m infra.k8s.scripts.rpki_demo --help`.

[RPKI](scripts/rpki_demo.py) và [router](scripts/router_demo.py) dùng chung bước đóng gói và submit.

1. [cluster.py](scripts/cluster.py) đóng gói các module được Git theo dõi dưới `src/` vào `source.zip`. Tên trong ZIP bắt đầu bằng tên package để executor import được. ConfigMap gắn mã này vào image đã chuẩn bị.
2. [submit.py](scripts/submit.py) chạy [application.py](application.py) ở hai chế độ `seed` và `stream` cho RPKI. Router chạy `seed` → `fail-stream` → `stream` → `batch`.
3. [router_demo.py](scripts/router_demo.py) kiểm tra số offset, số phiên bản, mã truy vấn, SHA-256 của manifest và trạng thái checkpoint trước và sau lỗi. [safety.py](scripts/safety.py) theo dõi ngân sách tài nguyên của lần chạy.

Khi bị ngắt, giữ nguyên PVC và checkpoint. Xem [hướng dẫn phục hồi](https://github.com/kongwoang/ConfigStream/blob/dev/docs/kubernetes-recovery.md). Phạm vi đã kiểm tra là khởi động lại tiến trình và pod trên một node. Mất node và chuyển đổi sang broker dự phòng chưa được kiểm thử.
