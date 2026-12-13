# K3s trên máy demo

[Hướng dẫn chạy](../../docs/milestone-demo.md) · [Kết quả phục hồi](../../workloads/results/milestone/) · [Quy trình dựng cụm](https://github.com/kongwoang/ConfigStream/blob/dev/docs/kubernetes-deployment.md) · [Triển khai dashboard](https://github.com/kongwoang/ConfigStream/blob/dev/docs/phase20v-kubernetes-deployment.md)

Cụm dùng VM Lima ARM64 `configstream-k8s`, 3 CPU, 6 GiB RAM. Demo cần image đã ghim trong [versions.json](versions.json), PVC, thông tin xác thực và kubeconfig riêng của cụm. Các tệp riêng tư nằm ngoài Git. Để dựng lại môi trường từ đầu, xem quy trình của nhánh `dev` và dùng đúng phiên bản image đã ghi nhận.

| Namespace | Thành phần |
| --- | --- |
| `cs-infra` | [Kafka qua Strimzi](overlays/local/kafka.yaml) và [MinIO](base/minio.yaml) |
| `cs-processing` | [Quyền của Spark và PVC](base/processing.yaml), [cấu hình stream](overlays/closure/configuration.yaml) |
| `cs-app` | [Elasticsearch và FastAPI](overlays/demo/), [dashboard](overlays/frontend/) |

1. [demo_cluster.py](scripts/demo_cluster.py) đóng gói các module được Git theo dõi dưới `src/` vào `source.zip`. Tên trong ZIP bắt đầu bằng tên package để executor import được. ConfigMap gắn mã này vào image đã chuẩn bị.
2. [submit.py](scripts/submit.py) chạy [application.py](application.py) lần lượt ở các chế độ `seed`, `fail-stream`, `stream`, `batch`.
3. [demo.py](scripts/demo.py) kiểm tra số offset, số phiên bản, mã truy vấn, SHA-256 của manifest và trạng thái checkpoint trước và sau lỗi. [safety.py](scripts/safety.py) theo dõi ngân sách tài nguyên của lần chạy.

Khi bị ngắt, giữ nguyên PVC và checkpoint. Xem [hướng dẫn phục hồi](https://github.com/kongwoang/ConfigStream/blob/dev/docs/kubernetes-recovery.md). Phạm vi đã kiểm tra là khởi động lại tiến trình và pod trên một node. Mất node và chuyển đổi sang broker dự phòng chưa được kiểm thử.
