<h1 align="center">
  <img src="frontend/public/favicon.svg" width="34" alt="" />
  ConfigStream
</h1>

<p align="center">
  Theo dõi thay đổi cấu hình, phân biệt bản gửi lại với lần khôi phục và xem lịch sử theo ngày.
</p>

<p align="center">
  <a href="https://github.com/kongwoang/ConfigStream/actions/workflows/ci.yml?query=branch%3Afinal"><img src="https://github.com/kongwoang/ConfigStream/actions/workflows/ci.yml/badge.svg?branch=final" alt="CI trên final" /></a>
  <a href="pyproject.toml"><img src="https://img.shields.io/badge/Python-3.12-3776AB?logo=python&amp;logoColor=white" alt="Python 3.12" /></a>
  <a href="src/spark/"><img src="https://img.shields.io/badge/Apache_Spark-4.0-E25A1C?logo=apachespark&amp;logoColor=white" alt="Apache Spark 4.0" /></a>
  <a href="infra/k8s/"><img src="https://img.shields.io/badge/Kubernetes-K3s-326CE5?logo=kubernetes&amp;logoColor=white" alt="Kubernetes K3s" /></a>
  <a href="frontend/"><img src="https://img.shields.io/badge/Next.js-16-171717?logo=nextdotjs&amp;logoColor=white" alt="Next.js 16" /></a>
</p>

<p align="center">
  <a href="#chạy-nhanh">Chạy nhanh</a> ·
  <a href="#tech-stack">Tech stack</a> ·
  <a href="docs/rpki.png">Xem dashboard</a> ·
  <a href="docs/milestone-demo.md">Hướng dẫn demo</a>
</p>

[![Luồng RPKI từ Kafka đến ba tầng dữ liệu trên MinIO, qua Trino và dbt đến dashboard Next.js](docs/pipeline.png)](https://github.com/kongwoang/ConfigStream/blob/dev/docs/figures/configstream-rpki.drawio)

## Chạy nhanh

Cần Git, Make và Python 3 có `venv`, `pip`. Lần đầu chạy, `make setup` cài uv và tạo môi trường Python 3.12.

```sh
git clone --branch final --single-branch https://github.com/kongwoang/ConfigStream.git
cd ConfigStream
make setup
make processing-demo
```

Ví dụ chạy ngay trên máy. ConfigStream che mật khẩu, chuẩn hoá hai phiên bản của router và in phần thay đổi.

```diff
- logging enabled
+ logging disabled
- telnet disabled
+ telnet enabled
```

### Xem dashboard

Với Node.js 24, bạn có thể xem dữ liệu mẫu mà không cần dựng cụm.

```sh
(cd frontend && npm ci)
make demo-ui
```

Mở [Operations](http://127.0.0.1:13000/operations/) và chọn **Replay flow** để xem từng bước xử lý. Ở [RPKI States](http://127.0.0.1:13000/rpki/), chọn một ngày để xem số quyền định tuyến được thêm hoặc gỡ bỏ.

## Tech stack

| Thành phần | Công nghệ | Vai trò |
| --- | --- | --- |
| [Thu nhận](src/spark/streaming/kafka_source.py) | Kafka · Strimzi | Nhận bản tin và giữ offset để đọc lại |
| [Xử lý](src/spark/rpki_job.py) | PySpark · Structured Streaming | Ghi Bronze, loại gói trùng ở Silver và tổng hợp lịch sử ở Gold |
| [Lưu trữ](infra/lakehouse/rpki.py) | MinIO · Parquet · Iceberg | Lưu dữ liệu và truy vấn các phiên bản bảng |
| [Phân tích](infra/lakehouse/dbt/models/rpki_daily.sql) | Trino · dbt | Tính số quyền tăng giảm và kiểm tra kết quả trước khi công bố |
| [Tra cứu](src/api/) | Elasticsearch · FastAPI · Next.js | Tìm lịch sử router và xem các thay đổi trên dashboard |
| [Điều phối](infra/airflow/dags/rpki.py) | Airflow · Kubernetes (K3s) | Chạy Spark trước, khởi động Trino sau khi Spark hoàn tất |
| [Giám sát](docs/rpki-paced.png) | Prometheus · Grafana | Theo dõi hàng đợi khi Kafka nhận dữ liệu |

<details>
<summary><strong>Chạy pipeline RPKI trên K3s</strong></summary>

Dùng [cụm K3s đã chuẩn bị](infra/k8s/README.md). Dừng `make demo-ui` nếu đang chạy để giải phóng cổng 13000. Từ thư mục gốc, cài thêm các phụ thuộc và tải [14 tệp RPKI](data/README.md).

```sh
make setup-full
make lakehouse-setup
make rpki-data
(cd frontend && npm ci)
```

Mở ba terminal riêng, lần lượt chạy `make demo-live`, `make monitor` và `make airflow-ui`. Trong [Airflow](http://127.0.0.1:18080/), bật `rpki_history`, chọn **Trigger DAG** và đặt `limit=1000`.

Chạy `make rpki-layers` khi Trino đang xử lý để kiểm tra các tệp trên MinIO. Khi DAG hoàn tất, `make rpki-show` đối chiếu kết quả với dashboard. Xem [hướng dẫn chạy và thử lỗi](docs/milestone-demo.md) để theo dõi từng pod.

</details>

---

[Hướng dẫn dữ liệu](data/) · [Báo cáo](docs/ConfigStream.pdf) · [Thí nghiệm](workloads/results/milestone/) · [Nhánh phát triển](https://github.com/kongwoang/ConfigStream/tree/dev)

**IT4043E · Group 4** &nbsp; Pham Cong Hoang · Le Tien Hop · Mai Vu Hoang · Nguyen Duc Dung
