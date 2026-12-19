# ConfigStream · Demo IT4043E nhóm 4

[Guideline của thầy](https://datalab.vn/teaching/it4043e-big-data-storage-and-processing) · [Tải báo cáo PDF](https://github.com/kongwoang/ConfigStream/raw/refs/heads/final/docs/ConfigStream.pdf?download=1) · [Sơ đồ Draw.io](figures/configstream.drawio) · [Nguồn LaTeX trên nhánh dev](https://github.com/kongwoang/ConfigStream/tree/dev/docs/final/report) · [Kết quả chạy](../workloads/results/milestone/)

[Ôn bảo vệ theo câu hỏi](defense-guide.md) · Giải thích từng dòng Spark, kiểm tra kết quả sau lỗi và đối chiếu sáu nhóm kỹ năng với guideline.

**Câu hỏi mở đầu** — Router đổi `timeout=10` thành `timeout=20`. Kafka nhận v1, v2 rồi lại v1. Khi Spark gặp lỗi sau khi ghi MinIO, làm sao chứng minh hệ thống vẫn chỉ ghi nhận một thay đổi?

**Cách kiểm tra.** Bảng 1.2 so sánh hai lịch sử cùng có giá trị 10, 20, 10. Nếu lần cuối là bản gửi lại của v1, giá trị mới nhất vẫn là 20. Nếu đó là phiên bản v3, giá trị đã quay về 10. Bảng 3.1 và Phụ lục A.4 kiểm tra 15 thứ tự nhận tin trong bộ nhớ. Thử nghiệm khởi động lại Spark ở mục 3.6 dùng riêng trường hợp gửi lại v1.

**Vì sao chọn bốn nguồn?** Ở slide 3, mở [khảo sát 23 ứng viên](https://github.com/kongwoang/ConfigStream/blob/dev/docs/phase13-dataset-survey.md) hoặc Phụ lục A.3 trong báo cáo. Trong [mẫu Terraform](https://github.com/kongwoang/ConfigStream/blob/dev/docs/phase12-acceptance.md), 53 tệp có 59 lần trở về nội dung cũ, nhưng 5.040 trong 6.505 tệp chỉ có một phiên bản. Nhóm dùng RPKI để kiểm tra khả năng dựng lại tập quyền từng ngày, RIS để đo tốc độ sự kiện ở nguồn và DNS để xem khi nào thiếu dữ liệu khiến kết luận thiếu căn cứ. Hình 1.1 dùng thời gian gốc của RIS. Slide 8 đo số tin đang chờ khi producer vẫn gửi tin.

## Hai luồng trong báo cáo

[Hình 2.1](images/pipeline.png) cho thấy hai đường đưa dữ liệu lên dashboard. [Hình 2.2](images/router-recovery.png) chỉ thời điểm driver dừng sau khi ghi manifest. [Hình 2.3](images/rpki-sequence.png) mô tả hai tác vụ RPKI và mã lần chạy đi qua XCom. [Hình 2.4](images/table-lineage.png) cho biết mỗi mô hình dbt đọc bảng nào.

Trong [Pipeline & Operations](http://127.0.0.1:13000/operations/), chọn **Use report run** để giữ đúng lần chạy trong Chương 2. Chọn **Replay flow** để xem từng bước, **Pause** để dừng và **View code** để mở hàm tương ứng. Phát lại trên trình duyệt không gửi job lên K3s. **Use latest run** trở về dữ liệu trên máy. Sau `make up`, **Run pipeline** gửi một DAG thật tới scheduler. Giao diện đọc trạng thái Airflow khoảng 1,2 giây một lần. Chọn một khối để xem chi tiết, bấm **Follow flow** để theo bước đang chạy. Liên kết **Airflow** mở đúng lượt vừa gửi.

Mở **Run details** để chỉ task Airflow, XCom và hàm của bước đang chọn. Trong **RPKI States**, bấm vào cột ngày để xem số quyền thay đổi. **Daily records** mở bảng đối chiếu. Menu **More analysis** chứa RIS, DNS và Experiments.

| Mở bản ghi | Đối chiếu trên màn hình |
| --- | --- |
| [RPKI pipeline](http://127.0.0.1:13000/operations/?flow=rpki&run=report) · `74bfee5a4c` | Bước 01–05 thuộc `kafka_spark_k3s`. Bước 06–08 thuộc `iceberg_trino_dbt`. Chọn Gold để xem phép OR, rồi mở RPKI States để đối chiếu 14 ngày. |
| [Router recovery](http://127.0.0.1:13000/operations/?flow=router&run=report) · `982af2e972` | Bước 01–04 kiểm chứng việc khôi phục. Bước 05–08 kiểm tra bảng, chạy dbt, lập chỉ mục và đọc lại. Bản ghi báo cáo không truy vấn thiết bị trên cụm hiện tại. |

## Demo chính với dữ liệu RPKI thật

**Trình bày trong 5 phút.** Mở bằng ví dụ router, phân biệt nhận lại v1 với tạo mới v3. Chuyển sang quyền định tuyến và đặt câu hỏi nếu cùng quyền xuất hiện ở hai ngày, có được xoá một bản không. Trên slide 6 chỉ ra khoá của gói Kafka khác với khoá của quyền định tuyến. Slide 7 mở Airflow. Slide 8 giải thích vì sao hàng đợi tăng ở mức 800 tin/giây. Chốt bằng lỗi RIS, cách đọc lại 604 tệp với cùng heap 2 GiB và cơ chế khôi phục router.

### Trình diễn trực tiếp trong khoảng 4 phút

Trên máy Mac đã chuẩn bị, chạy `make up` từ thư mục gốc. Dashboard tự mở khi các dịch vụ sẵn sàng. Dùng `make status` để kiểm tra và `make down` để tắt sau khi demo xong. Đăng nhập [Airflow](http://127.0.0.1:18080/), bật hai DAG `rpki_history` và `configstream`, kiểm tra `curl -fsS http://127.0.0.1:13000/readyz` rồi chạy `make rpki-show` để xác nhận có sẵn một lượt dự phòng. Dùng lại terminal để theo dõi pod.

```sh
KUBECONFIG="$PWD/.cache/phase20-k8s/kubeconfig" .tools/k8s/kubectl get pods -n cs-processing --field-selector='status.phase!=Succeeded,status.phase!=Failed' -w
```

| Mốc gần đúng | Thao tác và điều cần chỉ ra |
| --- | --- |
| 0–30 giây | Mở [RPKI pipeline](http://127.0.0.1:13000/operations/?flow=rpki), chọn **1000 offsets / batch**, bật **Replace executor** và bấm **Run pipeline** một lần. Tránh bấm thêm Trigger DAG bên Airflow. |
| 30–90 giây | Mở [Grafana](http://127.0.0.1:13001/d/configstream/configstream?from=now-5m&to=now&refresh=5s) ở biểu đồ RPKI. Đối chiếu hàng đợi với **Kafka backlog** và số offset ở Bronze trên sơ đồ. Pod `exec-1` biến mất, `exec-2` nhận lại tác vụ ở lô Bronze thứ hai, driver giữ nguyên. Runner tự xoá đúng pod, không cần thao tác thêm. |
| 90–150 giây | Đợi Gold có số quyền. Mở **Run details** để đọc mã lần chạy. Khi `rpki-trino-…` xuất hiện, mở XCom của `kafka_spark_k3s` và chạy `make rpki-layers` ở terminal khác. Đọc đúng mã XCom, prefix MinIO và số dòng ba tầng. Mart lúc này vẫn là bản cũ. |
| 150–240 giây | Trong log task SQL tìm `Trino on K3s` và `Verified 14 RPKI`. Khi DAG thành công, bấm **Open RPKI States** và so mã truy vấn với `make rpki-show`. Chọn ngày 14. |
| Sau demo | Mở bốn phần code bên dưới. Nếu còn thời gian và cụm rảnh, chạy `make rpki-restart-kafka` rồi `make rpki-show`. Giữ lại PVC. |

**Khi có lỗi.** History có thể tạm mất kết nối trong lúc Spark dùng RAM của Elasticsearch. Đợi API sẵn sàng rồi kiểm tra Airflow. Nếu DAG đỏ, xem log của task đầu tiên bị lỗi. Dừng phần live và chuyển sang video hoặc lượt thành công bên dưới. Không lấy hàng đợi bằng 0 làm bằng chứng SQL đã thành công.

### Demo Airflow trong 60 giây

> Nhóm em dùng Airflow để điều phối hai công việc. Đầu tiên, Spark trên K3s ghi các gói Kafka vào Bronze, loại gói gửi lại rồi tách thành từng dòng ở Silver và tổng hợp lịch sử ở Gold. Khi Spark thành công, Airflow chuyển mã lần chạy cho tác vụ thứ hai để Trino và dbt kiểm tra dữ liệu trước khi cập nhật dashboard.

Lượt dự phòng dưới đây dùng cùng tham số với Hình 3.3. Hình trong báo cáo ghi lượt `74bfee5a4c`. [Nhật ký diễn tập](../workloads/results/milestone/rpki-rehearsals.json) giữ cả lần MinIO từ chối kết nối trước khi gửi Kafka. Airflow chặn SQL. Runner hiện thử lại bước kết nối ban đầu sau 2, 4 và 8 giây.

1. **Graph (10 giây).** Trên slide 7 bấm [Open Airflow graph](http://127.0.0.1:18080/dags/rpki_history/grid?dag_run_id=defense-20261214-04&tab=graph). Chỉ hai ô xanh và dòng `replay >> publish` trong [DAG](../infra/airflow/dags/rpki.py). Hai task chạy lần lượt trong 116,38 và 92,10 giây. [Cả lượt qua scheduler](../workloads/results/milestone/rpki-rehearsals.json) mất 213,90 giây, gồm thời gian điều phối, thay một executor và chạy Trino trên K3s.
2. **XCom (10 giây).** Mở [XCom của kafka_spark_k3s](http://127.0.0.1:18080/dags/rpki_history/grid?dag_run_id=defense-20261214-04&task_id=kafka_spark_k3s&tab=xcom). Giá trị `08aa822690` trỏ đến thư mục `closure-demo-08aa822690/` trên MinIO. Chỉ mã này đi qua XCom. Dữ liệu nằm trong các tệp Parquet.
3. **MinIO (20 giây).** Chạy `RPKI_RUN=defense-20261214-04 make rpki-show`. Lệnh [đọc metadata Parquet](../infra/airflow/show_rpki.py) của 6 tệp Bronze, 2 tệp Silver và 12 tệp Gold. Giải thích vì sao sau khi loại trùng số dòng vẫn tăng. Bronze đếm 5.085 **lượt gửi**, gồm 14 lượt gửi lại. Mỗi gói chứa tới 1.000 dòng. Từ 5.071 gói riêng biệt, Silver có 5.062.923 **quan sát theo ngày**. Gold gom thành 367.204 **quyền định tuyến**.
4. **Công bố (20 giây).** Mở [log của iceberg_trino_dbt](http://127.0.0.1:18080/dags/rpki_history/grid?dag_run_id=defense-20261214-04&task_id=iceberg_trino_dbt&tab=logs) và tìm `Trino on K3s: pod/rpki-trino-5ndfh` cùng `Verified 14 RPKI daily balances`. So mã truy vấn Trino `20261214_143800_00015_uduif` ở terminal với góc dưới [RPKI States](http://127.0.0.1:13000/rpki/). Chọn ngày 14 để thấy 256 − 453 = −197.

**Vì sao task SQL mất 92,06 giây ở Hình 3.3?** Lượt cũ chạy Trino trên host mất 12,25 giây. Trên K3s, thời gian còn gồm tạo pod, chờ sẵn sàng, mở tunnel, kiểm tra và dọn pod. Trino báo khởi động xong sau 7,74 giây tính từ đầu task. Không thể quy hết chênh lệch cho khởi động.

**Nếu Silver lỗi thì sao?** Cả ba tầng dùng chung một ứng dụng Spark để tận dụng lại driver và executor trên một node. Nếu Spark gặp hai gói cùng khoá nhưng khác nội dung, task đầu thất bại và Airflow chặn task sau. Chạy lại task đầu tạo vùng dữ liệu mới. Riêng task SQL được thử lại một lần sau 10 giây trên cùng bộ tệp. Dashboard giữ bản đã kiểm tra gần nhất.

Các liên kết trên trỏ tới lần chạy đã lưu trên máy demo. Nếu giao diện đang tắt, khởi động `make airflow-ui` và đăng nhập trước khi trình chiếu. Cần K3s và MinIO để đọc tệp. Trên máy khác, dùng `make rpki-show` để lấy liên kết của lần thành công gần nhất sau khi đã chạy DAG. Nếu terminal báo **Historical run**, dashboard đang dùng bản khác hoặc thiếu tệp xuất. Khi không có cụm, dùng ảnh tại mục 3.7 và 3.8 của báo cáo.

### Chạy lại RPKI trên K3s

**Chuẩn bị một lần.** Trên [máy đã cài K3s](../infra/k8s/README.md), chạy `make setup-full`, `make lakehouse-setup`, `(cd frontend && npm ci)` và `make rpki-data`. Xem [nguồn và mẫu](../data/README.md). Mỗi lần chạy tạo một topic, checkpoint và vùng MinIO riêng. Giữ đủ dung lượng cho các lần chạy tiếp theo. Tạm dừng Elasticsearch trong giai đoạn Spark làm History mất kết nối. Runner khởi động lại Elasticsearch với volume cũ và đợi API sẵn sàng.

Nếu cần chạy riêng ngoài scheduler, `make rpki-demo RPKI_LIMIT=1000` gọi `airflow dags test`. Chỉ dùng một cách chạy tại một thời điểm. Trên SQLite, nhịp báo trạng thái của scheduler có thể trễ trong task dài. Kiểm tra log và pod trước khi kết luận job treo.

![RPKI từ Kafka đến bảng theo ngày](images/rpki.png)

**Đọc code theo đúng thứ tự chạy.** [DAG](../infra/airflow/dags/rpki.py) khai báo hai task và lấy mã lần chạy qua `ti.xcom_pull`. [Runner](../infra/k8s/scripts/rpki_demo.py) kiểm tra đúng VM và SHA-256 của nguồn. [submit.py](../infra/k8s/scripts/submit.py) gọi `spark-submit --deploy-mode cluster` và truyền `source.zip`. K3s chạy Kafka qua Strimzi, Spark, MinIO và [pod Trino](../infra/trino/pod.yaml). Sau Spark, [cluster.py](../infra/trino/cluster.py) mở cổng loopback đến pod rồi dọn pod sau khi kiểm tra. Airflow, PyIceberg, dbt CLI và gateway ở máy chủ. Mỗi lượt có catalog tạm, dữ liệu Iceberg ở MinIO.

| Mở file và hàm | Dữ liệu đi qua bước này |
| --- | --- |
| [rpki_job.py · seed, run, write_bronze](../src/spark/rpki_job.py) và [read_snapshots](../src/spark/streaming/kafka_source.py) | 14 tệp → 5.071 gói khác nhau, tối đa 1.000 dòng/gói. Gửi lại gói đầu mỗi ngày. Bronze lưu 5.085 offset, khoá và nội dung gói. |
| [canonical](../src/spark/rpki_job.py) | Kiểm tra SHA-256 theo khoá ngày và số gói, dừng nếu xung đột. Broadcast offset đầu, tách và ép kiểu từng dòng. Silver giữ 5.062.923 quan sát. |
| [membership](../src/spark/rpki_job.py) | Gom theo ASN, prefix và max length. Phép OR tạo lịch sử 14 bit cho 367.204 quyền. Mẫu 101 cho thấy một quyền mất rồi xuất hiện lại. |
| [iceberg và build](../infra/lakehouse/rpki.py) → [rpki_daily.sql](../infra/lakehouse/dbt/models/rpki_daily.sql) | Đăng ký 3 lớp Parquet vào Iceberg. Trino chạy SQL dbt với `lag` để tạo bảng 14 ngày. 7.096 lượt thêm và 4.920 lượt mất qua 13 lần chuyển ngày. |
| [rollback](../infra/lakehouse/rpki.py) → [dashboard](../frontend/components/dashboard/rpki-mart.tsx) | Kiểm tra 5 test dbt và đối chiếu SQLite. Thêm một dòng vào bản sao, đọc phiên bản cũ rồi rollback từ 15 về đúng 14 dòng. Chỉ công bố JSON từ câu truy vấn đã kiểm tra. |

### Gợi ý chia phần trả lời

| Thành viên | Mở code và trả lời |
| --- | --- |
| Pham Cong Hoang | `seed` → `read_snapshots` → `run`. Tại sao 5.085 lượt gửi có 5.071 gói riêng biệt? |
| Le Tien Hop | `canonical` → `membership`. Vì sao loại 14 gói mà Silver lại có hơn 5 triệu dòng? |
| Mai Vu Hoang | `spark_command` → `interrupt_executor` → `fault_window`. Phân biệt thay executor với khôi phục driver từ checkpoint. |
| Nguyen Duc Dung | `replay >> publish` → `cluster.run` → `rpki_daily.sql`. Chỉ XCom, truy vấn Trino, năm kiểm thử và cách đối chiếu dashboard. |

**Phạm vi exactly-once.** Bài thử router cam kết một lần ở lake nhờ manifest và checkpoint. Chưa có cam kết tương tự cho Elasticsearch hoặc cảnh báo. Bài RPKI kiểm tra đủ offset trong một lần replay. Chạy lại DAG dùng vùng dữ liệu mới.

### Thử lỗi trên cụm và chỉ vào log

**Trong lúc chạy RPKI**, tuỳ chọn **Replace executor** gửi `lose_executor=true` cho Airflow. Chọn `limit=1000` trước khi chạy. [Runner](../infra/k8s/scripts/rpki_demo.py) chỉ xóa executor của lượt mới khi thấy `RPKI_BRONZE_ATTEMPT 0` ở lô thứ hai. [fault_window](../src/spark/rpki_job.py) tạo khoảng chờ tối đa 15 giây ở lần thực thi đầu tiên. Không cần xóa thêm pod bằng tay.

| Quan sát | Bằng chứng của lượt `74bfee5a4c` |
| --- | --- |
| Theo dõi pod trong terminal | Executor 1 bị xóa lúc 13:55:20 UTC. Executor 2 chạy lại task 0.1 từ 13:55:23 đến 13:55:28. Driver giữ nguyên. |
| Mở [log đã lưu](../workloads/results/milestone/rpki-k3s.json) và chạy `RPKI_RUN=k3s-executor-20261214c make rpki-show` | Spark xác nhận đủ offset 0–5.084. Trino trả đúng 14 ngày. Hai cột đỏ ở Hình 3.3 là hai lần cũ bị treo khi tắt Py4J. Airflow chặn xuất mart cả hai lần. |
| Mở [rollback](../infra/lakehouse/rpki.py) | Trino chèn trùng ngày 1 ở bảng phụ. `FOR VERSION AS OF` đọc lại 14 hàng. `rollback_to_snapshot` phục hồi bản hiện hành. Pod SQL chỉ tồn tại trong task thứ hai. |

**Khi cụm rảnh**, chạy tuần tự các lệnh dưới đây trên VM demo có dữ liệu của lần Airflow thành công mới nhất. Mỗi lệnh restart làm gián đoạn một dịch vụ và giữ nguyên PVC. [Script](../infra/k8s/scripts/rpki_restart.py) kiểm tra cụm, controller, volume và tác vụ đang chạy trước khi xóa. Không chạy DAG khác trong lúc thử.

```sh
make rpki-restart-kafka
make rpki-restart-minio
make rpki-show
```

[Đối chiếu trước và sau](../workloads/results/milestone/rpki-restarts.json) cho thấy Kafka sẵn sàng sau 22,79 giây với cùng hash của 5.085 tin, MinIO sau 2,66 giây với đủ 14 hash nguồn. Cả hai pod có UID mới, PVC giữ nguyên UID. Đây là khôi phục trên cùng node. Khi không còn topic cũ, cần chạy lại DAG trước.

### Đo hàng đợi khi producer đang gửi

Sau khi cụm rảnh, mở `make monitor` và chạy `make rpki-load`. [Producer](../src/spark/rpki_load.py) lặp 100 gói thật của ngày đầu trên topic riêng. Mỗi lượt kéo dài 10 giây. Spark dùng một executor, một partition Kafka, tối đa 500 offset mỗi trigger một giây. Chờ hàng đợi về 0 giữa các lượt. Bài thử dừng ở Bronze, dashboard tiếp tục hiển thị mart đã xác minh.

![Ba đỉnh tải ở mức 800 tin mỗi giây trên Grafana](images/rpki-paced.png)

| Tin/giây | Tin còn chờ sau 10 giây, ba lượt | Trung vị thời gian xử lý hết |
| ---: | --- | ---: |
| 200 | 303, 176, 152 | 1,01 giây |
| 500 | 570, 413, 396 | 1,01 giây |
| 800 | 3.000, 3.365, 3.414 | 6,86 giây |

[Chín lượt đo](../workloads/results/milestone/rpki-load.json) dùng chung ứng dụng Spark đã khởi động. Mỗi giây nhóm lấy số tin Kafka đã xác nhận trừ offset kết thúc của lô Spark hoàn tất gần nhất. Số này bao gồm cả tin đang xử lý. Giới hạn 500 khiến hàng đợi tăng rõ ở mức 800. Chưa đo công suất cực đại của máy. Bronze lưu đúng 45.010 offset, gồm 10 tin khởi động.

**Cùng 800 tin/giây, thay giới hạn và số executor.** Chạy lần lượt trên cùng VM khi DAG đã dừng. Mỗi lệnh gửi ba đợt 10 giây, đợi hết hàng đợi giữa các đợt và kiểm tra 24.010 offset, kể cả 10 tin khởi động.

```sh
make rpki-scale RPKI_EXECUTORS=1
make rpki-scale RPKI_EXECUTORS=2
make rpki-scale RPKI_EXECUTORS=1 RPKI_CAP=500
```

| Executor × 1 core | Giới hạn/lô | Tốc độ gửi thực tế (tin/s) | Tin chờ sau 10 s | Đọc nốt (s) |
| ---: | ---: | ---: | ---: | ---: |
| 1 | 500 | 798,95 | 3.500 | 6,88 |
| 1 | 2.000 | 799,23 | 898 | 1,42 |
| 2 | 2.000 | 799,56 | 889 | 1,65 |

Các ô là trung vị của ba lượt. [Log từng executor](../workloads/results/milestone/rpki-scale.json) ghi nhận cả hai pod đều ghi Bronze. Cả ba cấu hình đặt `minPartitions=2` để tách khoảng offset của một partition Kafka. Heap vẫn là 512 MiB cho mỗi tiến trình. Phần bộ nhớ ngoài heap dành cho driver và mỗi executor lần lượt là 320 và 256 MiB. So sánh trong bảng này để tách ảnh hưởng của giới hạn và số executor. Đây là tải ngắn vào Bronze, chưa xác định công suất liên tục của toàn hệ thống.

**So sánh với bài nạp sẵn.** [Ba mức giới hạn](../workloads/results/milestone/rpki-cluster.json) 500, 1.000 và 2.000 từng mất 12,352 / 10,237 / 8,000 giây tính riêng các trigger. Các lượt đó chạy Trino trên host. Mức 500 chạy thủ công, hai mức sau dùng `airflow dags test` (128,34 và 117,66 giây). Lượt scheduler cũ ở mức 1.000 mất 120,17 giây. [Ảnh cũ lấy mẫu 5 giây](images/rpki-grafana.png) bỏ qua nhiều lô. Prometheus hiện lấy mẫu mỗi giây.

**Nếu thầy hỏi sao không dùng script Arrow.** Arrow ghi nhanh hơn ở mẫu 360.226 dòng đã chuẩn bị sẵn. Với pipeline này, nhóm cần đọc lại Kafka, khôi phục theo checkpoint và bỏ qua 7 trong 14 tệp khi truy vấn một tuần. Xem mục 1.7, 3.11, 3.4 và 3.15.

**Pivot, UDAF và cache.** `make rpki-cohort` chạy [Spark local](../src/spark/competency/rpki_cohort.py) trên 5.062.923 quan sát. Hai bảng cùng chia 8 bucket theo ASN. [Kế hoạch và kết quả](../workloads/results/milestone/rpki-cohort.json) kiểm tra 100 ASN × 14 ngày và 100 biên độ lớn nhất trừ nhỏ nhất. Cả tập chỉ thuộc RIPE NCC nên dùng ASN để so sánh.

**Chạy riêng khi cần giải thích sâu.** `make rpki-plans` so sánh [kế hoạch thực thi](../workloads/results/milestone/rpki-plans.json) trên Spark local. `make rpki-restore` dùng nguồn từ lần RPKI thành công gần nhất, mã hoá bản sao rồi dừng một trong hai DataNode thử nghiệm của HDFS. [14/14 tệp khôi phục](../workloads/results/milestone/rpki-replica.json) khớp SHA-256. Cụm này và khoá chỉ tồn tại trong bài thử trên một máy. Các bản khôi phục nằm ở prefix MinIO mới.

**Chuyển sang thử lỗi router.** Chờ RPKI hoàn tất rồi dùng DAG bên dưới. Nếu thiếu thời gian, mở **Replay flow** để phát lại bằng chứng đã ghi. Phân biệt việc chạy lại cả luồng RPKI trong vùng mới với việc khôi phục router từ chính checkpoint cũ.

## Demo từ Kafka đến màn hình History

Trên máy đã chuẩn bị K3s, chạy `make lakehouse-setup` một lần sau khi cài môi trường Python. Chạy `make up` để mở dashboard. Nếu đang demo RPKI, chờ DAG hoàn tất rồi chuyển sang Router recovery trong cùng cửa sổ.

Bật DAG `configstream`. Mở [Router recovery](http://127.0.0.1:13000/operations/?flow=router), chọn số lượt gửi và bấm **Run pipeline**. Chọn 300 để chạy thử hoặc 3.000 để dùng cùng tải với báo cáo. Sơ đồ cập nhật theo từng bước. Màu xanh dương chỉ bước đang chạy, xanh ngọc chỉ bước đã xong, cam đánh dấu lỗi driver có chủ đích. Màu đỏ báo lần chạy dừng ngoài dự kiến. Chọn một khối để xem dữ liệu và bằng chứng. **Replay flow** trình diễn lại kết quả theo từng bước, có thể tạm dừng để giải thích. Khi không có tệp kết quả tại máy, giao diện ghi rõ **Report run** và dùng [bản ghi 3.000 bản tin](../frontend/public/research/lakehouse.json).

| Bước trong [DAG Airflow](../infra/airflow/dags/configstream.py) | Khi demo, mở phần này |
| --- | --- |
| `kafka_spark_recovery` | [Runner](../infra/k8s/scripts/router_demo.py) giữ toàn bộ thử lỗi trong một task để bảo đảm khôi phục Elasticsearch khi Spark dừng. Mỗi lần chạy có topic, checkpoint và mã thiết bị riêng. |
| `iceberg_and_duckdb` | [PyIceberg](../infra/lakehouse/tables.py) kiểm tra SHA-256 của manifest và file, chỉ lấy metadata. DuckDB đối chiếu offset. Bảng snapshot thêm cột `normalization_version` và gộp 2 file thành 1. |
| `trino_dbt_build` | [Trino](../infra/lakehouse/quality.py) truy vấn trực tiếp Iceberg trên MinIO, đọc lại snapshot đầu tiên và so sánh offset với DuckDB. [dbt](../infra/lakehouse/dbt/) kiểm tra khóa, quan hệ liền kề và tạo bảng Gold `asset_summary`. |
| `publish_elasticsearch` | [Publisher](../infra/lakehouse/pipeline.py) chỉ ghi metadata đã qua kiểm tra, dùng ID cố định để retry không tạo thêm bản ghi. |
| `verify_dashboard` | Khi thấy **Pipeline verified**, bấm **Open live history**. Đối chiếu ID thiết bị với mã lần chạy. Chuyển từ **Versions** sang **Adjacent diffs** để xem cặp v1 → v2. |

**Airflow UI.** Có thể chạy DAG trực tiếp từ Airflow sau `make up`. Mở [Airflow](http://127.0.0.1:18080/), đăng nhập với tài khoản local do Airflow tạo, bật DAG `configstream` và chọn Trigger DAG. Tham số `copies` nhận giá trị từ 1 đến 1.000. Chạy tuần tự trên một node, tránh kích hoạt đồng thời bằng dòng lệnh và giao diện. Trên macOS, mỗi task dùng tiến trình Python mới. [Cấu hình riêng cho UI](../infra/airflow/sitecustomize.py) tắt đổi tên tiến trình bằng thư viện native để tránh lỗi sau `fork`. Kiểm tra [sức khoẻ scheduler](http://127.0.0.1:18080/health) trước khi trigger.

**Sự cố thật trên máy.** Mở [Experiments](http://127.0.0.1:13000/experiments/) → **Negative findings**. Ở [lần chạy 358d5674ba](../frontend/public/research/guard.json), Spark đã ghi MinIO và đang khởi động lại. Ba mẫu swap-out cuối trên máy chủ đạt 21,80, 16,63 và 26,20 MiB/s. Cả ba đều vượt ngưỡng 16 MiB/s nên [bộ giám sát](../infra/k8s/scripts/safety.py) dừng job của lần chạy này. Elasticsearch được bật lại, API sẵn sàng và Airflow bỏ qua các bước xuất dữ liệu. Phân biệt lần dừng này với lỗi driver chủ đích màu cam. Chỉ số swap tính trên toàn máy, không thể quy nguyên nhân cho riêng Spark.

**Chạy lại cùng tải.** Nhóm tạm dừng Grafana, Prometheus và đợi Spark hoàn tất mới kiểm thử trình duyệt. Lần `b8b10a93b2` giữ nguyên ngưỡng, VM 3 vCPU và RAM 6 GiB, dùng topic và checkpoint mới. Trong 237 giây, Airflow hoàn thành 5 task, đối chiếu đủ 3.000 offset, hai phiên bản và một thay đổi. Trong chính lần chạy này Spark vẫn dừng có chủ đích và khôi phục từ checkpoint của nó. Khi demo, bấm **View code** ở từng ô hoặc **Open live history** để chỉ đúng thiết bị vừa xuất.

**Thử sai dữ liệu.** Sau khi DAG hoàn tất, chạy `make lakehouse-drill`. Trong một bản sao riêng, tác vụ đổi v1 → v2 thành v1 → v1. Số dòng giữ nguyên. Chỉ chấp nhận kết quả khi [kiểm tra liền kề](../infra/lakehouse/dbt/tests/adjacent_versions.sql) thất bại và dbt bỏ qua bảng tổng hợp. Bản đã xuất lên dashboard vẫn được giữ.

**Quan sát.** Có thể chạy thêm `make monitor` trên macOS ARM64, mở [Grafana](http://127.0.0.1:13001/d/configstream) và [Prometheus](http://127.0.0.1:19090/). Cài lần đầu tải khoảng 415 MiB. Prometheus lấy mẫu `/metrics` mỗi giây. Grafana làm mới sau 5 giây. Khi một bước chưa kết thúc, metric của bước đó có thể chưa xuất hiện. Dừng bằng Ctrl+C.

**Phạm vi của bài thử router.** Dashboard chạy năm task qua scheduler. Lệnh `make lakehouse-demo DEMO_COPIES=1000` dùng `airflow dags test` để chạy riêng cùng DAG khi scheduler tắt. XCom chỉ truyền mã lần chạy. K3s chạy Kafka, Spark, MinIO, Elasticsearch và API. PyIceberg, DuckDB, dbt, Trino và dashboard chạy trên máy chủ. Bảng Iceberg dùng catalog tạm, metadata và dữ liệu nằm trên MinIO. Thí nghiệm chỉ nạp tối đa 3.000 bản tin tổng hợp vào bộ nhớ cho bước phân tích. Thời gian DuckDB đo trên Arrow đã nạp, Trino đọc S3, Spark đọc Parquet trên cụm. Không dùng các số này để xếp hạng tốc độ.

## 1. Chạy riêng phần phục hồi trên K3s

Chạy từ thư mục gốc của nhánh `final`. Sau khi chuyển nhánh lần đầu, chạy `make setup-full` để cập nhật đường dẫn Python và `(cd frontend && npm ci)` để cài dashboard. Terminal thứ nhất giữ kết nối tới API của K3s.

```sh
make demo-live
```

Lệnh build dashboard, bật VM riêng `configstream-k8s` nếu đang tắt và chờ dịch vụ sẵn sàng. Khi thấy `Static dashboard ready`, mở [Operations](http://127.0.0.1:13000/operations/), bấm **Check API now**. Qua [Infrastructure History](http://127.0.0.1:13000/history/) tìm `k8s-owned-router` và mở v1, v2. Trở lại Operations và chọn **Router recovery**. Mở **Run details** để xem mã lần chạy và giờ UTC.

Terminal thứ hai chạy một trong hai mức tải. Mỗi bản sao có ba bản tin. Chạy tuần tự.

```sh
make k8s-demo DEMO_COPIES=1000
# Mức nhỏ hơn dùng make k8s-demo DEMO_COPIES=100
```

1. **Kafka** tạo topic riêng, gửi 3.000 bản tin của hai phiên bản. Dashboard kiểm tra tiến trình khoảng hai giây một lần.
2. **Spark driver** dừng có chủ đích sau khi ghi manifest. Trong kết quả `after_commit`, chỉ vào `driver_phase=Failed` và `checkpoint_ack=false`. Launcher có thể vẫn báo `Complete`.
3. **Restart** đọc lại checkpoint. So sánh `query_id` trước và sau, mở **Recovery timing and checks** → **Compare commit evidence** để xem SHA-256.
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
| Submit lên cluster như thế nào? | [submit.py](../infra/k8s/scripts/submit.py) dùng `spark_command` tạo lệnh `spark-submit`, master `k8s://`, deploy mode `cluster`, `--py-files` chuyển code đến executor. [cluster.py](../infra/k8s/scripts/cluster.py) gói các tệp Python Git đang theo dõi, đọc nội dung tại working tree. |
| Biến đổi dữ liệu ra sao? | [stream](../infra/k8s/application.py) → [identity](../src/spark/streaming/identity.py) → [stateful_records](../src/spark/streaming/stateful.py) → [accept_snapshot](../src/processing/state.py) → [compare_snapshots](../src/processing/diff.py). Nếu v1, v3, v2 đến khi state còn đủ, sinh 1→2 và 2→3. |
| Vì sao chạy lại không tăng số diff? | [publish_batch](../src/spark/streaming/outputs.py) → [write_lake_batch](../src/spark/streaming/sinks/lake.py) → [interrupt_once](../infra/k8s/application.py). Kiểm tra manifest v2, hàm `exceptAll` cả hai chiều và [điều kiện PASS](../infra/k8s/scripts/router_demo.py). |
| Batch và NoSQL ở đâu? | [all_jobs](../src/analytics/jobs.py) tính tám nhóm kết quả, baseline chỉ dùng cửa sổ quá khứ. [Elasticsearch](../src/search/sink.py) lưu metadata có thể dựng lại, [FastAPI](../src/api/service.py) phục vụ tra cứu. |
| Trino thực sự làm gì? | [SQL của mart](../infra/lakehouse/dbt/models/rpki_daily.sql) tính thêm, mất và tổng theo ngày từ Gold. [build](../infra/lakehouse/rpki.py) đọc kết quả SQL vào dashboard, so SQLite rồi kiểm tra rollback. |
| Có đo trên dữ liệu thật? | [daily_changes](../src/spark/competency/rpki_plans.py) dùng 100 ASN và `lag`. Đối chiếu [explain và số tệp](../workloads/results/milestone/rpki-plans.json) trên Spark local. [Ba mức giới hạn](../workloads/results/milestone/rpki-cluster.json) đo riêng trên K3s. |
| Có dùng đủ sáu nhóm Spark? | [Ví dụ Spark](../src/spark/competency/examples.py) và [physical plans](../workloads/results/milestone/spark-competency.json) cho window, pivot, UDAF, UDF, join, pruning, bucketing, cache và output modes. [TerraDS](../src/analytics/terrads.py) cho graph và ML. [DAG](../infra/airflow/dags/terrads.py) gọi [Trino](../infra/trino/check.py). |
| Có lỗi thật với dữ liệu lớn? | [Bằng chứng OOM](../workloads/results/phase18-finalization/root-cause-analysis.json) → [bounded_projection](../src/analytics/ris.py) và `DISK_ONLY` → [kết quả](../workloads/results/phase18-finalization/full-hour-validation.json). 151 batch đã commit, thiếu 33.554.416 byte cấp phát cho aggregation. Khôi phục 4.725.156 sự kiện trong 337,038 giây, giữ heap 2 GiB, không phát lại nguồn. |

**Giới hạn cần nói rõ** — MinIO qua S3A cung cấp kho chung cho các pod. Một node không chứng minh chịu mất node. Hai mức tải router chỉ tăng số bản tin trùng. Ba mức RPKI thay đổi số offset tối đa mỗi lô. Cam kết replay áp dụng cho lake trong phạm vi checkpoint đã thử. Không có giao dịch nguyên tử giữa MinIO, Elasticsearch và Kafka. RPKI có thể chạy trực tiếp. Các kết quả RIS, TerraDS và DNS đến từ thí nghiệm riêng.
