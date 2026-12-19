# ConfigStream · Ôn bảo vệ IT4043E

**Nên chọn RPKI để chạy trực tiếp, rồi mở bản ghi router để chứng minh phục hồi.** RPKI cho thấy dữ liệu thật đi qua cả hệ thống. Router trả lời được câu khó hơn về tính đúng đắn khi Spark phải xử lý lại một lô đã ghi xuống đĩa.

[Tra nhanh code trong 2 trang PDF](../output/pdf/ConfigStream-Code-Walkthrough.pdf) · [Báo cáo](ConfigStream.pdf) · [Hướng dẫn vận hành](milestone-demo.md) · [Tiêu chí IT4043E](https://datalab.vn/teaching/it4043e-big-data-storage-and-processing) · [Các lần chạy đã lưu](../workloads/results/milestone/)

| Khi thầy yêu cầu | Mở ngay | Chi tiết cần chỉ |
| --- | --- | --- |
| Cho xem Spark đang đọc Kafka | [kafka_source.py, dòng 6–22](../src/spark/streaming/kafka_source.py#L6-L22) → [rpki_job.py, 57–91](../src/spark/rpki_job.py#L57-L91) | `readStream`, giới hạn offset, `foreachBatch`, checkpoint và `availableNow`. |
| Giải thích từng dòng một hàm | [canonical, 94–110](../src/spark/rpki_job.py#L94-L110) và [4 bản tin mẫu](../data/sample/chunks.csv) | Theo offset 0 và 1 qua hash, join, tách dòng. Xem mục 3. |
| Submit lên Kubernetes thế nào? | [spark_command, 45–64](../infra/k8s/scripts/submit.py#L45-L64) | Master Kubernetes, cluster mode, mã Python và entry point. |
| Airflow liên quan gì tới Bronze và Silver? | [rpki.py, 39–61](../infra/airflow/dags/rpki.py#L39-L61) | Ba tầng trong một ứng dụng Spark. Task SQL chỉ nhận mã lần chạy qua XCom. |
| Trino có truy vấn thật không? | [SQL, 1–19](../infra/lakehouse/dbt/models/rpki_daily.sql#L1-L19) → [verify_mart, 58–74](../infra/lakehouse/rpki.py#L58-L74) | Đọc Gold, tính biến động, lấy query ID và đối chiếu từng ngày. |
| Stream giữ trạng thái ở đâu? | [stateful_records, 265–293](../src/spark/streaming/stateful.py#L265-L293) | Router có hai bước giữ trạng thái theo snapshot và thiết bị. |
| Chứng minh không ghi trùng sau lỗi | [write_lake_batch, 155–184](../src/spark/streaming/sinks/lake.py#L155-L184) → [verify, 16–35](../infra/k8s/scripts/router_demo.py#L16-L35) | So sánh hai chiều, cùng manifest và checkpoint chuyển từ chưa xác nhận sang đã xác nhận. |

## 1. Trình bày trong khoảng 3 phút

**Mở đầu bằng một câu hỏi.** “Router báo timeout lần lượt là 10, 20, 10. Cuối cùng timeout bằng bao nhiêu?” Để người nghe dự đoán rồi mở Bảng 1.2, trang in 2.

| Nội dung giống nhau | Phiên bản nguồn | Lịch sử đúng | Giá trị cuối |
| --- | --- | --- | ---: |
| 10, 20, 10 | v1, v2, v1 | Lần cuối gửi lại v1. Chỉ có v1 → v2. | 20 |
| 10, 20, 10 | v1, v2, v3 | v3 khôi phục giá trị cũ. Có thêm v2 → v3. | 10 |

“Kafka cho em biết từng lượt giao. Mã snapshot cho em biết đó là bản nào. Số phiên bản cho em biết cần so sánh với bản nào. Nếu chỉ giữ một bản cho mỗi nội dung, em làm mất v3.” Ở Bảng 3.1, quy tắc ghép phiên bản liền kề đúng 15/15 thứ tự nhỏ đã liệt kê. Khử trùng theo giá trị sai cả 12/12 thứ tự có phiên bản quay về giá trị cũ. Đây là phép thử trong bộ nhớ. Bài dừng driver trên K3s dùng trường hợp gửi lại v1.

**Chuyển sang dữ liệu thật.** Một quyền RPKI ở đây là bộ ba ASN, tiền tố IP và độ dài tiền tố tối đa. Cùng quyền xuất hiện ở hai ngày thì cần giữ cả hai quan sát. Gói đầu của cùng một ngày được gửi hai lần thì chỉ mở rộng một lần. Thiếu quyền trong một ảnh chụp chỉ cho biết nó vắng mặt trong tập quan sát. Dữ liệu này không cho biết ai đã chủ động thu hồi quyền hay mạng có bị gián đoạn.

**Chỉ [Hình 2.1](images/pipeline.png) và [Hình 2.4](images/table-lineage.png).** Báo cáo gọi thiết kế là Lambda. Phần xử lý luồng ghi dữ liệu và theo dõi tiến độ. Phần batch đọc lại lịch sử đã lưu để tính toán và kiểm tra trước khi công bố. Trong demo, hai phần chạy nối tiếp và dùng chung dữ liệu. Hệ thống chưa có hai đường phục vụ độc lập cập nhật song song như mô hình Lambda kinh điển.

- **RPKI** đi từ 14 tệp RIPE NCC qua Kafka → Spark → Parquet trên MinIO → Iceberg → Trino chạy SQL của dbt → JSON đã kiểm tra → RPKI States.
- **Router** đi từ dữ liệu kiểm soát qua Kafka → Spark có trạng thái → Parquet và manifest → Spark batch, Iceberg, DuckDB, Trino và dbt → Elasticsearch → FastAPI → History.

**Ba kết luận trong báo cáo.** Quy tắc định danh bảo toàn cặp phiên bản trong các ca đã thử (§3.3, §3.6–3.7). Thí nghiệm lưu tập đầu và 13 phần thay đổi giảm 92,55% dung lượng dữ liệu phân tích, khoảng 17,5% khi tính tất cả tệp đo được (§3.10). Đó là thí nghiệm lưu trữ riêng, Gold trực tiếp dùng mặt nạ bit. Khi có tải dồn, thay giới hạn mỗi lô tác động lớn hơn thêm executor trên máy này (§3.13).

## 2. Demo trên một máy

### Trước buổi bảo vệ

Dùng [máy đã chuẩn bị K3s](../infra/k8s/README.md). Cụm cần image, PVC, kubeconfig và thông tin xác thực riêng. `make up` khởi động môi trường đã dựng. Trên máy mới, bước chuẩn bị ứng dụng gồm `make setup-full`, `make lakehouse-setup`, `make rpki-data` và `(cd frontend && npm ci)`. Dừng dashboard chạy riêng nếu nó đang chiếm cổng 13000.

```sh
make rpki-data
make up
make status
export KUBECONFIG="$PWD/.cache/phase20-k8s/kubeconfig"
.tools/k8s/kubectl get nodes -o wide
.tools/k8s/kubectl get pvc -A
.tools/k8s/kubectl get pods -n cs-processing -L demo-run,demo-stage,spark-role -w
```

Lệnh cuối theo dõi pod liên tục. Để cửa sổ này mở và dùng terminal thứ hai cho các lệnh tiếp theo. Ctrl+C chỉ dừng theo dõi. Mở [Airflow](http://127.0.0.1:18080/) và kiểm tra hai DAG `rpki_history`, `configstream` đã bật. Mỗi lần chạy một DAG.

**Trả lời câu hỏi về số node.** Một máy Mac chạy [một VM Lima ARM64](../infra/k8s/platform/lima.yaml#L1-L6) với 3 vCPU, 6 GiB RAM và đĩa 64 GiB. K3s có **một node**. `cs-infra` chứa Kafka và MinIO, `cs-processing` chạy Spark và pod Trino tạm của RPKI, `cs-app` chứa Elasticsearch và FastAPI. Airflow, PyIceberg, dbt CLI và gateway chạy trên host. [Trino của router](../infra/lakehouse/quality.py#L63-L101) cũng chạy trên host. Hai executor trong bài đo tải vẫn dùng chung node.

### Lượt chính · khoảng 4 phút sau khi dịch vụ sẵn sàng

| Thời điểm | Thao tác | Nói và kiểm tra |
| --- | --- | --- |
| Bắt đầu | [RPKI pipeline](http://127.0.0.1:13000/operations/?flow=rpki) → 1.000 offset/lô → **Replace executor** → **Run pipeline** đúng một lần. | Mở **Airflow** từ lượt vừa gửi. Chỉ hai task trong Graph và mã DAG run. |
| Khi Bronze đang ghi | Mở [Grafana](http://127.0.0.1:13001/d/configstream) và terminal xem pod. | Sau lô đầu, runner chủ động xóa một executor. Driver vẫn chạy, executor mới làm lại task. Tìm `Lost executor` và `RPKI_BRONZE_ATTEMPT 1` trong [log mẫu](../workloads/results/milestone/rpki-k3s.json). |
| Khi task Spark thành công | Mở **Run details** và XCom của `kafka_spark_k3s`. Khi task SQL đang chạy, gọi `make rpki-layers`. | Mã 10 ký tự phải khớp prefix `closure-demo-<id>/`. Đọc số dòng của từng tầng. Hàng đợi bằng 0 mới cho biết đã đọc hết Kafka. |
| Khi SQL thành công | Tìm `Trino on K3s` và `Verified 14 RPKI` trong log. Chạy `make rpki-show` rồi mở [RPKI States](http://127.0.0.1:13000/rpki/). | So mã truy vấn Trino và mã lần chạy. Chọn ngày 14 và tính **362.599 + 256 − 453 = 362.402**. Chênh lệch ròng là −197. |

**Chỉ ba mã khác nhau.** Trong [lượt báo cáo](../workloads/results/milestone/rpki-k3s.json), Airflow quản lý `k3s-executor-20261214c`, XCom trả `74bfee5a4c` để tìm dữ liệu, Trino trả `20261214_135720_00015_hgp88` cho lần đọc mart. Lượt này mất 218,326 giây qua scheduler. Lượt mới sẽ có mã khác. SQL task 92,059 giây bao gồm cả dựng pod, kiểm tra và dọn dẹp. Truy vấn đọc mart nói trên mất 3,052 giây.

### Chứng minh phục hồi router trong khoảng 60 giây

Mở [Router recovery của báo cáo](http://127.0.0.1:13000/operations/?flow=router&run=report) và chọn **Replay flow**. Nói rõ đang xem lượt đã ghi. Mở **Recovery timing and checks** → **Compare commit evidence** để chỉ query ID và hai SHA-256 giống nhau. Trong [JSON của lượt 982af2e972](../frontend/public/research/lakehouse.json), chỉ hai driver khác nhau, cùng query ID, cùng batch 0 và `checkpoint_ack` đổi từ `false` sang `true`. Đối chiếu 3.000 offset, hai phiên bản, một cặp v1 → v2. Mục 4 giải thích vì sao kiểm tra này có ý nghĩa.

Nếu còn thời gian, chờ RPKI xong rồi mở [Router recovery trực tiếp](http://127.0.0.1:13000/operations/?flow=router). Chọn 300 lượt gửi để diễn tập hoặc 3.000 cho cùng tải báo cáo. Đợi cả năm task thành công rồi mở **Open live history** và tìm đúng `demo-<id>-router`. Tham số Airflow `copies` bằng số lượt gửi chia ba.

**Nếu có trục trặc**

- Chưa có XCom thì chờ task Spark xong. Nếu SQL đã xong, dùng `make rpki-show`. Nếu hiện `Historical run`, kiểm tra lại mã lần chạy trước khi đối chiếu dashboard.
- History có thể tạm gián đoạn khi [runner nhường RAM cho Spark](../infra/k8s/scripts/cluster.py#L208-L234). Sau đó runner khôi phục Elasticsearch và đợi API sẵn sàng. Nếu DAG đỏ, mở task lỗi đầu tiên và log của nó. Giữ nguyên checkpoint và PVC.
- Nếu không có cụm, dùng `make demo-ui` trên máy đã cài frontend và mở [RPKI đã ghi](http://127.0.0.1:13000/operations/?flow=rpki&run=report) hoặc [router đã ghi](http://127.0.0.1:13000/operations/?flow=router&run=report). Nếu không có cả UI, mở hai JSON đã liên kết. **Replay flow** chỉ phát lại dữ liệu đã lưu. **Run pipeline** mới gửi DAG.
- Khi demo trực tiếp kết thúc và không còn DAG chạy, dùng `make down`. Các bài restart Kafka/MinIO gây gián đoạn dịch vụ, chỉ chạy riêng khi cụm rảnh theo [hướng dẫn thử lỗi](milestone-demo.md#thử-lỗi-trên-cụm-và-chỉ-vào-log).

## 3. Mở code theo đường đi của một bản tin

### Từ nút Run pipeline đến executor

1. [Gateway, dòng 73–89 và 119–137](../frontend/airflow.mjs#L73-L137) kiểm tra tham số, trạng thái scheduler và DAG đang chạy rồi gọi `airflow dags trigger`. [DAG RPKI](../infra/airflow/dags/rpki.py#L31-L61) dùng hai `BashOperator`, `schedule=None`, `max_active_runs=1`. Khi task đầu thất bại, task SQL bị chặn. Riêng task SQL có một lần thử lại sau 10 giây, đọc lại cùng bộ tệp.
2. [cluster và replay](../infra/k8s/scripts/rpki_demo.py#L32-L78) tạo mã riêng cho mỗi lượt. [stage](../infra/k8s/scripts/rpki_demo.py#L116-L125) kiểm tra 14 SHA-256 trước khi đưa nguồn lên MinIO. [prepare](../infra/k8s/scripts/cluster.py#L104-L175) tạo topic mới, prefix, checkpoint riêng và ConfigMap chứa các module Python được chọn trong Git. Dữ liệu thực nằm trên MinIO, checkpoint nằm trên PVC.
3. [job_resources](../infra/k8s/scripts/submit.py#L174-L204) chạy Job Python `seed` trước. [chunks](../src/spark/rpki_job.py#L120-L130) giải nén XZ, kiểm tra tiêu đề rồi chia tối đa 1.000 dòng/gói. [seed](../src/spark/rpki_job.py#L19-L32) đặt khóa `ngày:số_gói`, gửi lại gói số 0 của mỗi ngày. Vì thế có **5.071 khóa và 5.085 offset**. Số 1.000 dòng/gói và giới hạn 1.000 offset/lô là hai tham số khác đơn vị.
4. Job tiếp theo gọi [spark-submit](../infra/k8s/scripts/submit.py#L45-L64) bên trong cụm. `--master k8s://https://kubernetes.default.svc:443` chọn Kubernetes, `--deploy-mode cluster` đặt driver trong pod. `--py-files local:///demo/source.zip` cung cấp mã đã gắn vào pod. [application.py](../infra/k8s/application.py#L16-L40) nhận chế độ `stream` và chọn `rpki_job.run` theo workload. Driver lập kế hoạch, executor xử lý các partition. Mở [spark_config](../infra/k8s/scripts/submit.py#L112-L156) nếu được hỏi về heap, CPU hay số executor.
5. [write_bronze](../src/spark/rpki_job.py#L57-L91) mở nguồn Kafka bằng `readStream`, giữ topic, partition, offset, khóa và nội dung. `foreachBatch(store)` ghi Parquet theo batch ID. `availableNow=True` xử lý hết phần dữ liệu đã có rồi kết thúc. [run, dòng 35–54](../src/spark/rpki_job.py#L35-L54) sau đó đọc lại Parquet bằng `spark.read` cho Silver và Gold. Đây là ranh giới giữa streaming và batch.
6. [verify_offsets](../src/spark/rpki_job.py#L147-L158) yêu cầu 5.085 dòng, 5.085 offset khác nhau, từ 0 đến 5.084 và 5.071 khóa. [Topic demo chỉ có một partition](../infra/k8s/overlays/local/kafka.yaml#L61-L70). Nếu mở rộng, cần kiểm tra dải offset theo từng topic và partition, đồng thời xác định cách chọn bản đại diện khi một khóa xuất hiện trên nhiều partition.

### Hàm nên chọn khi thầy yêu cầu giải thích từng dòng

Mở [canonical(bronze)](../src/spark/rpki_job.py#L94-L110). Đầu vào có thể chứa nhiều lần giao cùng một gói. Đầu ra là từng quan sát theo ngày, với bốn cột có kiểu dữ liệu rõ ràng.

| Dòng | Biểu thức | Giải thích khi chỉ vào code |
| --- | --- | --- |
| 94–96 | `bronze.groupBy("chunk").agg(...)` | Gom theo khóa gói. `1:0` và `3:0` là hai gói khác ngày dù có thể trùng nội dung. |
| 97 | `min("kafka_offset")` | Giữ vị trí sớm nhất cho từng khóa trên partition duy nhất. Hai offset 0 và 1 của `1:0` cho kết quả 0. |
| 98–99 | `countDistinct(sha2("body", 256))` | Đếm số nội dung khác nhau cho từng khóa. Hai lượt giao có cùng nội dung cho `variants = 1`. |
| 100–101 | `where("variants != 1").take(1)` | `take` là action. Chỉ cần tìm được một khóa xung đột là ném lỗi. Bỏ trùng tùy ý ở đây có thể giấu dữ liệu sai. |
| 102 | `bronze.join(broadcast(keys), ...)` | Phát bảng khóa và offset nhỏ tới executor. Inner join theo **cả khóa và offset** để lấy lại đúng phần thân. Chỉ join theo khóa sẽ kéo cả bản gửi lại vào Silver. |
| 103–105 | `split`, `int`, `explode` | Lấy ngày từ phần trước dấu hai chấm. Tách nội dung theo ký tự xuống dòng, phát một hàng cho mỗi dòng trong gói. |
| 106–110 | `day_id`, `substr`, `bigint`, `prefix`, `int` | Giữ ngày, bỏ tiền tố AS ở hai ký tự đầu, ép ASN sang số nguyên lớn, giữ chuỗi mạng và ép độ dài tối đa sang số nguyên. Lệnh ghi ở dòng 42 thực thi phần biến đổi còn lại. |

**Tự đi qua [mẫu bốn bản tin](../data/sample/chunks.csv)**

| Offset | Khóa | Quyền | Sau `canonical` |
| ---: | --- | --- | --- |
| 0 | `1:0` | A · AS64496, 192.0.2.0/24, 24 | Giữ A ngày 1 |
| 1 | `1:0` | A | Loại bản giao lại |
| 2 | `2:0` | B · AS64497, 198.51.100.0/24, 24 | Giữ B ngày 2 |
| 3 | `3:0` | A | Giữ A ngày 3 |

[Membership, dòng 113–117](../src/spark/rpki_job.py#L113-L117) nhóm theo `(asn, prefix, max_length)`. Ngày d bật bit `d − 1`. Với A, `001 OR 100 = 101`, tức 5. B có `010`, tức 2. Đọc từ bit thấp nhất. A vắng ngày 2 và trở lại ngày 3. Chỉ lưu ngày đầu và cuối sẽ làm mất khoảng trống. Phép OR giữ nguyên kết quả khi gặp lại cùng bit, nhưng Silver vẫn phải loại gói trùng để đếm đúng số quan sát.

**Chạy thử tại chỗ khi không có K3s.** Cần môi trường đã cài Spark và Java 21. [Bộ test](../tests/spark/test_rpki_job.py#L25-L67) còn thử gói xung đột và thiếu offset. Fixture đầu tiên của test cố ý thêm cả B ở ngày 3, nên B trong test có mask 6, còn B trong CSV có mask 2.

```sh
.venv/bin/python -m pytest -q tests/spark/test_rpki_job.py
```

### SQL chạy ở đâu và vì sao chỉ còn 14 dòng?

[Mã tạo bảng](../infra/lakehouse/rpki.py#L77-L101) gọi `add_files` để gắn các tệp Parquet sẵn có vào Iceberg. [Trino trên K3s](../infra/trino/cluster.py#L9-L31) chạy sau Spark, mở kết nối qua cổng cục bộ và dọn pod khi kết thúc. [dbt_build](../infra/lakehouse/quality.py#L16-L47) chạy mô hình và test. Trino là engine thực thi SQL.

1. [SQL dòng 2–5](../infra/lakehouse/dbt/models/rpki_daily.sql#L2-L5) đếm số quyền trong mỗi mẫu `day_mask`. Từ 367.204 quyền thu được **149 mẫu** trên bộ dữ liệu này.
2. [Dòng 6–13](../infra/lakehouse/dbt/models/rpki_daily.sql#L6-L13) ghép 149 mẫu với lịch 14 ngày, tức 2.086 hàng trung gian. `bitwise_and` xác định có mặt. `lag(present)` cho biết trạng thái ngày trước của cùng mẫu.
3. [Dòng 14–19](../infra/lakehouse/dbt/models/rpki_daily.sql#L14-L19) cộng có trọng số theo số quyền trong mẫu. Vắng → có là thêm, có → vắng là mất. Ngày 1 chưa có mốc trước nên hai cột này là `NULL`. Qua 13 chuyển tiếp, **360.226 + 7.096 − 4.920 = 362.402**.
4. [verify_mart](../infra/lakehouse/rpki.py#L58-L74) so ba số dòng với Spark, yêu cầu ít nhất 5 test dbt, đối chiếu toàn bộ 14 dòng với [tham chiếu SQLite](../workloads/results/milestone/rpki-oracle.json) và tổng `active` với 5.062.923 dòng Silver. [Test cân bằng](../infra/lakehouse/dbt/tests/rpki_balance.sql) kiểm tra từng ngày. [rollback](../infra/lakehouse/rpki.py#L104-L117) chỉ thử trên bản sao. Sau khi đạt, [mart](../infra/k8s/scripts/rpki_demo.py#L81-L95) mới thay tệp JSON của dashboard.

## 4. Khi thầy hỏi về streaming và phục hồi

### Router xử lý tin trễ ra sao?

Mở [stream](../infra/k8s/application.py#L141-L164) → [start_stateful](../src/spark/streaming/main.py#L19-L44) → [stateful_records](../src/spark/streaming/stateful.py#L265-L293). Đọc lần lượt `withWatermark`, hai phép `transformWithStateInPandas` và `outputMode("append")`.

- [IdentityProcessor](../src/spark/streaming/identity.py#L68-L106) giữ thông tin đã nhận theo `snapshot_id`. Bản gửi lại khớp thì bỏ qua, cùng ID nhưng thông tin khác thì đánh dấu xung đột.
- [VersionProcessor](../src/spark/streaming/stateful.py#L151-L251) làm việc theo `asset_id`. [accept_snapshot](../src/processing/state.py#L110-L146) sắp theo phiên bản nguồn và chỉ phát cặp cách nhau đúng một phiên bản chưa phát trước đó. Nếu nhận v1, v3 thì chờ. Khi v2 đến kịp, sinh v1 → v2 và v2 → v3. [compare_snapshots](../src/processing/diff.py#L52-L90) tính phần thay đổi.
- Trạng thái có giới hạn. [Mặc định](../src/spark/common/config.py#L59-L61) giữ tối đa 32 phiên bản mỗi thiết bị, độ trễ watermark 10 phút, timeout 30 phút. [Cấu hình phục hồi](../infra/k8s/overlays/closure/configuration.yaml) dùng 48 giờ và 87.600 giờ để cô lập lỗi khởi động lại. [Test riêng](../tests/spark/test_stateful.py#L33-L145) dùng 10 giây và 30 giây, đẩy thời gian sự kiện tiến lên để kiểm tra tin trễ, hết hạn và khoảng trống chưa khép. Không hứa ghép được mọi tin muộn vô hạn.

### Driver chết sau khi ghi thì sao?

1. [publish_batch](../src/spark/streaming/outputs.py#L27-L42) gọi [write_lake_batch](../src/spark/streaming/sinks/lake.py#L185-L215). Lần đầu, Spark ghi Parquet, kiểm kê tệp, kiểm tra số dòng rồi lưu manifest chứa query ID, batch ID, số dòng và danh sách tệp.
2. [interrupt_once](../infra/k8s/application.py#L166-L175) chỉ gây lỗi sau khi manifest đã xuất hiện và trước khi Spark xác nhận hoàn tất lô. Job launcher có thể báo `Complete` trong khi driver là `Failed`. Cần chỉ trạng thái driver.
3. [Runner](../infra/k8s/scripts/router_demo.py#L78-L84) submit lại chế độ `stream` với cùng checkpoint. [Nhánh replay](../src/spark/streaming/sinks/lake.py#L163-L184) tra manifest theo query và batch, so số dòng rồi chạy `exceptAll` cả hai chiều. Nếu cần A,B nhưng tệp chứa A,A thì số dòng vẫn là hai. Một chiều phát hiện thiếu B, chiều còn lại phát hiện thừa A. Khớp thì giữ nguyên tệp, sai thì dừng.
4. [Bộ kiểm tra](../infra/k8s/scripts/router_demo.py#L16-L35) yêu cầu cùng query ID, batch 0, cùng hash manifest, ACK đổi trạng thái và `exact_projection = PASS`. [DAG router](../infra/airflow/dags/configstream.py#L23-L46) tiếp tục dựng bảng, chạy SQL, [lập chỉ mục và đọc lại qua API](../infra/lakehouse/pipeline.py#L17-L59). Lượt báo cáo đạt 9 test dbt.

**Câu trả lời về exactly-once.** “Cùng một lô có thể được tính lại. Với router, khi còn checkpoint, offset và tệp đã cam kết, em kiểm tra được kết quả ở lake chỉ xuất hiện một lần trong ca lỗi này. Giữa MinIO, Elasticsearch và Kafka cảnh báo chưa có giao dịch nguyên tử chung. RPKI kiểm tra đủ offset khi mất executor trong một lượt. Chạy lại toàn DAG RPKI tạo vùng dữ liệu mới.”

### Đừng gộp các ca lỗi

| Ca thử | Dấu hiệu xác nhận | Phạm vi |
| --- | --- | --- |
| [Mất executor RPKI](../workloads/results/milestone/rpki-k3s.json) | [Lô thứ hai](../src/spark/rpki_job.py#L61-L64) tạo khoảng chờ lần thử đầu. [Runner](../infra/k8s/scripts/rpki_demo.py#L134-L150) xóa đúng pod theo mã lượt và log. Executor mới chạy lại task, đủ 5.085 offset và 14 ngày. | Driver còn sống. |
| [Dừng driver router](../frontend/public/research/lakehouse.json) | Đọc `stages[1]`, `stages[2]`, `stages[3].commit` cạnh nhau. Hai driver, cùng query và manifest, ACK từ false sang true. | Dùng lại checkpoint trên cùng PVC. |
| [Thay pod Kafka hoặc MinIO](../workloads/results/milestone/rpki-restarts.json) | Pod mới dùng lại PVC. Kafka sẵn sàng sau 22,79 giây và giữ hash 5.085 tin. MinIO sau 2,66 giây và khớp 14 hash nguồn. | Mỗi dịch vụ thử một lần khi rảnh. Thời gian tới Ready chưa gồm kiểm tra dữ liệu. |
| [Sai bảng Iceberg](../infra/lakehouse/rpki.py#L104-L117) | Chèn thêm ngày 1 vào bảng phụ, 14 → 15. Đọc snapshot cũ rồi rollback và so đủ 14 dòng. | Cần snapshot và tệp còn đọc được. |
| [Mất một DataNode thử nghiệm](../workloads/results/milestone/rpki-replica.json) | Từ hai vị trí block còn một, khôi phục sang prefix mới khớp 14/14 SHA-256. Bản mã bị sửa bị từ chối. | HDFS tạm trong một JVM trên một máy, khóa tạm. Chưa thử mất host hay khôi phục toàn hệ thống. |

## 5. Kinh nghiệm và số liệu nên nhớ

### Phạm vi của từng phép đo

| Câu hỏi khi bảo vệ | Cách đối chiếu |
| --- | --- |
| Bản ghi Prometheus nhảy từ 5.085 về 0. Có phải Spark xử lý xong trong 5 giây? | [Log của lượt 1191c6ffd6](../workloads/results/milestone/rpki-cluster.json) chỉ cho biết số chờ tại hai mốc 20 và 25 giây. Sáu trigger cộng lại mất 10,237 giây theo Spark. Năm trigger cuối chỉ mất 3,518 giây. Hình 3.8 dùng thời lượng của Spark. |
| Tăng mức giới hạn có giúp cả pipeline nhanh hơn không? | Ở §3.12, tổng thời gian trigger giảm 2,237 giây nhưng cả giai đoạn Spark chỉ chênh 0,03 giây. Mỗi mức có một lượt hoàn tất. §3.13 đo thời gian xử lý hết hàng đợi trong thí nghiệm khác. |
| Vì sao có hai cột đỏ trên Airflow? | Hình 3.3 hiển thị cả lịch sử. Hai lượt trước bị treo khi tắt driver nên Airflow chặn công bố. Kiểm tra mã lượt thành công ở Hình 3.4 và cách xử lý ở §3.9. |
| Tiết kiệm 92,55% có áp dụng cho cả hệ thống? | Hình 3.7 đo riêng tệp phân tích. Khi cộng kho nguồn, bảng tra vị trí, metadata, kết quả và tệp làm việc, trung vị giảm từ 251,98 xuống 207,90 MB. [Bảng kê](https://github.com/kongwoang/ConfigStream/blob/d08f82e65340c5b5c8d48998ec1025ca3aa3eb91/workloads/results/phase20/rpki-all-in-storage.json) chưa tính Kafka và checkpoint của cụm. |
| 3.000 offset có đại diện cho 3.000 thiết bị? | Đó là một thiết bị, hai phiên bản và một thay đổi. Bảng 3.4 kiểm tra dữ liệu sau khi driver khởi động lại với cùng checkpoint. Khôi phục khi mất máy chủ cần một thử nghiệm riêng. |

### Bài học khi chạy thử

**Khó nhất là xác minh tính đúng đắn trong giới hạn bộ nhớ.** Có thể trả lời bằng sự cố RIS ở §3.15 và §4.6.

> Sau khi 151 lô đã ghi xong, phép tổng hợp bị lỗi cấp phát 33.554.416 byte. Nhóm em chia dữ liệu theo định danh, sắp thứ tự để đối chiếu từng dòng. Lần sau vẫn hết heap ở bước lưu tạm cho checksum sau 271,528 giây. Nhóm chuyển phần lưu tạm sang đĩa, đọc lại 604 tệp Parquet với cùng heap 2 GiB. Sau 337,038 giây, cả 4.725.156 sự kiện đều khớp, không thiếu hay thừa định danh. Nhóm không phải nạp lại nguồn. Bài học là tách bước đã ghi thành công khỏi bước xác minh để chỉ chạy lại phần hỏng.

Mở [lỗi cả hai lần](../workloads/results/phase18-finalization/root-cause-analysis.json) → [bounded_projection và DISK_ONLY](../src/analytics/ris.py#L107-L117) → [kết quả](../workloads/results/phase18-finalization/full-hour-validation.json). Mốc 271,528 giây là thời gian tới khi lỗi. Không dùng hai mốc này tính tăng tốc. Đây là thí nghiệm RIS riêng.

**Sự cố trên chính máy demo.** [Lượt 358d5674ba](../frontend/public/research/guard.json) có ba mẫu swap-out liên tiếp 21,80 / 16,63 / 26,20 MiB/s trên host, vượt ngưỡng 16. Bộ giám sát dừng job. Nhóm giảm dịch vụ chạy đồng thời, giữ ngưỡng và tài nguyên VM. Lượt mới `b8b10a93b2` qua cả năm task với 3.000 offset. Chỉ số swap của cả máy không xác định riêng tiến trình gây áp lực.

**Thêm executor có giúp không?** [Bài thử có kiểm soát](../workloads/results/milestone/rpki-scale.json) đặt mục tiêu 800 tin/giây. Mỗi cấu hình dùng một ứng dụng đã khởi động, ba đợt 10 giây, một partition Kafka chia thành hai khoảng offset. [Mã đo](../src/spark/rpki_load.py#L15-L74) lấy số tin đã gửi và flush trừ end offset của lô hoàn tất gần nhất. Số chờ bao gồm tin đang xử lý. Các số dưới đây là trung vị.

| Executor | Giới hạn offset/lô | Tin chờ cuối đợt | Thời gian xử lý nốt |
| ---: | ---: | ---: | ---: |
| 1 | 500 | 3.500 | 6,88 giây |
| 1 | 2.000 | 898 | 1,42 giây |
| 2 | 2.000 | 889 | 1,65 giây |

Giữ một executor rồi tăng giới hạn giảm khoảng 79% thời gian xử lý nốt. Giữ giới hạn 2.000 rồi thêm executor chưa cải thiện chỉ số này. Tổng RAM yêu cầu lúc hai executor đăng ký đã chiếm khoảng 99% phần có thể cấp. Đây là phép đo từ Kafka tới Bronze bằng các gói lặp, chưa đo công suất bền vững của toàn pipeline. [Bài thử thay đổi tốc độ](../workloads/results/milestone/rpki-load.json) có mức 6,86 giây ở 800 tin/giây với cách chia đầu vào khác. Giữ riêng hai bảng.

## 6. Vì sao chọn các công nghệ này?

| Câu hỏi | Cách trả lời có căn cứ |
| --- | --- |
| Dùng Arrow có nhanh hơn Spark không? | Có trong bài xuất **360.226 dòng đã chuẩn bị** ở §1.7. Trung vị ba lần của Arrow là 6,30 giây, Spark batch 16,84 giây, Spark đọc Kafka nạp sẵn 25,42 giây. Cả ba khớp kết quả. Phép đo gồm khởi động và kiểm tra, loại trừ parse và dựng lịch sử. Nhóm chọn Spark để dùng chung API cho streaming có trạng thái, checkpoint và batch đối chiếu. [Số đo B0/B2/B3 trên nhánh dev](https://github.com/kongwoang/ConfigStream/blob/d08f82e65340c5b5c8d48998ec1025ca3aa3eb91/workloads/results/phase20/matched-processing-repetitions.json). |
| Vì sao Kafka khi dữ liệu gốc là tệp ngày? | Nếu chỉ tổng hợp mỗi ngày thì đọc tệp bằng batch là đủ. Kafka giúp tạo lại tình huống gửi trùng có offset riêng, theo dõi phần chưa xử lý và thử đọc lại. Không có phép đo Kafka đối đầu RabbitMQ. |
| Có đo được tác dụng của tối ưu Spark không? | [Spark local, 100 ASN](../workloads/results/milestone/rpki-plans.json) cho trung vị 616 ms với sort-merge và 189 ms với broadcast. Cùng kết quả, năm vòng sau khởi động, chỉ tính `collect`. Thêm điều kiện trên partition giảm số tệp đọc từ 14 xuống 7. Cả hai chiến lược join được chỉ định, chưa tách hiệu quả riêng của CBO. |
| Vì sao dùng cả MinIO, Parquet và Iceberg? | MinIO cung cấp kho chung qua S3. Parquet lưu dữ liệu cột. Iceberg quản lý tệp của bảng và snapshot cho time travel, rollback. HDFS có trong bài sao lưu riêng. Một MinIO trên một node vẫn phụ thuộc đĩa của máy đó. |
| Spark đã có SQL, sao thêm Trino, dbt và DuckDB? | Trino đọc Iceberg qua SQL sau khi Spark nhả tài nguyên. dbt mô tả phép tính và điều kiện đạt. DuckDB kiểm tra độc lập dữ liệu router. DuckDB đọc Arrow đã nạp sẵn, Trino đọc qua S3, nên không dùng các thời gian đó để xếp hạng engine. |
| Vì sao dùng Elasticsearch mà không dùng Cassandra? | Luồng router cần tra cứu metadata theo thiết bị và phiên bản sau khi kiểm chứng. [Publisher](../infra/lakehouse/pipeline.py#L35-L58) ghi chỉ mục và đọc lại các ID qua FastAPI. Có thể dựng lại chỉ mục từ lịch sử. Chưa có benchmark Cassandra. RPKI đọc JSON trực tiếp. |
| Vì sao Airflow và K3s? | Airflow quản lý thứ tự, log, retry và XCom. K3s lập lịch pod, cấp tài nguyên và gắn PVC, cho phép thay riêng executor. Một node giúp diễn tập trên một máy. Nhóm chưa đo EKS, tự động mở rộng hay chuyển sang node dự phòng. |

## 7. Đối chiếu guideline trước khi lên trình bày

[Trang học phần IT4043E](https://datalab.vn/teaching/it4043e-big-data-storage-and-processing) yêu cầu pipeline đầu cuối, Spark, kho phân tán hoặc tương đương, hàng đợi, NoSQL và triển khai Kubernetes hoặc cloud. **Đã có đường chạy và bằng chứng cho các thành phần này ở quy mô lab.** Điểm cần trình bày kỹ nhất là kho chia sẻ trên một node, phạm vi phục hồi và việc các bài Spark nâng cao chạy riêng. Không suy điểm từ số lượng công nghệ.

### Sáu nhóm kỹ năng Spark

| Nhóm | Mở code và kết quả | Nơi đã thể hiện |
| --- | --- | --- |
| Tổng hợp | [Window và lag](../src/spark/competency/rpki_plans.py#L48-L55), [pivot, unpivot, hàm spread](../src/spark/competency/rpki_cohort.py#L17-L56). [1.400 ô ngày × ASN](../workloads/results/milestone/rpki-cohort.json). | RPKI local. Trong mart chính, `lag` chạy ở Trino. |
| Biến đổi nhiều bước | [canonical và membership](../src/spark/rpki_job.py#L94-L117) dùng hash, join, explode, ép kiểu, tổng hợp bit. [UDF Python và biểu thức native](../src/spark/competency/examples.py#L117-L132) cho cùng kết quả. | Hai hàm đầu trên K3s, ví dụ UDF riêng. |
| Join | [So sánh kế hoạch](../src/spark/competency/rpki_plans.py#L70-L120) và [lọc, chọn cột trước hai join](../src/spark/competency/examples.py#L134-L165). | Broadcast trên K3s, so sánh local. |
| Tối ưu | [Pruning và physical plan](../workloads/results/milestone/rpki-plans.json), [8 bucket, sort-merge và cache](../workloads/results/milestone/rpki-cohort.json), [persist rồi unpersist](../src/spark/streaming/outputs.py#L27). | Thí nghiệm local và sink router. |
| Streaming | [State, watermark](../src/spark/streaming/stateful.py#L265-L293), [append, update, complete](../src/spark/competency/examples.py#L268-L313), [kiểm thử phục hồi](../tests/spark/test_lake_recovery.py). | Router dùng append. Ba mode được thử riêng. |
| Phân tích nâng cao | [GraphFrames và MLlib](../src/analytics/terrads.py#L20-L76) tìm 2.218 bộ ba, không nối nhầm tệp, KMeans chia 375 kho thành 168 / 62 / 145. [Kết quả](../workloads/results/milestone/terrads-analytics.json) và [thống kê theo phút](../src/spark/competency/examples.py#L89-L109). | TerraDS và ví dụ Spark riêng. |

### Bốn chương và 11 nhóm bài học

[Báo cáo hiện tại](ConfigStream.pdf) có 44 trang PDF. Số trang dưới đây là số in trên giấy. Cộng 3 để nhập số trang vào trình đọc PDF. Bốn mục của từng bài học lần lượt nêu vấn đề, cách đã thử, giải pháp cuối và điều rút ra.

| Chương | Trang in | Khi thầy hỏi |
| --- | ---: | --- |
| 1. Problem Definition | 1–7 | Bảng 1.2 giải thích bài toán. §1.3–1.4 giải thích dữ liệu và định danh. §1.7 so sánh cách xử lý và nêu giới hạn. |
| 2. Architecture and Design | 8–12 | Hình 2.1–2.4 cho hai đường dữ liệu, điểm gây lỗi, XCom và nguồn của các bảng. |
| 3. Implementation Details | 13–29 | §3.1–3.5 là implementation essentials. §3.6–3.15 là experiments and results, gồm recovery, rollback, storage, query plans, load, backlog và kiểm chứng chéo. |
| 4. Lessons Learned | 30–35 | Trang 30 nạp dữ liệu và Spark. Trang 31 streaming và lưu trữ. Trang 32 tích hợp và tối ưu. Trang 33 giám sát và mở rộng. Trang 34 kiểm thử và bảo mật. Trang 35 chịu lỗi, kết luận và ba ý chính. |

**Những điểm chưa chứng minh.** Một broker, một node và PVC cục bộ chưa chứng minh HA. Chưa thử phục hồi toàn bộ catalog, checkpoint và chỉ mục trên máy khác. [Cảnh báo](../infra/monitor/alerts.yml) theo dõi gateway, backlog và lỗi phục hồi. Phát hiện dịch vụ lỗi và thử lại có giới hạn chưa phải circuit breaker hoặc cân bằng tải nhiều replica. §4.10 nêu rõ listener Kafka trong lab dùng plaintext và log yêu cầu chưa định danh người thao tác.

**Tham khảo hai nhóm.** [Thư mục data của big-data-capstone](https://github.com/noeruchangd/big-data-capstone/tree/main/data) tách khởi tạo MySQL, schema, seed và thao tác truy vấn. Với ConfigStream, hãy mở [hướng dẫn nguồn](../data/README.md), [mã tải và kiểm tra](../data/download.py), [mẫu nhỏ](../data/sample/chunks.csv) và [đáp án từng ngày](../workloads/results/milestone/rpki-oracle.json) để người xem tự lần theo được dữ liệu. [BigData_Project](https://github.com/ngocanhpham-hust/BigData_Project#readme) trình bày riêng đường batch, streaming và serving trên cụm ba node. Khi trình bày ConfigStream, dùng Hình 3.1 để chỉ rõ thành phần trên host và trong K3s, sau đó dùng cùng một mã lượt để đi từ Airflow tới kết quả.

### Kiểm tra code và bằng chứng trước buổi demo

```sh
make check api-test
(cd frontend && npm run format:check && npm run typecheck && npm test)
make spark-test
make terrads-analytics-test
```

Chạy các bộ Spark trước khi bật cụm để tránh tranh RAM. Khi cần chứng minh ngay cả khi không lên được K3s, dùng đoạn dưới từ thư mục gốc sau khi cài đủ môi trường. Đoạn này áp dụng bộ kiểm tra của dự án cho **bản ghi báo cáo** và so sánh đầu ra RPKI đã lưu. Nó không gửi job mới.

```sh
.venv/bin/python - <<'PY'
import json
from pathlib import Path
from infra.k8s.scripts.router_demo import verify

def read(path):
    return json.loads(Path(path).read_text())

router = read("frontend/public/research/lakehouse.json")
verify(router["stages"], copies=1000)
print("Router", router["run_id"], "3000 deliveries, 2 versions, 1 diff")
run = read("workloads/results/milestone/rpki-k3s.json")
ui = read("frontend/public/research/rpki-mart.json")
oracle = read("workloads/results/milestone/rpki-oracle.json")
assert ui["run_id"] == run["run"]
assert ui["query_id"] == run["mart"]["query_id"]
assert ui["daily"] == run["mart"]["daily"] == oracle and len(oracle) == 14
assert sum(day["active"] for day in oracle) == run["spark"]["silver"]
print("RPKI", run["run"], "14/14 days", oracle[-1])
PY
```

### Chọn đúng bằng chứng khi được hỏi về phiên bản mã

Hai bản ghi báo cáo `74bfee5a4c` và `982af2e972` gắn với gói mã tại thời điểm đo. SHA-256 của `source.zip` và `application.py` đã thay đổi so với bản mã ở `d3b2a58`. Dùng các bản ghi này để giải thích số liệu báo cáo. Để chứng minh gói mã Spark đang mở đã từng chạy, trên **máy diễn tập** có thể tìm các tệp sau trong `.cache/phase20-k8s-closure/demo-<id>/`.

| Mã lượt đã lưu | Tệp cần mở | Kết quả đã đối chiếu |
| --- | --- | --- |
| `37da403509` | `rpki.json`, `mart.json` | Có thay executor, 5.085 offset, 5 test dbt, 14 ngày khớp. |
| `64c01f4441` | `rpki.json`, `mart.json` | Không thay executor, 5.085 offset, 5 test dbt, cùng 14 kết quả. |
| `33dd57a28b`, `6fb0d18058` | `run.json` của từng lượt | Mỗi lượt 300 bản tin, hai phiên bản, một thay đổi, 9 test dbt. |

Cả bốn lượt có đủ task thành công trong Airflow. SHA-256 của `source.zip`, `application.py` và `rules.yaml` khớp đầu ra [source_bundle()](../infra/k8s/scripts/cluster.py#L104-L126) ở `d3b2a58`. Phép đối chiếu này chỉ bao phủ ba tệp gửi vào pod. Thư mục cache không đi cùng bản clone. Nếu đã dọn cache, dùng bản ghi báo cáo hoặc chạy lại và ghi mã mới.
