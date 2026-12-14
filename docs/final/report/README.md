# ConfigStream · IT4043E · Nhóm 4

Báo cáo dùng bìa và bố cục HUST SoICT do nhóm cung cấp. Chọn main.tex và pdfLaTeX khi mở ZIP trên Overleaf. Để biên dịch trong thư mục này, chạy `latexmk -pdf -interaction=nonstopmode -halt-on-error main.tex`.

- metadata.tex chứa tên và thông tin bìa công khai. Bản nộp riêng đọc thêm members.local.tex để điền MSSV. Giữ tệp này ngoài Git.
- problem.tex, architecture.tex, implementation.tex (gồm replay.tex và experiments.tex) và lessons.tex là bốn chương chính.
- appendix.tex chỉ đường dẫn bằng chứng. survey.tex liệt kê đủ 23 ứng viên, điểm đánh giá và lý do chọn hoặc loại. references.tex liên kết tới các nguồn gốc và số liệu nhóm đo tại một commit cố định.
- report_assets/ris-minute.tex vẽ 60 cột từ trường events_per_minute trong workloads/results/dataset-feasibility/bgp.json. Các giá trị trong vòng lặp tính theo nghìn sự kiện.
- report_assets chứa logo, ảnh Airflow Graph và XCom, dashboard RPKI, Grafana và lần chạy 3.000 bản tin, sơ đồ TikZ, biểu đồ lưu trữ và hình TerraDS. Chỉnh terrads.drawio rồi xuất lại terrads.png khi thay đổi luồng phân tích.

Hình 2.1 vẽ bằng TikZ trong architecture.tex. Nét liền thể hiện hai luồng Airflow, nét đứt là hai đường lập chỉ mục tùy chọn. Bảng trên trang kế tiếp khớp với Pipeline & Operations → Use report run. RPKI dùng mã `74bfee5a4c`, router dùng `982af2e972`. Tên từng bước liên kết đến dòng code trên nhánh `final`.

Đọc [hướng dẫn demo](https://github.com/kongwoang/ConfigStream/blob/final/docs/milestone-demo.md) trên nhánh final. Đường dẫn Python trong báo cáo theo nhánh final. Ở nhánh dev, bỏ tiền tố src/ khi tra mã nguồn.
