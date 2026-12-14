# ConfigStream · IT4043E · Nhóm 4

Báo cáo dùng bìa và bố cục HUST SoICT do nhóm cung cấp. Chọn main.tex và pdfLaTeX khi mở ZIP trên Overleaf. Để biên dịch trong thư mục này, chạy `latexmk -pdf -interaction=nonstopmode -halt-on-error main.tex`.

- metadata.tex chứa tên và thông tin bìa công khai. Bản nộp riêng đọc thêm members.local.tex để điền MSSV. Giữ tệp này ngoài Git.
- problem.tex, architecture.tex, implementation.tex (gồm replay.tex) và lessons.tex là bốn chương chính.
- appendix.tex chỉ đường dẫn bằng chứng trong repository. Các số liệu lịch sử thuộc đúng phạm vi từng thí nghiệm.
- report_assets chứa logo, ảnh dashboard RPKI, Grafana và lần chạy 3.000 bản tin, sơ đồ TikZ, biểu đồ lưu trữ và hình TerraDS. Chỉnh terrads.drawio rồi xuất lại terrads.png khi thay đổi luồng phân tích.

Đọc [hướng dẫn demo](https://github.com/kongwoang/ConfigStream/blob/final/docs/milestone-demo.md) trên nhánh final. Đường dẫn Python trong báo cáo theo nhánh final. Ở nhánh dev, bỏ tiền tố src/ khi tra mã nguồn.
