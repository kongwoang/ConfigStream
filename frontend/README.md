# Dashboard ConfigStream

Từ thư mục `frontend/` với Node.js 24, chạy `npm ci`, `npm run build` và `node tests/serve.mjs`. Mở [dashboard](http://127.0.0.1:13000/).

- Các trang nghiên cứu đọc [dữ liệu tổng hợp](public/research/v1/catalog.json). Catalog đã được kiểm tra hash với evidence bundle trong `workloads/results/`.
- History và kiểm tra API cần FastAPI ở `127.0.0.1:18800`. Operations hiển thị trạng thái lần chạy từ máy demo. Xem [quy trình K3s](../docs/milestone-demo.md).

Kiểm tra bằng `npm run typecheck`, `npm test` và `npm run e2e`. Playwright cần Chromium, bản build tĩnh và cổng 13000 trống. Xem [thông tin thư viện](THIRD_PARTY_NOTICES.md).
