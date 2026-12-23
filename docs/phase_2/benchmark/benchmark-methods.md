# Phương pháp benchmark

| Benchmark | Mục đích | Cách chạy |
|---|---|---|
| Mô phỏng người dùng | Hiệu năng khi mọi chức năng chạy concurrent | `bench.py`, Kaggle: `bench.ipynb` |
| Kịch bản S1–S8 | Giới hạn của từng chức năng, kiểm tra P1, P2, P5 | `stress.py`, Kaggle: `stress_bench.ipynb` |
| Chat không có tin mới | Kiểm tra P4 | `p4_idle_chats.py`, chỉ chạy local |

Code nằm trong `heartlink/benchmark`. Mỗi bản đo 3 lần, lấy median. Lần đo có lỗi dữ liệu bị loại.

## Mô phỏng người dùng

**Dữ liệu:** 50.000 người dùng, 2.000 người hoạt động. Mỗi người hoạt động có 3 match, 20 tin mỗi match và 0–20.000 lượt đã quẹt.

**Hành vi:** mỗi người lặp chu kỳ 120 giây, 70% thời gian quẹt, 30% chat.

| Hoạt động | Tần suất |
|---|---|
| Quẹt hồ sơ được gợi ý, 30% là thích | 2–5 giây |
| Polling tin mới khi đang chat | 2 giây |
| Gửi tin khi đang chat | 20 giây |
| Xem danh sách match | 120 giây |
| Xem thông báo | 300 giây |
| Đăng nhập, xem hồ sơ | 600 giây |
| Làm mới token, hủy match | 1 giờ |
| Sửa hồ sơ | 1 ngày |
| Kết nối SSE nhận thông báo | Suốt lần đo |

`HL_TARGETS=hot`: 20% lượt quẹt vào 20 hồ sơ nổi tiếng, phân phối Zipf 1,2.

**Tải:** request được gửi đúng lịch, không chờ request trước trả lời. Tối đa 1.000 request in-flight, vượt mức tính là lỗi. Warm-up 60 giây, đo 300 giây.

**Kiểm tra dữ liệu:** không thiếu, thừa hay trùng match; mỗi match có 2 thông báo; `pair_likes` khớp với lượt quẹt; không deadlock.

**Hạn chế**
- Hành vi là giả định, không phải số liệu người dùng thật.
- Chỉ đo một mức tải, không cho biết giới hạn.

## Kịch bản S1–S8

| Kịch bản | Nội dung | Mục tiêu |
|---|---|---|
| S1 | Gợi ý theo số lượt đã quẹt và số lượt thích nhận được, 8 client | P1 |
| S2 | Quẹt ngẫu nhiên, 1–64 client | P5 |
| S3 | Tạo match khi like concurrent | Correctness |
| S4 | Quẹt hồ sơ nổi tiếng, Zipf 1,2, 32 client | P2 |
| S5 | Latency và tỷ lệ mất thông báo, 100–3.000 kết nối | |
| S6 | Lấy gợi ý rồi quẹt 5 hồ sơ, 8–64 client | |
| S7 | Gửi, đọc, polling tin nhắn; gửi tin khi match đang bị hủy | |
| S8 | Bật và tắt rate limiting | |

**Tải:** mỗi client gửi request mới ngay khi request trước trả lời. Warm-up 5 giây, đo 30 giây mỗi mức, 50.000 người dùng. S1–S7 tắt rate limiting.

**Hạn chế**
- Khi server chậm, client cũng gửi ít hơn, nên p95 thấp hơn thực tế.
- S2 và S4 quẹt ID ngẫu nhiên, không theo gợi ý.
- Mỗi kịch bản chạy riêng, không cho thấy các chức năng ảnh hưởng lẫn nhau.

## Khi nào dùng

- **Tối ưu một chức năng:** chạy mô phỏng và kịch bản tương ứng, so với [baseline](liked-first-baseline.md) `bench/baseline-liked-first`.
- **Báo cáo cuối:** P1, P2, P5 lấy từ S1, S2, S4; mixed workload lấy từ mô phỏng.

Không so sánh số liệu giữa hai benchmark hoặc giữa Kaggle và local, vì khác cách tạo tải và phần cứng.
