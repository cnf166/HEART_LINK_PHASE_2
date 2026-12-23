# Báo cáo Phase 2: Heartlink

23/12/2026

## 1. Phương pháp đo

So [baseline](benchmark/liked-first-baseline.md) `7452e03` (Trước) với `53b7747` (Sau) trên Kaggle, 4 vCPU, 50.000 người dùng. Mỗi phép đo chạy 3 lần, mỗi lần 30 giây, lấy median. [Chi tiết](benchmark/benchmark-methods.md)

| Mục tiêu | Kịch bản |
|---|---|
| P1 | 8 client gọi API gợi ý; thời gian SQL lấy từ `EXPLAIN ANALYZE` |
| P2 | 32 client quẹt tập trung vào hồ sơ nổi tiếng, so với quẹt ngẫu nhiên |
| P4 | 1.000 cuộc chat, polling 2 giây so với SSE, chạy local |
| P5 | 32 client quẹt ngẫu nhiên |

## 2. Kết quả

| Mục tiêu | Yêu cầu | Trước | Sau | Kết quả |
|---|---|---:|---:|---|
| P1. Gợi ý khi đã quẹt 20.000 hồ sơ | Latency p95 ≤ 35 ms | 58,9 | 22,2 | Đạt |
| | SQL ≤ 7,5 ms | 12,8 | 4,7 | Đạt |
| | Throughput ≥ 340 request/s | 192 | 535 | Đạt |
| P2. Quẹt hồ sơ nổi tiếng | Throughput ≥ 1.235 request/s | 1.276 | 1.628 | Đạt |
| | Latency p95 ≤ 45 ms | 45,7 | 32,2 | Đạt |
| | Throughput giảm ≤ 5% | 9,9% | 3,6% | Đạt |
| P4. 1.000 cuộc chat không có tin mới | ≤ 100 request đọc/s | 500 | 0 | Đạt |
| | Latency nhận tin p95 ≤ 2.000 ms | 1.899 | 13 | Đạt |
| P5. Throughput quẹt tối đa (request/s) | Không giảm | 1.507 | 1.790 | Đạt |

- **P1:** request đầu tiên chưa có cursor, p95 vẫn là 59,9 ms.
- **P4:** cần bật SSE, hiện mặc định tắt.
- **Correctness:** 1.150 cặp like nhau cùng lúc tạo đúng 1.150 match, không deadlock.

## 3. Cải tiến gợi ý

Phase 1 chỉ trả về người chưa quẹt theo thứ tự ID: mọi người thấy cùng một nhóm hồ sơ, ít tạo được match, và truy vấn chậm dần theo số lượt quẹt.

| Bước | Thay đổi | Trước | Sau |
|---|---|---:|---:|
| 1 | Ưu tiên người đã thích mình | 284 match | 837 match |
| 2 | Cursor pagination | 192 request/s | 535 request/s |
| 3 | Cờ `swiped_back`, bỏ qua lượt thích đã phản hồi | 34 request/s | 691 request/s |

Bước 1 đo ở local, p95 tăng từ 3,3 lên 4,0 ms. Bước 3 đo với người nhận 5.000 lượt quẹt.

**Giới hạn:** hồ sơ đã trả về nhưng chưa quẹt chỉ xuất hiện lại khi client bỏ cursor. [Chi tiết](design/recommendation-design.md)

## 4. Các vấn đề khác

| Vấn đề | Cách giải quyết | Trade-off |
|---|---|---|
| Các lượt quẹt cùng một người phải chờ lock | [Bảng `pair_likes`](design/pair-likes-design.md) thay user lock | Thêm một bảng phải đồng bộ |
| Tải quẹt cao chiếm hết database connection | [Admission control](benchmark/issue-10-admission-control-design.md), mặc định tắt | Chưa đo |
| Chat polling mỗi 2 giây | [SSE báo tin mới](design/issue-12-chat-delivery-design.md), mặc định tắt | Chỉ hỗ trợ một instance |
| Gửi lại tin nhắn tạo tin trùng | [Idempotency key in-memory](design/chat-retry-dedup.md), giữ 2 phút | Throughput gửi giảm 13,5% |
| Bot spam quẹt và tin nhắn | [36 lượt quẹt, 12 tin mỗi phút](design/rate-limiter-design.md) | Hạn mức dựa trên giả định |

## 5. Mixed workload

2.000 người dùng giả lập quẹt, chat, đăng nhập trong 5 phút, 20% lượt quẹt vào 20 hồ sơ nổi tiếng. Median 3 lần, 0% lỗi, 0 data violation.

| Latency p95 (ms) | Trước | Sau | Thay đổi |
|---|---:|---:|---:|
| Tất cả request | 31,1 | 24,5 | −21% |
| Quẹt | 26,6 | 20,0 | −25% |
| Gợi ý | 35,4 | 28,0 | −21% |
| Gửi tin | 22,9 | 20,7 | Chưa kết luận |

Với gửi tin, khoảng dao động của hai bản chồng lên nhau.
