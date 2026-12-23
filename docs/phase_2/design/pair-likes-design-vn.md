# Quẹt và phát hiện like hai chiều bằng bảng `pair_likes` (#8, #25)

Một lượt like sẽ tạo match nếu phía bên kia đã like trước đó. Tài liệu này trình bày cách xử lý một lượt quẹt và kiểm tra like hai chiều gọn trong một câu SQL mà không cần khóa dòng trên bảng `users`, kèm các số liệu đo đạc thực tế.

## Vấn đề ở Phase 1

Mỗi lượt quẹt đều phải khóa dòng của cả hai user (`SELECT … FOR UPDATE` theo thứ tự ID tăng dần), sau đó mới insert swipe và truy vấn kiểm tra lượt like ngược lại. Cách khóa này giúp hai lượt like đồng thời của cùng một cặp nhìn thấy nhau, nhưng lại vô tình bắt mọi lượt quẹt có chung một user phải xếp hàng chờ nhau. Khi nhiều người cùng quẹt một hồ sơ nổi tiếng, hồ sơ đó trở thành nút thắt cổ chai (NFR-P2).

## Thiết kế

**Bảng `pair_likes`**: mỗi cặp người dùng (không phân biệt thứ tự) có đúng một dòng.

| Cột | Ý nghĩa |
|---|---|
| `user_low_id`, `user_high_id` | cặp người dùng, ID nhỏ đứng trước (ràng buộc `user_low_id < user_high_id`); khóa chính |
| `low_likes` | người có ID nhỏ đã like người có ID lớn |
| `high_likes` | người có ID lớn đã like người có ID nhỏ |

Hai người thích nhau khi cả hai cờ đều là `true`.

**Gộp thành một câu lệnh cho mỗi lượt quẹt** (`SwipeRepository.record`), chạy 3 bước trong một lần gọi DB:
1. Kiểm tra cả hai user đều tồn tại.
2. Insert vào `swipes`; dùng `ON CONFLICT (swiper_id, target_id) DO NOTHING` để nhận diện quẹt trùng (`409`).
3. Chỉ khi vừa insert thành công một lượt `LIKE`: upsert dòng tương ứng trong `pair_likes`, bật cờ của phía vừa quẹt và trả về `low_likes AND high_likes`.

`SwipeService` ánh xạ kết quả trả về: `401` / `404` nếu thiếu user, `409` nếu đã quẹt trước đó, và chỉ tạo match (kèm thông báo) khi câu SQL trả về `mutual = true`.

**Vì sao luôn có đúng một lượt like tạo match**
- Hai lượt like ngược chiều đến cùng lúc của cùng một cặp sẽ đụng vào đúng một dòng trong `pair_likes`. PostgreSQL tuần tự hóa lệnh upsert trên dòng đó: lượt thứ hai phải chờ, rồi nhánh `DO UPDATE` của nó sẽ thấy cờ mà lượt thứ nhất vừa commit.
- Nhờ vậy chỉ lượt thứ hai nhận được `mutual = true` và đứng ra tạo match. Ràng buộc `uq_match_pair` trên bảng `matches` đóng vai trò chốt chặn bổ sung.
- Các lượt quẹt thuộc những cặp khác nhau không bao giờ phải chờ nhau, kể cả khi cùng nhắm vào một hồ sơ: hồ sơ nổi tiếng không còn bị xếp hàng.

**Lưu ý cho code về sau**: mọi chỗ xóa dữ liệu `swipes` (hoàn tác quẹt, xóa tài khoản, dọn dữ liệu test) bắt buộc phải xóa hoặc reset dòng `pair_likes` tương ứng. Nếu để sót một dòng có cả hai cờ đều `true`, lần like đầu tiên sau đó của cặp này sẽ bị tính nhầm là like hai chiều.

## Số liệu kiểm chứng

Chạy trên Kaggle, 4 vCPU, cùng một phiên, lấy median của 3 lần. So sánh baseline `bench/baseline-liked-first` (`7452e03`, khóa dòng user Phase 1) với `vinh/master` (`5e9eaf7`, dùng `pair_likes`).

**Tính đúng đắn (S3)**: like hai chiều đồng thời, quẹt trùng và mô hình "ngôi sao" (nhiều người cùng like qua lại một tài khoản tâm), lặp 3 đợt mỗi commit.

| Kiểm tra | Baseline | `pair_likes` |
|---|---|---|
| Số match tạo ra / kỳ vọng | 1.150 / 1.150 | 1.150 / 1.150 |
| Vi phạm (thiếu, trùng, match mồ côi, deadlock, lỗi 5xx) | 0 | 0 |

**Throughput ghi (S2, phân phối đều)**

| Số client | Baseline | `pair_likes` |
|---|---|---|
| 16 | 1.639 rps | 1.999 rps (+22%) |
| 32 | 1.664 rps | 2.014 rps (+21%) |
| 64 | 1.611 rps, p95 75 ms | 1.968 rps, p95 55 ms |

**Hồ sơ nổi tiếng (S4, Zipf 1,2, 32 client, 10 hồ sơ hot nhận 50% lượt like)**

| Chỉ số | Baseline | `pair_likes` | Mục tiêu NFR-P2 |
|---|---|---|---|
| Tổng throughput (rps) | 1.447 | 1.846 | ≥ 1.235 |
| Latency p95 hồ sơ nổi tiếng | 40 ms | 22 ms | ≤ 45 ms |
| p95 hồ sơ nổi tiếng vs hồ sơ thường | 40,4 vs 35,6 ms | 22,4 vs 22,5 ms | |
| Mức giảm so với phân phối đều | −7,9% | −3,6% | ≤ 5% |
| Số truy vấn chờ lock (trung bình) | 1,25 | 0 | |

Chi phí quẹt hồ sơ nổi tiếng giờ ngang bằng hồ sơ thường: các lượt like từ những người khác nhau tới cùng một hồ sơ nổi tiếng tạo thành các cặp khác nhau, nên không dùng chung dòng và không phải chờ lock của nhau (#26).

