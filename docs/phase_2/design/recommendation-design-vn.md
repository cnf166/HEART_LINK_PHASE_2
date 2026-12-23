# Gợi ý hồ sơ (#5, #27, #6)

`GET /api/v1/recommendations?limit=20` trả về danh sách hồ sơ mà người gọi chưa từng quẹt. Tài liệu này mô tả thiết kế hiện tại, chi phí truy vấn tăng lên thế nào khi lịch sử quẹt và lượt thích nhận được lớn dần, cùng cách xử lý bằng cursor (#27) và cờ `swiped_back` (#38).

## Thiết kế hiện tại (ưu tiên người đã thích mình)

`RecommendationService.list` chạy hai truy vấn:
1. **`findLikers`**: lấy những người đã like mình mà mình chưa phản hồi, ưu tiên lượt like cũ nhất trước. Nhóm này đứng đầu vì khả năng tạo match cao nhất.
2. **`findRecommendations`**: lấy những người còn lại mà mình chưa quẹt theo thứ tự ID để lấp đầy số lượng yêu cầu, bỏ qua những người đã xuất hiện ở bước 1.

```sql
-- findRecommendations
select u.* from users u
where u.id <> :me and not exists (select 1 from swipes s where s.swiper_id = :me and s.target_id = u.id)
order by u.id limit 20

-- findLikers
select u.* from swipes s join users u on u.id = s.swiper_id
where s.target_id = :me and s.action = 'LIKE' and not s.swiped_back
  and not exists (select 1 from swipes m where m.swiper_id = :me and m.target_id = s.swiper_id)
order by s.created_at, s.swiper_id limit 20
```

## Chi phí truy vấn

**`findRecommendations` chậm dần theo số lượt đã quẹt của người dùng.** Truy vấn quét bảng `users` từ ID 1 trở đi rồi kiểm tra từng người với lịch sử quẹt; vì vậy một người đã quẹt `H` hồ sơ sẽ phải duyệt qua đủ `H` người cũ trước khi tìm được 20 hồ sơ mới.

S1 trên Kaggle, 8 client, median 3 lần (kết quả giống nhau ở baseline và `vinh/master`):

| Lịch sử quẹt H | rps | p95 | SQL | Số block đọc |
|---|---|---|---|---|
| 0 | 2.003 | 6 ms | 0,2 ms | 9 |
| 1.000 | 1.439 | 8 ms | 0,8 ms | 32 |
| 5.000 | 622 | 20 ms | 3,3 ms | 132 |
| 10.000 | 360 | 32 ms | 6,3 ms | 256 |
| 20.000 | 194 | 58 ms | 12,6 ms | 513 |

Tại `H = 20.000`, NFR-P1 yêu cầu p95 ≤ 35 ms, SQL ≤ 7,5 ms và throughput ≥ 340 rps: **trượt cả ba chỉ số.**

**`findLikers` chậm dần theo số lượt thích nhận được đã phản hồi.** Truy vấn quét từ lượt like cũ nhất gửi tới người dùng rồi kiểm tra từng lượt xem đã quẹt lại chưa, nên mọi lượt thích đã trả lời rồi vẫn bị duyệt lại trong mỗi lần gọi API.

S1 trên Kaggle, 8 client, lần chạy 1 (`vinh/issue-27`):

| Lượt thích nhận vào | Đã phản hồi | rps | p95 |
|---|---|---|---|
| 5.000 | 0% | 2.370 | 5 ms |
| 1.000 | 50% | 596 | 20 ms |
| 1.000 | 90% | 249 | 46 ms |
| 5.000 | 50% | 40 | 254 ms |
| 5.000 | 90% | 13 | 712 ms |

- Thử thêm partial index `swipes (target_id, created_at) WHERE action = 'LIKE'`: PostgreSQL có dùng index nhưng throughput đổi chưa tới 3% ở hầu hết các mức, vì index chỉ loại các dòng `PASS` chứ không loại được những lượt `LIKE` đã phản hồi. Không áp dụng.
- `EXPLAIN` báo 6–11 ms trong khi thực tế PostgreSQL tốn khoảng 100 ms mỗi request: sau vài lần chạy, prepared statement của ứng dụng chuyển sang *generic plan* tính theo user trung bình (khoảng 10 lượt like nhận vào và 210 lượt quẹt). Plan này nạp toàn bộ lịch sử quẹt của người gọi rồi đem so chéo với từng lượt like nhận vào: lên tới 806.875 phép so sánh và 42 ms ở mức 5.000 like (50% đã phản hồi), so với 4 ms nếu chạy theo plan riêng như lúc gõ `EXPLAIN`.

## Cờ `swiped_back` (#38)

- Thêm cột `swipes.swiped_back` cho các dòng `LIKE`: đánh dấu người nhận like đã quẹt lại người gửi hay chưa.
- `SwipeRepository.record` cập nhật cờ này ngay trong câu SQL ghi lượt quẹt: bật luôn cho lượt like mới nếu phía kia đã quẹt trước, đồng thời bật cờ trên lượt like cũ của phía kia khi mình quẹt phản hồi.
- Partial index `ix_swipes_pending_likes` trên `(target_id, created_at) WHERE action = 'LIKE' AND NOT swiped_back`: lượt like nào đã phản hồi sẽ rơi khỏi index, nên `findLikers` chỉ đọc khoảng 20 dòng bất kể tỷ lệ đã phản hồi cao tới đâu; kể cả khi dùng generic plan thì cũng chỉ phải đối chiếu khoảng 20 dòng đó.
- Nếu một lượt like và lượt phản hồi cùng commit đúng một thời điểm thì cờ có thể chưa kịp bật `true`; `findLikers` vẫn giữ điều kiện `not exists` nên trường hợp hiếm này chỉ đọc dư thêm một dòng chứ không bao giờ trả sai kết quả.

Đo ở local, cùng dữ liệu S1, 8 client, `main-phase-2` trước và sau #38:

| Lượt thích nhận vào, đã phản hồi | Trước | Sau |
|---|---|---|
| 5.000, 0% | 2.997 rps, p95 3,8 ms | 3.001 rps, p95 3,8 ms |
| 1.000, 50% | 2.005 rps, SQL 1,2 ms | 2.914 rps, SQL 0,19 ms |
| 5.000, 50% | 135 rps, p95 76 ms, SQL 55 ms | 2.043 rps, p95 5,7 ms, SQL 1,3 ms |
| 5.000, 90% | 45 rps, p95 187 ms, SQL 172 ms | 1.396 rps, p95 8,5 ms, SQL 2,3 ms |

Với database đã tồn tại trước #38, `ddl-auto=update` sẽ tự thêm cột và index nhưng các dòng like cũ vẫn giữ `swiped_back = false` (vẫn chạy đúng, chỉ chưa nhanh hơn) cho tới khi chạy cập nhật dữ liệu cũ một lần:

```sql
UPDATE swipes l SET swiped_back = true FROM swipes r
WHERE l.action = 'LIKE' AND r.swiper_id = l.target_id AND r.target_id = l.swiper_id;
```

## Phân trang bằng ID cursor (#27)

- Response bổ sung trường `next_after`: ID cuối cùng được trả ra từ danh sách sắp theo ID (nhóm `findLikers` không làm dịch chuyển con trỏ này).
- Client gửi lại con trỏ ở trang tiếp theo: `GET /recommendations?after=<next_after>`.
- `findRecommendations` thêm điều kiện `u.id > :after`, bắt đầu quét thẳng từ vị trí cursor theo khóa chính thay vì đi lại từ ID 1 đến `H`.
- `findLikers` giữ nguyên: người đã thích mình vẫn luôn hiện lên đầu bất kể ID của họ nằm ở đâu.

S1 trên Kaggle, 8 client, lần chạy 1 (`vinh/issue-27`, so sánh có cursor `after=H` và không cursor):

| Lịch sử quẹt H | Không cursor | Có cursor |
|---|---|---|
| 1.000 | 1.397 rps, p95 8,7 ms, SQL 0,73 ms | 1.734 rps, p95 6,9 ms, SQL 0,39 ms |
| 5.000 | 659 rps, p95 18 ms, SQL 3,0 ms | 1.229 rps, p95 10 ms, SQL 1,3 ms |
| 10.000 | 392 rps, p95 30 ms, SQL 5,8 ms | 887 rps, p95 14 ms, SQL 2,2 ms |
| 20.000 | 215 rps, p95 53 ms, SQL 11,6 ms | **576 rps, p95 21 ms, SQL 4,1 ms** |

Ở mức `H = 20.000`, dùng cursor **đạt cả ba chỉ tiêu NFR-P1**. Chi phí vẫn tăng nhẹ theo `H` nhưng chậm hơn nhiều (9 → 86 block khi `H` tăng từ 0 lên 20.000). Phương án này được đề xuất cho #6.

**Hành vi cần lưu ý**
- Hồ sơ đã trả về nhưng người dùng chưa quẹt sẽ bị bỏ qua ở các trang tiếp theo, chỉ hiện lại khi client quay về `after=0`.
- Khi chưa có cursor (đổi thiết bị, cài lại app), request quay về quét từ ID 1: chậm một lần đầu nhưng kết quả vẫn chính xác.
- Khi chạm cuối danh sách, API trả về trang rỗng và giữ nguyên `next_after`; gọi lại từ `0` sẽ chỉ lấy ra các hồ sơ vẫn chưa bị quẹt.
- Việc lưu cursor lâu dài ở đâu (chỉ ở phía client hay lưu thêm theo từng user trên server) là quyết định thuộc phạm vi #6.

## Cách chạy lại

Chạy S1 trên Kaggle bằng `stress_bench.ipynb`: `HL_BRANCH=vinh/issue-27`, `HL_SCENARIOS=S1`, `HL_REFS=5410f70,vinh/issue-27`, `HL_RUNS=3`. `5410f70` là commit tách nhánh của `vinh/issue-27`. S1 chỉ chạy các mức có cursor trên những commit trả về `next_after`, và chạy các mức lượt thích nhận vào ở cả hai trạng thái bật/tắt partial index.

