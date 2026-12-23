# Gửi lại tin nhắn không tạo tin trùng (#36)

Gửi lại một tin nhắn chat không được làm tin đó hiện hai lần (BR-8, FR-13, NFR-C2). Tài liệu này mô tả cách server nhận diện lượt gửi lại, lý do giữ key trong bộ nhớ thay vì lưu xuống database, cùng các số liệu đo đạc phía sau lựa chọn đó.

## Vấn đề

Một lượt gửi tin có thể đã thành công trên server nhưng response bị mất trên đường về (timeout, rớt mạng di động, app bị tắt). Phía app không phân biệt được tình huống này với lỗi gửi thất bại nên sẽ gửi lại. Nếu server không có cách nhận ra đó là lượt gửi lại, người nhận sẽ thấy hai tin nhắn giống hệt nhau.

Chỉ dựa vào nội dung là không đủ: người dùng hoàn toàn có thể cố ý nhắn "ok" hai lần liên tiếp. Vì vậy app cần gắn cho mỗi tin nhắn một mã nhận diện riêng.

## Thiết kế

**Phía client**
- Mỗi tin nhắn mới được gắn một `idempotency_key`: số nguyên 32-bit ngẫu nhiên.
- Mọi lần gửi lại của tin đó phải dùng đúng key ban đầu; tin nhắn mới phải sinh key mới.
- Chỉ tự động gửi lại tối đa trong 2 phút, quá thời gian này thì báo gửi thất bại.

**Phía server (`ChatSendKeys`)**
- Một map trong bộ nhớ `(user_id, key) → message id`, hết hạn sau 2 phút và được dọn định kỳ mỗi phút.
- `ChatService.send` giữ chỗ cho key ngay trong transaction gửi tin:
  - key chưa dùng: insert tin nhắn mới rồi gắn id của tin vào key;
  - key đã gắn với một lượt gửi commit thành công: trả lại đúng tin cũ (`201`, cùng response body), không insert thêm;
  - key đang thuộc về một lượt gửi chưa chạy xong: chờ lượt đó commit rồi trả lại tin vừa tạo (quá 30 giây thì trả `409 IDEMPOTENCY_KEY_IN_PROGRESS`);
  - dùng lại key cho nội dung khác hoặc match khác: trả `409 IDEMPOTENCY_KEY_CONFLICT`.
- Lượt gửi lại đang chờ chỉ thấy tin nhắn sau khi lượt đầu commit; nếu lượt đầu rollback thì key được nhả ra để lượt gửi lại chạy bình thường.
- Mỗi lần gửi chỉ ghi một dòng vào bảng `messages`, không có bảng lưu key.

Một số nguyên 32-bit ngẫu nhiên là đủ vì key chỉ cần không trùng theo từng user trong vòng 2 phút: với hạn mức gửi tin hiện tại (12 tin/phút, tức tối đa 24 key trong một cửa sổ 2 phút), xác suất hai key ngẫu nhiên đụng nhau chỉ khoảng 1 trên 15 triệu.

## Giới hạn

- Gửi lại sau quá 2 phút kể từ lần đầu có thể tạo tin trùng.
- Khởi động lại app (deploy, crash) sẽ xóa hết key trong bộ nhớ; lượt gửi lại vắt ngang thời điểm restart có thể tạo tin trùng.
- Key không chia sẻ giữa nhiều instance; hiện tại Heartlink chạy một instance duy nhất.

## Tại sao không dùng bảng database (#15)

Ở #15, key được lưu trong bảng `chat_idempotency_keys` trong 24 giờ. Khi đó mỗi lần gửi tin phải chạy 3 thao tác ghi trong cùng một transaction: insert key, insert tin nhắn, rồi update lại key để gắn id tin nhắn. Đo S7 ở local (chỉ thay đổi riêng phần #15), throughput gửi tin rải đều giảm từ 3.563 xuống 1.219 rps (−66%) và CPU PostgreSQL trên mỗi tin nhắn tăng khoảng 5 lần.

## Số liệu kiểm chứng

**Gửi lại tin nhắn** (`heartlink/benchmark/retry_check.py`: khởi chạy từng commit, tạo match qua API rồi đếm số dòng trong bảng `messages`)

| Kịch bản | Kỳ vọng | Baseline (`7452e03`, chưa chống trùng) | #36 (`40f668b`) |
|---|---|---|---|
| Gửi cùng một tin 2 lần | 1 | 2: trùng tin | 1 |
| 8 bản gửi đồng thời của cùng một tin | 1 | 8: trùng tin | 1 |
| 2 tin nhắn khác nhau | 2 | 2 | 2 |

Kiểm thử tự động: `Phase1ApiTests` (replay tin cũ, trả 409 khi tái sử dụng key, 8 luồng gửi đồng thời → 1 tin, gửi lỗi nhả key, gửi tin đua với hủy match), `ChatDeliverySseIntegrationTests` (replay không bắn thêm sự kiện SSE thứ hai), `ChatSendKeysTests` (hết hạn sau 2 phút, rollback, tách key theo từng user).

**Chi phí hiệu năng** (S7, Kaggle, chạy cùng phiên, median của 3 lần)

| Chỉ số | Baseline (`7452e03`) | #36 (`40f668b`) | Thay đổi |
|---|---|---|---|
| Gửi rải đều nhiều match (spread) | 1.286 rps, p95 54 ms | 1.112 rps, p95 63 ms | −13,5% rps |
| CPU PostgreSQL / tin nhắn | 0,61 ms | 0,62 ms | tương đương |
| Gửi tập trung một match (hot-match) | 342 rps, p95 104 ms | 335 rps, p95 108 ms | −2% rps |
| Polling, vi phạm S7d | đạt ngưỡng, 0 | đạt ngưỡng, 0 | tương đương |

Với bảng DB của #15, throughput gửi rải đều chỉ còn 29% so với baseline (473 so với 1.636 rps trên Kaggle); sang #36 con số này lên lại 86%. Phần chênh lệch còn lại không nằm ở database (CPU DB mỗi tin giữ nguyên).

**Cách chạy lại**
- Kiểm tra gửi lại: `python retry_check.py bench/baseline-liked-first vinh/issue-36` (Docker local).
- Đo chi phí: `stress_bench.ipynb` trên Kaggle với `HL_BRANCH=vinh/master`, `HL_REFS=bench/baseline-liked-first,vinh/issue-36`, `HL_SCENARIOS=S7`, `HL_RUNS=3`.

