# Chat text theo match

Một match đang hoạt động là một cuộc trò chuyện giữa hai người. Tin nhắn lưu trong bảng `messages`, với FK `match_id` đến `matches` và `sender_id` đến `users`. Hibernate tạo bảng theo cấu hình development hiện tại.

## Gửi tin

```http
POST /api/v1/matches/42/messages
Authorization: Bearer <access_token>
Content-Type: application/json

{ "content": "Chào bạn!", "idempotency_key": 1839204417 }
```

Response `201`:

```json
{
  "id": 124,
  "sender_id": 1,
  "content": "Chào bạn!",
  "created_at": "2026-10-28T09:00:00Z"
}
```

Nội dung không được rỗng hoặc chỉ chứa khoảng trắng, tối đa 2.000 ký tự Java. Backend lấy người gửi từ JWT. Gửi tin giữ khoá bản ghi match đến lúc transaction kết thúc; unmatch dùng cùng bản ghi nên phải chờ thao tác gửi hoàn tất hoặc ngược lại. Nếu unmatch hoàn tất trước, request gửi sau sẽ bị từ chối.

`idempotency_key` là số nguyên 32-bit ngẫu nhiên do client tạo mới cho mỗi tin và dùng lại khi gửi lại chính tin đó, bắt buộc. Backend giữ key trong bộ nhớ (theo người gửi) trong 2 phút. Trong thời gian đó, gửi lại cùng key, cùng nội dung, cùng match trả `201` với đúng tin đã lưu, không tạo tin mới. Cùng key nhưng khác nội dung hoặc khác match trả `409 IDEMPOTENCY_KEY_CONFLICT`. Gửi lại sau 2 phút hoặc sau khi app khởi động lại có thể tạo tin trùng. Chi tiết: [chat-retry-dedup.md](../../docs/phase_2/design/chat-retry-dedup.md).

## Đọc lịch sử

```http
GET /api/v1/matches/42/messages?limit=20
Authorization: Bearer <access_token>
```

```json
{
  "items": [
    { "id": 124, "sender_id": 1, "content": "Chào bạn!", "created_at": "2026-10-28T09:00:00Z" }
  ],
  "next_before": null,
  "next_after": null
}
```

- **Đọc lịch sử cũ (`before`):** Không truyền `after` để nhận tin mới trước (ID giảm dần). Truyền `before = next_before` để đọc tiếp tin cũ hơn; `next_before: null` là hết lịch sử.
- **Bắt kịp tin mới (`after` — Forward Cursor):** Truyền `after >= 0` (dùng `after=0` cho match chưa có tin) để nhận tin có `id > after` theo thứ tự ID tăng dần; lặp lại với `after = next_after` cho đến khi `next_after: null`.
- Không được truyền đồng thời `before` và `after` (`400 VALIDATION_ERROR`). `limit` mặc định 20, cho phép 1–50. Query luôn lọc theo `match_id` nên ID cursor của match khác không làm lộ tin nhắn.

## Live SSE Hint Stream & Polling Fallback (Issue #12)

```http
GET /api/v1/chat/stream
Authorization: Bearer <access_token>
Accept: text/event-stream
```

- Một kết nối SSE non-blocking (Servlet 6 `AsyncContext` + `WriteListener`) cho mỗi thành viên, phát tín hiệu `event: message.created` sau khi transaction commit tới cả người gửi (đa thiết bị) và người nhận:
  ```text
  id: 124
  event: message.created
  data: {"match_id":42,"message_id":124}
  ```
- Sự kiện SSE **chỉ là gợi ý (hint)**, không chứa nội dung tin nhắn và không thay thế PostgreSQL. Client lấy nội dung bền vững qua `GET /api/v1/matches/{matchId}/messages?after={last_seen_id}` và chống trùng theo `id` ổn định.
- Khi kết nối lại (reconnect), client khôi phục từng active match bằng forward cursor `after` riêng của match đó (không dựa duy nhất vào `Last-Event-ID`).
- Mặc định `CHAT_DELIVERY_SSE_ENABLED=false` (trả `503 CHAT_STREAM_DISABLED` + `Retry-After: 60`); khi đạt giới hạn kết nối toàn cục trả `503 SERVICE_BUSY` + `Retry-After: 5`. Client chuyển về polling fallback cho đến khi có thể kết nối lại.

Cả các API đọc/gửi và stream đều yêu cầu JWT và người dùng tồn tại. Người ngoài match nhận `403 MATCH_FORBIDDEN`; thành viên của match đã huỷ hoặc match không tồn tại nhận `404 MATCH_NOT_FOUND`. Huỷ match giữ lịch sử trong DB nhưng chặn gửi/đọc mới. Request đọc đã được chấp nhận trước khi unmatch có thể vẫn hoàn tất.

Chưa có đọc/đã xem, sửa/xoá tin hoặc gửi ảnh. Client hiển thị nội dung dưới dạng text, không render thành HTML.

## Kiểm tra

Chạy trong `heartlink/`, dùng riêng PostgreSQL test (cổng 55432):

```bash
docker compose -f docker-compose.test.yml up -d --wait
HEARTLINK_DB_TESTS=true ./mvnw -Dtest=Phase1ApiTests test
docker compose -f docker-compose.test.yml stop
```

Các ca chat kiểm tra JWT, nội dung và phân trang, lưu tin hai chiều, chặn người ngoài/cursor chéo match, giữ dữ liệu nhưng chặn truy cập sau unmatch, và gửi lại theo `idempotency_key` (trả lại tin gốc, xung đột, gửi đồng thời, rollback, xoá key hết hạn).
