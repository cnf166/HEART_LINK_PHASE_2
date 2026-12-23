# Heartlink Phase 2: Thiết kế Kỹ thuật Chiến lược Gửi và Đọc Chat (Issue #12)

**Trạng thái:** Thiết kế kỹ thuật Phase 2, thuộc dạng **QUYẾT ĐỊNH KỸ THUẬT TẠM THỜI (PROVISIONAL ENGINEERING DECISION)** (chờ xác minh benchmark Kaggle ở Issue #18).
**Issue:** [#12: `[Performance] Implement the measured chat delivery/read strategy`](https://github.com/cnf166/HEART_LINK_PHASE_2/issues/12)
**Nhánh gốc và SHA:** `main-phase-2` @ `d374cacd149aa435c4a3965839ea417235f53bb2` (đã merge PR #31)
**Thiết kế và bàn giao đầu vào:** [Thiết kế Issue #11](../benchmark/issue-11-chat-delivery-design.md) · [Bàn giao chạy đo Issue #11](../benchmark/issue-11-execution-handoff.md) · [GLOSSARY.md](../../../GLOSSARY.md)
**ADR:** [0001-chat-delivery-sse-hints-with-postgres-cursor.md](../../adr/0001-chat-delivery-sse-hints-with-postgres-cursor.md) · [0002-servlet-non-blocking-sse-transport.md](../../adr/0002-servlet-non-blocking-sse-transport.md)

> [!WARNING]
> **Giới hạn bằng chứng: Quyết định kỹ thuật tạm thời (chưa có benchmark hậu thuẫn)**
> Issue #11 đã đóng và mã thử nghiệm đã merge qua PR #31, **nhưng toàn bộ ma trận đo hiệu năng trên Kaggle chưa bao giờ được chạy.** Chưa có số liệu thô nào trên môi trường Kaggle 4-vCPU / 32-GB cho Option A, Option B hay Option C. Tài liệu này ghi lại một **quyết định kỹ thuật tạm thời** dựa trên kiến trúc, đường đi SQL đã kiểm chứng và đọc mã nguồn thực tế. **Không tuyên bố bất kỳ mục tiêu hiệu năng nào đã đo hoặc đã đạt** (gồm Message Visibility Latency p95 ≤ 2 s, lượt đọc DB lúc rảnh ≤ 100 reads/s trên 1,000 chats, khoảng dư CPU/bộ nhớ, hay tác động lên độ trễ recommendation/swipe dưới tải hỗn hợp). Xác nhận thực nghiệm vẫn phụ thuộc vào Issue #18.

---

## 1. Kiến trúc hiện tại, phạm vi repository và đánh giá Issue #11

### 1.1 Phạm vi repository (chỉ có hợp đồng backend)

Kiểm tra kho mã nguồn cho thấy **không có mã nguồn frontend hay mobile client nào** trong `cnf166/HEART_LINK_PHASE_2`. Repository gồm ba phần chính:
- Backend đơn instance viết bằng Java 21 / Spring Boot 4.1.1 / PostgreSQL 16 trong `heartlink/`.
- Đặc tả API và tài liệu: [openapi.yaml](../../../heartlink/openapi.yaml) và [chat.md](../../../heartlink/docs/chat.md).
- Các driver benchmark bằng Python và k6 trong `heartlink/benchmark/`.

Bởi vậy, Issue #12 bàn giao **giao diện HTTP/SSE cho production ở phía backend, module phát SSE đã gia cố, cơ chế cờ bật/tắt và hoàn tác, cập nhật OpenAPI/tài liệu, bộ test tự động PostgreSQL 16 + SSE, cùng ADR**. Các phần phía client như **Reconnect Recovery**, **Client-Visible Deduplication** và cơ chế lùi về polling được mô tả tại đây dưới dạng hợp đồng bắt buộc cho client và được kiểm thử với backend bằng bộ test tích hợp cùng async benchmark driver.

### 1.2 Các module production và thử nghiệm Issue #11 trên `main-phase-2` (`d374cac`)

| Tệp mã nguồn | Vai trò hiện tại | Chi tiết đã kiểm chứng trong mã nguồn |
|---|---|---|
| [ChatController.java](../../../heartlink/src/main/java/com/example/heartlink/chat/ChatController.java) | Adapter HTTP production (`/api/v1/matches/{matchId}/messages`) | `POST` giới hạn tốc độ bằng `@RateLimited(RateLimitAction.SEND_MESSAGE)`. `GET` mới hỗ trợ **Backward Cursor** (`before`, `limit`), trả về `MessagePageResponse(items, next_before)`. |
| [ChatService.java](../../../heartlink/src/main/java/com/example/heartlink/chat/ChatService.java) | Module nghiệp vụ chat lõi | `send()` khóa dòng match bằng `PESSIMISTIC_WRITE` (`findByIdForMessage`), chèn `Message` bất biến và phát sự kiện `MessageCreated(matchId, messageId, recipientId)`. `listExperimental()` đã cài **Forward Cursor** thuần PostgreSQL (`after >= 0`, ID tăng dần, `next_after`) và từ chối khi gửi đồng thời `before` + `after`. |
| [Message.java](../../../heartlink/src/main/java/com/example/heartlink/entity/Message.java) và [MessageRepository.java](../../../heartlink/src/main/java/com/example/heartlink/repository/MessageRepository.java) | Lưu trữ bền vững và adapter truy vấn | Có index ghép `idx_messages_match_id (match_id, id)`. Repository đã có sẵn `findByMatchIdOrderByIdDesc`, `findByMatchIdAndIdLessThanOrderByIdDesc` và `findByMatchIdAndIdGreaterThanOrderByIdAsc`. |
| [ChatExperimentController.java](../../../heartlink/src/main/java/com/example/heartlink/chat/experimental/ChatExperimentController.java), [ChatExperimentStreamController.java](../../../heartlink/src/main/java/com/example/heartlink/chat/experimental/ChatExperimentStreamController.java), [ChatHintStream.java](../../../heartlink/src/main/java/com/example/heartlink/chat/experimental/ChatHintStream.java) | Các module thử nghiệm Issue #11 (`app.chat-experiment.mode=disabled`) | Tắt mặc định. Khi bật sẽ mở `/api/v1/experimental/matches/{matchId}/messages` và `/api/v1/experimental/chat/stream`. Commit `3aa9ffe` đã sửa lỗi đóng emitter lúc tắt máy khi có tranh chấp khóa. |
| [NotificationStream.java](../../../heartlink/src/main/java/com/example/heartlink/notification/NotificationStream.java) và [NotificationController.java](../../../heartlink/src/main/java/com/example/heartlink/notification/NotificationController.java) | SSE thông báo tạo match (`GET /api/v1/notifications/stream`) | Luồng `match.created` độc lập. Ghi rõ hỗ trợ đa thiết bị và đóng kết nối khi hết hạn JWT. Issue #12 không đụng tới phần này. |
| [DatabaseAdmissionInterceptor.java](../../../heartlink/src/main/java/com/example/heartlink/common/admission/DatabaseAdmissionInterceptor.java) | Cổng kiểm soát quá tải DB | Cài đặt `AsyncHandlerInterceptor`; trả lease truy cập DB trong `afterConcurrentHandlingStarted()` để kết nối SSE sống lâu **không** chiếm slot admission DB. |
| [RateLimitConfig.java](../../../heartlink/src/main/java/com/example/heartlink/common/ratelimit/RateLimitConfig.java) | Bộ giới hạn ghi trong bộ nhớ | Chỉ chặn `/api/v1/swipes` và `POST /api/v1/matches/*/messages` (`SEND_MESSAGE`). `GET /messages` và các endpoint SSE không chịu giới hạn tốc độ ghi. |

### 1.3 Các lỗ hổng production tìm thấy ở bản mẫu `ChatHintStream` của Issue #11

Khi đối chiếu Option C với mã nguồn thật của [ChatHintStream.java](../../../heartlink/src/main/java/com/example/heartlink/chat/experimental/ChatHintStream.java), có 5 điểm yếu cần xử lý trước khi đưa lên production:

1. **Bộ điều phối chặn I/O dùng chung 2 luồng (head-of-line blocking):** `ChatHintStream` dùng `sseDispatchThreads=2` chung một hàng đợi `LinkedBlockingQueue` kích thước 4,096. Do `SseEmitter.send()` ghi Servlet I/O dạng chặn (blocking) trong lúc giữ `connection.sendLock`, **chỉ cần 2 client bị treo là khóa cứng cả 2 luồng**, làm đầy hàng đợi chung và làm rơi **SSE Hints** của mọi **Member** khỏe mạnh khác.
2. **Số kết nối tăng không giới hạn:** `connections` không có trần theo từng **Member** cũng như trần toàn instance. Bão reconnect hoặc client xấu có thể làm cạn bảng `maxConnections=8192` của Tomcat hoặc tràn JVM heap.
3. **Chỉ phát cho người nhận nên mất đồng bộ đa thiết bị:** `MessageCreated` chỉ mang `recipientUserId`. Khi một **Member** đăng nhập trên 2 tab hoặc 2 thiết bị, thiết bị thứ hai không nhận được hint trực tiếp lúc thiết bị thứ nhất gửi tin (lệch với hợp đồng đa thiết bị của `NotificationController`).
4. **Thiếu hợp đồng HTTP rõ ràng khi rollback:** `@ConditionalOnProperty` gỡ hẳn bean controller lúc tắt tính năng, khiến Spring MVC trả `404 Not Found` chung chung thay vì tín hiệu hạ cấp có chủ đích (`503` + `Retry-After`) để client lùi về polling.
5. **Ràng buộc ở bài test cô lập của Issue #11:** [ChatExperimentDisabledTests.java](../../../heartlink/src/test/java/com/example/heartlink/chat/experimental/ChatExperimentDisabledTests.java#L91) hiện kiểm tra `jsonPath("$.next_after").doesNotExist()` trên `GET /api/v1/matches/{matchId}/messages`. Khi đưa `next_after` thành trường nullable luôn có mặt trong JSON, cần cập nhật kỳ vọng test này mà vẫn giữ các đường dẫn thử nghiệm không được đăng ký theo mặc định.

---

## 2. Đánh giá chiến lược, chi phí SQL đã kiểm chứng và lựa chọn tạm thời

### 2.1 Đường chạy SQL đã kiểm chứng (qua đọc mã nguồn)

Kiểm tra [ChatService.java](../../../heartlink/src/main/java/com/example/heartlink/chat/ChatService.java), [Match.java](../../../heartlink/src/main/java/com/example/heartlink/entity/Match.java), [Message.java](../../../heartlink/src/main/java/com/example/heartlink/entity/Message.java), [MessageResponse.java](../../../heartlink/src/main/java/com/example/heartlink/chat/dto/MessageResponse.java) và [application.properties](../../../heartlink/src/main/resources/application.properties) (`spring.jpa.open-in-view=false`, `FetchType.LAZY` trên `Match.userA`, `Match.userB`, `Message.match` và `Message.sender`) xác định chính xác các câu SQL chạy theo từng request:

1. **Mỗi lần gọi `GET /api/v1/matches/{matchId}/messages`** (cả Option A `before == null` lẫn Option B `after != null`) mở **1 read-only transaction** (1 lần mượn kết nối HikariCP) và chạy **3 câu SQL `SELECT`**:
   - **SQL #1:** `users.existsById(userId)`, 1 lần tra cứu khóa chính trên `users`.
   - **SQL #2:** `matches.findById(matchId)`, 1 lần tra cứu khóa chính trên `matches` (`match.getUserA().getId()` và `match.getUserB().getId()` đọc khóa ngoại từ proxy LAZY nên không phát sinh truy vấn phụ).
   - **SQL #3:** Quét dải tin nhắn trên index ghép `idx_messages_match_id (match_id, id)`:
     - Option A (`before == null`): `WHERE match_id = ? ORDER BY id DESC FETCH FIRST (limit + 1) ROWS ONLY`, đọc tới 21 dòng (tuần tự hóa 20 dòng) ngay cả khi không có tin mới.
     - Option B (`after != null`): `WHERE match_id = ? AND id > ? ORDER BY id ASC FETCH FIRST (limit + 1) ROWS ONLY`, trả 0 dòng tin nhắn khi rảnh, **nhưng vẫn chạy đủ cả 3 câu SQL `SELECT` và vẫn mượn một kết nối HikariCP**.
   - `MessageResponse.from(message)` gọi `message.getSender().getId()` trên proxy LAZY `User` (cột khóa ngoại đã đọc sẵn trên `messages`), phát sinh **0 truy vấn N+1**.
2. **Mỗi lần đăng ký `GET /api/v1/chat/stream`** mở **1 read-only transaction ngắn** chạy **1 câu SQL `SELECT`** (`users.existsById(userId)`) đúng một lần lúc mở stream (giới hạn bởi vòng đời JWT, mặc định `3600 s`), rồi trả ngay kết nối DB cùng admission lease trước khi chuyển sang Servlet async streaming. Lúc kết nối đang mở và không có tin mới, có **0 câu SQL `SELECT`** chạy (chỉ gửi khung comment SSE `:heartbeat` trong bộ nhớ mỗi 15 s).

### 2.2 Ước tính tải lúc rảnh theo phân tích (1,000 chat rảnh ở chu kỳ poll 2.0 s)

> [!NOTE]
> Bảng dưới đây chỉ là **ước tính phân tích** suy ra từ đường chạy SQL đã kiểm chứng ở trên, **không phải kết quả đo benchmark**.

| Chỉ số (1,000 chat rảnh, chu kỳ 2.0 s) | Option A: Polling hiện tại (`before=null`, `limit=20`, $H \ge 21$) | Option B: Forward Cursor thuần PostgreSQL (`after=last_id`) | Option C: Chat Hint Stream + Forward Cursor (đang kết nối, rảnh) | Option C chế độ hạ cấp / Poll dự phòng (chu kỳ 60 s nếu bật) |
|---|---|---|---|---|
| **Số HTTP poll logic / giây** *(ước tính)* | ~500 req/s | ~500 req/s | **0 req/s** | ~16.7 req/s |
| **Số read-only DB transaction / giây** *(ước tính)* | ~500 tx/s | ~500 tx/s | **0 tx/s** *(+ ~0.28/s xác thực lúc mở stream chia đều theo JWT 3,600 s)* | ~16.7 tx/s |
| **Tổng số câu SQL `SELECT` / giây** *(ước tính)* | **~1,500 SQL/s** (500 `users` + 500 `matches` + 500 `messages`) | **~1,500 SQL/s** (500 `users` + 500 `matches` + 500 `messages`) | **0 SQL/s** *(+ ~0.28/s xác thực lúc mở stream chia đều)* | ~50 SQL/s |
| **Số dòng tin nhắn đọc ra / giây** *(ước tính)* | Tới ~10,500 rows/s (10,000 dòng tuần tự hóa) | 0 dòng tin nhắn/s *(vẫn còn 1,000 lượt tra khóa chính/s trên `users`+`matches` + 500 lần dò index)* | **0 rows/s** | 0 dòng tin nhắn/s |
| **So với mục tiêu `≤ 100 idle DB reads/s per 1,000 chats`** *(chỉ là phân tích)* | Vượt **5×** (poll logic) / **15×** (số câu SQL) | Vượt **5×** (poll logic) / **15×** (số câu SQL) | Tương thích về mặt phân tích *(chưa đo; cần kiểm chứng ở Issue #18)* | Phân tích dưới 100/s *(chưa đo)* |

### 2.3 Đánh giá đánh đổi theo nhiều tiêu chí

| Tiêu chí | Option A: Polling hiện tại | Option B: Cursor Polling thuần PostgreSQL | Option C: Chat Hint Stream + Forward Cursor *(Lựa chọn tạm thời)* |
|---|---|---|---|
| **Tải database lúc rảnh** | Cao (~500 poll logic/s, ~1,500 SQL/s, ~10,500 dòng tin nhắn/s trên 1,000 chat). | Vẫn cao (~500 poll logic/s, ~1,500 SQL/s trên 1,000 chat); chỉ giảm dung lượng dòng trả về. | Về mặt phân tích ~0 lượt đọc DB lúc rảnh khi đang kết nối; chỉ đọc DB khi có tin thật, lúc xác thực subscribe và lúc bắt kịp sau reconnect. |
| **Độ trễ hiển thị tin nhắn** | Bị chặn dưới bởi chu kỳ poll (~0-2 s + độ trễ HTTP/DB); không nhanh hơn nhịp polling. | Cùng sàn độ trễ chu kỳ poll (~0-2 s + độ trễ HTTP/DB). | Đẩy hint `AFTER_COMMIT` + 1 lượt đọc `after` qua index; bỏ qua thời gian chờ nhịp 2 s khi đang kết nối. *(Chưa đo p95 thực tế.)* |
| **Tài nguyên DB và JVM** | Tốn CPU PostgreSQL, tranh chấp HikariCP, tốn GC khi tuần tự hóa JSON lại lịch sử cũ không đổi. | Giảm I/O dòng và JSON hơn Option A, nhưng chi phí HikariCP và câu SQL xác thực vẫn y hệt. | Đổi tải DB/HikariCP định kỳ lấy mức tiêu thụ JVM heap, file descriptor của socket và timer heartbeat ổn định. *(Chưa đo CPU/heap thực tế.)* |
| **Chi phí kết nối mở** | Chỉ dùng kết nối HTTP ngắn hạn. | Chỉ dùng kết nối HTTP ngắn hạn. | 1 kết nối HTTP/SSE sống lâu cho mỗi thiết bị đang mở (bị chặn bởi trần 5 kết nối/Member và trần toàn cục 2000, thấp hơn nhiều so với `maxConnections=8192` của Tomcat). |
| **Hành vi với client chậm** | Cô lập theo từng request ngắn; write timeout của Tomcat chặn trần mỗi request. | Cô lập theo từng request ngắn. | **Điểm rủi ro lớn nhất:** `SseEmitter.send()` dùng Servlet I/O dạng chặn; cần gộp hint theo kết nối, ghi không chặn theo `isReady()`, watchdog phát hiện treo và đóng kết nối (§5). |
| **Độ tin cậy khi reconnect** | Không giữ trạng thái; gọi lại `GET` lấy trang mới nhất (vẫn có thể sót nếu hơn `limit` tin đến trong một đợt). | Bắt kịp đầy đủ bằng cursor `after`, không sót tin. | Độ đầy đủ giống hệt Option B vì **SSE Hints** không bền vững và **Reconnect Recovery** luôn đọc PostgreSQL qua **Forward Cursor** của từng match. |
| **Giới hạn đơn instance** | Mở rộng ngang được ngay, server không giữ trạng thái. | Mở rộng ngang được ngay, server không giữ trạng thái. | **Chỉ chạy một instance:** bảng quản lý kết nối trong bộ nhớ không phân tán hint sang nhiều JVM (đúng phạm vi Phase 2; Redis/broker nằm ngoài phạm vi). |
| **Độ phức tạp vận hành** | Thấp nhất. | Thấp (chỉ bổ sung cursor). | Trung bình (vòng đời SSE, giới hạn kết nối, watchdog, header tắt đệm reverse-proxy, công tắc rollback `503`). |

### 2.4 Lý do chọn tạm thời Option C

**Tạm chọn Option C** (**Chat Hint Stream** phát **SSE Hints** tạm thời `{match_id, message_id}` sau commit + bắt kịp bằng PostgreSQL **Forward Cursor** + lùi về polling khi cần):
- Cả Option A lẫn Option B theo tính toán đều tạo **~500 poll logic/s (~1,500 câu SQL `SELECT`/s)** trên 1,000 chat rảnh ở chu kỳ 2 giây, về cấu trúc không đạt mục tiêu `≤ 100 idle DB reads/s per 1,000 chats` dù có trả về 0 dòng tin nhắn.
- Option C bao hàm sẵn **Forward Cursor** của Option B làm cơ chế duy nhất cho cả bắt kịp tin mới lẫn polling dự phòng, giữ PostgreSQL là nguồn dữ liệu chuẩn duy nhất trong khi triệt tiêu lượt poll lúc rảnh.
- Do ma trận benchmark Kaggle chưa chạy, đây là quyết định **tạm thời**, phát hành ở trạng thái tắt mặc định **`CHAT_DELIVERY_SSE_ENABLED=false`**, và đảo ngược được qua cấu hình mà không sửa schema hay phá hợp đồng client.

---

## 3. Kiến trúc Deep-Module và các Seam (`/codebase-design`)

Theo nguyên tắc `/codebase-design`, logic gửi chat production được gom sau các **Interface** hẹp tại những **Seam** rõ ràng, còn gói thử nghiệm của Issue #11 giữ nguyên tách biệt cho tới hết Issue #18.

```text
heartlink/src/main/java/com/example/heartlink/chat/
├── ChatController.java                        # HTTP Adapter: POST/GET /api/v1/matches/{matchId}/messages (before & after)
├── ChatService.java                           # Core Business Module: auth, PESSIMISTIC_WRITE send, backward/forward queries
├── dto/
│   ├── MessagePageResponse.java               # (items, next_before, next_after) - additive nullable next_after
│   ├── MessageResponse.java                   # (id, sender_id, content, created_at)
│   └── SendMessageRequest.java                # (content)
├── delivery/                                  # Gói delivery production mới cho Issue #12 (app.chat-delivery.*)
│   ├── ChatDeliveryProperties.java            # Immutable @ConfigurationProperties("app.chat-delivery") + kiểm tra lúc khởi động
│   ├── ChatDeliveryConfig.java                # Module đấu nối + chặn xung đột cấu hình với app.chat-experiment.mode=sse
│   ├── ChatMessageCommitted.java              # Sự kiện miền: (matchId, messageId, senderUserId, recipientUserId)
│   ├── ChatStreamController.java              # HTTP Adapter: GET /api/v1/chat/stream (503 CHAT_STREAM_DISABLED khi tắt)
│   ├── ChatStreamRegistry.java                # DEEP MODULE: trần theo user/toàn cục, gộp hint, xả không chặn, watchdog
│   ├── NonBlockingStreamChannel.java          # Internal Seam (2 adapter: Servlet 6 WriteListener + fake kiểm thử)
│   └── ServletNonBlockingStreamChannel.java   # Servlet 6 AsyncContext + ServletOutputStream.setWriteListener + AsyncListener
└── experimental/                              # gói thử nghiệm Issue #11 (mặc định app.chat-experiment.mode=disabled)
    ├── ChatExperimentConfig.java
    ├── ChatExperimentController.java
    ├── ChatExperimentProperties.java
    ├── ChatExperimentStreamController.java
    ├── ChatHintStream.java
    ├── ExperimentalMessagePageResponse.java
    └── MessageCreated.java
```

### 3.1 Danh mục Module, Interface, Seam và Adapter

| Module | Vai trò | Giao diện (Interface) và phần cài đặt ẩn bên trong |
|---|---|---|
| `ChatStreamRegistry` | **Deep Module** | **Interface:** `void subscribe(long userId, Instant expiresAt, Supplier<NonBlockingStreamChannel> channelSupplier)`, `void onMessageCommitted(ChatMessageCommitted event)`, `void heartbeatAndSweep()`, `void shutdown()`, kèm các bộ đếm chỉ đọc (`activeConnectionCount()`, `evictedOverflowCount()`, `evictedStalledCount()`, `evictedCapacityCount()`). **Ẩn bên trong:** loại kết nối cũ nhất theo FIFO cho từng **Member**, chặn trần mở socket toàn cục (`openSocketCount`), bản đồ gộp hint giới hạn theo từng kết nối, luồng xả không chặn kiểm tra `isReady()` theo hạn mức khung mỗi callback, đóng kết nối yêu cầu đồng bộ lại khi tràn, watchdog phát hiện treo và đóng kết nối khi JWT hết hạn. |
| `NonBlockingStreamChannel` | **Seam** (Nội bộ) | Giao diện truyền tải không chặn tối giản (`start(Callbacks, long timeoutMs)`, `isReady()`, `write(byte[])`, `flush()`, `complete(boolean backpressured)`, `scheduleContinuation(Runnable)`). **Hai Adapter thật:** (1) `ServletNonBlockingStreamChannel` bọc Servlet 6 `AsyncContext` + `ServletOutputStream.setWriteListener()` + `AsyncListener`; (2) adapter giả lập luồng ghi điều khiển được cho unit test để mô phỏng client chậm bị backpressure (`isReady() == false`), race mất đánh thức và tràn bộ đệm. |
| `Clock` và `LongSupplier` (`nanoTimeSource`) | **Seams** | Bean `Clock` sẵn có dùng kiểm tra hạn JWT; nguồn thời gian đơn điệu `LongSupplier` (`System::nanoTime` trên production, đồng hồ giả trong test) dùng đo thời gian bị backpressure mà không lệch khi đồng hồ hệ thống nhảy. |
| `ChatStreamController` | **Adapter** (HTTP Seam) | Luôn gắn tại `GET /api/v1/chat/stream`. Kiểm tra `properties.sseEnabled()` trước: khi `false`, ghi `503 Service Unavailable` (`CHAT_STREAM_DISABLED` + `Retry-After`) mà không chạm PostgreSQL; khi `true`, kiểm tra người dùng hoạt động bằng `chat.requireActiveUser(userId)`, mở `AsyncContext`, đăng ký `ServletNonBlockingStreamChannel` và trả `void` (để `DatabaseAdmissionInterceptor.afterCompletion()` trả ngay lease admission DB). |
| `ChatController` | **Adapter** (HTTP Seam) | Mở rộng bổ sung trên `GET /api/v1/matches/{matchId}/messages` với `@RequestParam(required = false) Long after`, chuyển tiếp sang `ChatService.list(userId, matchId, limit, before, after)`. |
| `ChatDeliveryProperties` và `ChatDeliveryConfig` | **Configuration & Wiring Modules** | Ràng buộc `app.chat-delivery.*` và kiểm tra biên ngay khi khởi động. Cài **bộ chặn loại trừ lẫn nhau lúc khởi động**: từ chối khởi chạy (`IllegalStateException`) nếu bật cùng lúc `app.chat-delivery.sse-enabled=true` và `app.chat-experiment.mode=sse`. |

**Phép thử xóa bỏ (deletion test):** Nếu xóa `ChatStreamRegistry`, toàn bộ logic loại kết nối vượt trần, gộp hint theo kết nối, xả khung không chặn theo `isReady()`, đóng khi tràn, loại kết nối treo và dọn dẹp vòng đời sẽ tràn ra khắp các controller và listener. Giữ `NonBlockingStreamChannel` ở mức package-private tránh rò rỉ kiểu dữ liệu Servlet ra ngoài `chat.delivery`, đồng thời giúp bài test backpressure nhiều client chậm chạy tất định 100%.

### 3.2 Ngăn phát trùng hint giữa chế độ production và thử nghiệm

- `ChatService.send()` phát `ChatMessageCommitted(matchId, messageId, senderId, recipientId)` trong hàm `@Transactional`.
- Để giữ nguyên hành vi thử nghiệm của Issue #11 (`ChatHintStream` nghe `MessageCreated`), `ChatService.send()` chỉ kích hoạt `ChatHintStream` khi `ChatExperimentProperties.mode() == Mode.SSE` (hoặc `ChatHintStream` đăng ký nghe `MessageCreated` còn `ChatStreamRegistry` nghe `ChatMessageCommitted`), **và** `ChatDeliveryConfig` dừng lỗi ngay lúc khởi động nếu `app.chat-delivery.sse-enabled=true` đi cùng `app.chat-experiment.mode=sse`.
- Kết quả: dưới mọi cấu hình hợp lệ, trong JVM chỉ tồn tại tối đa **1** module phát SSE, không bao giờ phát trùng hint hay chạy song song hai registry stream.

---

## 4. Hợp đồng giao diện HTTP và SSE cho production

### 4.1 Đọc tin nhắn: `GET /api/v1/matches/{matchId}/messages`

Đưa nguyên vẹn ngữ nghĩa **Forward Cursor** đã kiểm chứng trong [ChatService.java](../../../heartlink/src/main/java/com/example/heartlink/chat/ChatService.java#L65-L84) và [ChatCursorApiTests.java](../../../heartlink/src/test/java/com/example/heartlink/chat/experimental/ChatCursorApiTests.java) lên endpoint production, đồng thời giữ nguyên ngữ nghĩa **Backward Cursor**.

**Tham số query:**

| Tham số | Kiểu | Mặc định | Quy tắc |
|---|---|---|---|
| `limit` | `int` | `20` | `1 <= limit <= 50`; sai trả `400 VALIDATION_ERROR`. |
| `before` | `Long` (tùy chọn) | `null` | `before >= 1`; không dùng chung với `after`. |
| `after` | `Long` (tùy chọn) | `null` | `after >= 0` (`after=0` dùng thống nhất cho match rỗng $H = 0$ và quét tiến từ đầu); không dùng chung với `before`. |

**Ngữ nghĩa cursor chính xác (đối chiếu với mã nguồn Issue #11):**

| Chế độ gọi | Truy vấn SQL và thứ tự | Lookahead | `next_before` | `next_after` |
|---|---|---|---|---|
| **Tải đầu / làm mới kiểu cũ** (`before == null`, `after == null`) | `WHERE match_id = ? ORDER BY id DESC` (`limit + 1` dòng) | `rows.size() > limit` | `items.getLast().id()` nếu còn tin cũ hơn, không thì `null` | `null` |
| **Trang lịch sử cũ** (`before >= 1`, `after == null`) | `WHERE match_id = ? AND id < :before ORDER BY id DESC` (`limit + 1` dòng) | `rows.size() > limit` | `items.getLast().id()` nếu còn tin cũ hơn, không thì `null` | `null` |
| **Trang bắt kịp tin mới** (`after >= 0`, `before == null`) | `WHERE match_id = ? AND id > :after ORDER BY id ASC` (`limit + 1` dòng) | `rows.size() > limit` | `null` | `items.getLast().id()` nếu còn tin mới hơn, không thì `null` |
| **Truyền cả hai** (`before != null && after != null`) | *Không chạy SQL (chặn trước DB)* | - | HTTP `400 VALIDATION_ERROR` (`"Cannot specify both before and after cursors"`) | - |

**Nội dung phản hồi (`200 OK`, `MessagePageResponse`):**

```json
{
  "items": [
    {
      "id": 125,
      "sender_id": 1,
      "content": "Hello!",
      "created_at": "2026-12-21T00:00:00Z"
    }
  ],
  "next_before": null,
  "next_after": 125
}
```

- `next_after` **luôn được tuần tự hóa** thành trường JSON có thể `null` (`null` trên các trang đọc lùi và trang cuối của đọc tiến), khớp hoàn toàn với `ExperimentalMessagePageResponse` của Issue #11.
- Client cũ chỉ dùng `before` vẫn đọc `items` và `next_before` bình thường (trường JSON bổ sung không gây phá vỡ).
- Các mã lỗi giữ nguyên: `400 VALIDATION_ERROR`, `401 UNAUTHENTICATED` / `USER_NOT_FOUND`, `403 MATCH_FORBIDDEN`, `404 MATCH_NOT_FOUND` (gồm cả match đã hủy).

### 4.2 Luồng chat hint cho production: `GET /api/v1/chat/stream`

- **Xác thực:** `Authorization: Bearer <access_token>` (dùng chung `JwtAuthFilter` với `/api/v1/notifications/stream`).
- **Header phản hồi (`200 OK`):**
  - `Content-Type: text/event-stream`
  - `Cache-Control: no-cache, no-transform`
  - `X-Accel-Buffering: no`
- **Vòng đời stream và các khung dữ liệu:**
  1. **Khi kết nối:** Server gửi comment SSE ban đầu `:connected` kèm `retry: 3000`.
  2. **Khi tin nhắn commit (`AFTER_COMMIT`):** Server phát **SSE Hint** tạm thời tới các stream đang mở của **cả hai** thành viên (`senderUserId` và `recipientUserId`):
     ```text
     id: 125
     event: message.created
     data: {"match_id":42,"message_id":125}
     ```
     - **Tuyệt đối không đặt nội dung tin nhắn, chữ người gửi hay dữ liệu cá nhân (PII)** vào khung SSE.
     - Event ID là `message.id` ổn định đã commit (chỉ để quan sát/gỡ lỗi, **không** phải token phát lại phía server).
  3. **Heartbeat:** Mỗi `15000 ms` (cấu hình được), server gửi comment `:heartbeat` để giữ kết nối qua proxy và phát hiện socket TCP đã đứt.
  4. **Hết hạn JWT:** Timeout của `AsyncContext` đặt bằng `Duration.between(clock.instant(), expiresAt).toMillis()`; token hết hạn bị từ chối ngay (`401 UNAUTHENTICATED`), còn kết nối đang mở sẽ đóng khi `clock.instant() >= expiresAt`.
  5. **Server không phát lại theo `Last-Event-ID`:** Mọi header `Last-Event-ID` gửi lên khi reconnect đều bị bỏ qua; **Reconnect Recovery** luôn truy vấn PostgreSQL cho từng active match bằng **Forward Cursor** riêng của match đó.

**Phản hồi lỗi và hạ cấp trên `GET /api/v1/chat/stream`:**

| Điều kiện | HTTP Status | Mã lỗi (`ApiError`) | Header | Hành động của client |
|---|---|---|---|---|
| `app.chat-delivery.sse-enabled=false` | `503 Service Unavailable` | `CHAT_STREAM_DISABLED` | `Retry-After: 60` (cấu hình được) | Chuyển sang polling dự phòng (cursor `after`, hoặc `before` cho client cũ); không thử mở lại stream sớm hơn `Retry-After`. |
| Chạm trần toàn cục (`maxTotalConnections`) | `503 Service Unavailable` | `SERVICE_BUSY` | `Retry-After: 5` | Tạm lùi về polling; thử kết nối lại kèm jitter sau `Retry-After`. |
| Thiếu/sai/hết hạn JWT hoặc user đã xóa | `401 Unauthorized` | `UNAUTHENTICATED` / `USER_NOT_FOUND` | - | Làm mới JWT qua `/api/v1/auth/refresh`, rồi kết nối lại và chạy **Reconnect Recovery**. |
| `DatabaseAdmission` bão hòa lúc subscribe | `503 Service Unavailable` | `SERVICE_BUSY` | `Retry-After: 1` | Giãn nhịp rồi thử lại subscribe; lùi về polling nếu lặp lại nhiều lần. |

### 4.3 Cập nhật tài liệu cần có khi cài đặt Issue #12

- [heartlink/openapi.yaml](../../../heartlink/openapi.yaml): Bổ sung tham số tùy chọn `after`, trường `next_after` trên `MessagePageResponse`, lỗi `400` khi gửi cả hai cursor, và endpoint mới `GET /api/v1/chat/stream` kèm các phản hồi `200`, `401`, `503` (`CHAT_STREAM_DISABLED` / `SERVICE_BUSY`).
- [heartlink/docs/chat.md](../../../heartlink/docs/chat.md): Ghi lại cách bắt kịp bằng forward cursor, giao thức hint thuần `/api/v1/chat/stream`, hành vi đa thiết bị, phục hồi khi reconnect và lùi về polling.

---

## 5. Gia cố cho Production: Giới hạn kết nối, thiết kế cho client chậm và các biên còn lại

### 5.1 Giới hạn kết nối cấu hình được (`ChatDeliveryProperties`)

| Thuộc tính | Biến môi trường | Mặc định | Hành vi khi chạm ngưỡng |
|---|---|---|---|
| `app.chat-delivery.sse-enabled` | `CHAT_DELIVERY_SSE_ENABLED` | `false` | Trả `503 CHAT_STREAM_DISABLED` + `Retry-After: 60`; không đăng ký bean `ChatStreamRegistry`; không giữ kết nối SSE hay phát hint. |
| `app.chat-delivery.sse-disabled-retry-after-seconds` | `CHAT_DELIVERY_SSE_DISABLED_RETRY_AFTER_S` | `60` | Giá trị header `Retry-After` khi `sse-enabled=false`. |
| `app.chat-delivery.sse-max-connections-per-user` | `CHAT_DELIVERY_SSE_MAX_CONN_PER_USER` | `5` | **Loại kết nối cũ nhất:** xóa và đóng nguyên tử các stream cũ nhất của đúng `userId` đó để một lần reconnect hợp lệ sau khi rớt mạng di động luôn thành công mà không kẹt slot. |
| `app.chat-delivery.sse-max-total-connections` | `CHAT_DELIVERY_SSE_MAX_TOTAL_CONN` | `2000` | **Từ chối sớm (fail-fast):** nếu tổng kết nối chạm `maxTotalConnections` (và không phải thay thế kết nối bị loại của chính user đó), trả `503 SERVICE_BUSY` + `Retry-After: 5`. Giữ khoảng trống an toàn dưới ngưỡng `maxConnections=8192` của Tomcat. |
| `app.chat-delivery.sse-max-frames-per-write-callback` | `CHAT_DELIVERY_SSE_MAX_FRAMES_PER_CALLBACK` | `16` | Số khung SSE tối đa được ghi trong một lượt `onWritePossible()` / drain trước khi trả quyền điều khiển về Servlet container qua `asyncContext.start(...)`. |
| `app.chat-delivery.sse-max-pending-matches-per-connection` | `CHAT_DELIVERY_SSE_MAX_PENDING_MATCHES` | `64` | Kích thước giới hạn của bản đồ gộp hint theo kết nối (`match_id -> max_message_id`). Vượt trần này sẽ đóng kết nối để buộc đồng bộ lại; client khôi phục từ PostgreSQL bằng forward cursor theo từng match. |
| `app.chat-delivery.sse-send-stall-timeout-ms` | `CHAT_DELIVERY_SSE_SEND_STALL_MS` | `5000` | Ngưỡng thời gian watchdog dành cho kết nối bị backpressure (`isReady() == false`) còn dữ liệu chờ trước khi loại bỏ và gọi `AsyncContext.complete()`. |
| `app.chat-delivery.sse-heartbeat-interval-ms` | `CHAT_DELIVERY_SSE_HEARTBEAT_MS` | `15000` | Chu kỳ gửi comment heartbeat (`:heartbeat`). |
| `app.chat-delivery.sse-watchdog-interval-ms` | `CHAT_DELIVERY_SSE_WATCHDOG_MS` | `2000` | Chu kỳ quét kiểm tra thời gian backpressure kéo dài và JWT hết hạn. |

*(Lưu ý giữa loại theo user và trần toàn cục: nếu một Member đã đạt `maxConnectionsPerUser` và kết nối lại lúc server đang ở `maxTotalConnections`, việc loại bỏ kết nối cũ nhất của chính họ sẽ giải phóng 1 slot cho kết nối mới để tổng số vẫn giữ `<= maxTotalConnections`.)*

### 5.2 Cô lập client chậm không chặn (`AsyncContext` + `WriteListener`)

Lý do loại phương án Spring `SseEmitter` + bộ điều phối chặn dùng chung (xem [ADR 0002](../../adr/0002-servlet-non-blocking-sse-transport.md)):
- Trong `spring-webmvc-7.0.9`, cả `ResponseBodyEmitter.send()`, `complete()` và `completeWithError()` đều khóa cùng một `ReentrantLock writeLock` không ngắt được. Khi 4 socket bị treo đồng thời, toàn bộ 4 luồng điều phối dùng chung đều tắc trong Servlet I/O dạng chặn, và watchdog gọi `complete()` cũng tự kẹt trên `writeLock`.
- Java 21 virtual threads kết hợp `SseEmitter` đã được cân nhắc nhưng không chọn, vì virtual threads chỉ mở rộng khả năng chạy tác vụ chặn chứ không cung cấp hợp đồng kiểm tra sẵn sàng ghi và backpressure tường minh (`isReady()`) ở tầng Servlet.

Do đó, `ChatStreamRegistry` cùng `ServletNonBlockingStreamChannel` cài đặt **cơ chế phát không chặn đúng chuẩn Servlet 6**:

1. **Chặn ghi theo `isReady()` (không ghi dạng chặn):**
   - `GET /api/v1/chat/stream` mở `AsyncContext`, gắn `AsyncListener` (`onComplete`, `onTimeout`, `onError`) và đăng ký `WriteListener` trên `ServletOutputStream`.
   - Mọi lệnh `write(byte[])` và `flush()` chỉ chạy **khi `ServletOutputStream.isReady()` trả về `true`**. Khi `isReady()` trả `false`, quyền điều khiển lập tức trả về cho bên gọi / Servlet container mà không chặn bất kỳ luồng nào; NIO poller của Tomcat chỉ gọi `WriteListener.onWritePossible()` khi socket ghi lại được.
2. **Gộp hint theo kết nối và giới hạn hàng chờ (`maxPendingMatchesPerConnection = 64`):**
   - Mỗi kết nối giữ riêng một `LinkedHashMap<Long, Long>` (`match_id -> max_message_id`) cùng các cờ gộp cho `:connected` và `:heartbeat`.
   - Nhiều tin nhắn dồn dập trong cùng một match được gộp thành đúng một hint `{match_id, max_message_id}` (vì lệnh đọc `after` của client tự lấy đủ mọi tin ở giữa theo thứ tự tăng dần).
   - Nếu số match khác nhau đang chờ vượt `maxPendingMatchesPerConnection`, server đóng kết nối ngay (trạng thái buộc đồng bộ lại; tăng `evictedOverflowCount`). Client kết nối lại và lấy đủ toàn bộ tin nhắn đã commit từ PostgreSQL bằng **Forward Cursor** của từng match.
3. **Hạn mức ghi theo mỗi callback (`maxFramesPerWriteCallback = 16`):**
   - `WriteListener.onWritePossible()` và mỗi lượt xả ghi tối đa `maxFramesPerWriteCallback` khung rồi nhường quyền điều khiển lại cho Tomcat (lên lịch tiếp tục qua `asyncContext.start(...)` nếu vẫn còn khung chờ và `isReady()` vẫn là `true`).
4. **Phát hiện kết nối treo và dọn dẹp (`sseSendStallTimeoutMs = 5000 ms`):**
   - Khi `isReady()` chuyển sang `false` mà vẫn còn dữ liệu chờ (hoặc chưa flush xong), kết nối ghi lại mốc `stalledSinceNanos = nanoTimeSource.getAsLong()` (xóa mốc này ngay khi có tiến triển ghi thành công).
   - Watchdog chạy định kỳ (`sseWatchdogIntervalMs = 2000 ms`) kiểm tra mọi kết nối hoạt động: kết nối nào bị backpressure quá `sseSendStallTimeoutMs` (hoặc quá hạn JWT `expiresAt`) sẽ bị đánh dấu đóng, gỡ khỏi `connections` và cộng vào `evictedStalledCount`.
   - Theo quy tắc I/O không chặn của Servlet 6.0, `AsyncContext.complete()` được gọi ngay với stream đang ghi được, còn khi `backpressured == true` thì hoãn sang callback `onWritePossible()` / `onError()` / `onTimeout()` của Tomcat (không bao giờ gọi `ServletOutputStream.isReady()` từ luồng ngoài container). Các socket bị backpressure đã loại vẫn được tính vào `sseMaxTotalConnections` (`openSocketCount`) cho tới khi `AsyncListener.onComplete()` xác nhận Tomcat đã giải phóng socket.
   - `AsyncListener` bảo đảm dọn dẹp lũy đẳng khi hết timeout container, client ngắt kết nối hoặc phát sinh lỗi I/O.

### 5.3 Các biên vận hành còn lại

> [!IMPORTANT]
> **Các giới hạn nêu rõ:**
> 1. **Biên đơn instance:** `ChatStreamRegistry` trong bộ nhớ chỉ phát hint trong phạm vi một tiến trình JVM (đúng phạm vi Phase 2; Redis và broker ngoài nằm ngoài phạm vi).
> 2. **Trạng thái hiệu năng tạm thời:** Ghi Servlet không chặn loại bỏ về mặt cấu trúc lỗi đói luồng do client chậm gây ra, nhưng throughput đầu cuối, p95 độ trễ, CPU của JVM/PG và tác động tải hỗn hợp vẫn chưa được đo cho tới khi Issue #18 chạy trên môi trường Kaggle cố định.
> 3. **Tính bền vững:** Đóng một stream bị treo hay bị tràn không bao giờ làm mất tin nhắn đã commit; PostgreSQL vẫn là **Durable Message History** chuẩn duy nhất.

---

## 6. Hợp đồng Reconnect Recovery, Client-Visible Deduplication và Polling dự phòng

Vì repository này chỉ chứa backend, phần dưới đây mô tả hành vi bắt buộc của client (được kiểm thử với backend bằng bộ test tích hợp và `issue11_chat_driver.py`).

### 6.1 Mô hình trạng thái phía client

Với mỗi phiên **Member** đã xác thực, client duy trì:
- `active_matches`: tập `match_id` lấy từ `GET /api/v1/matches`.
- `last_seen_id[match_id]`: `Message.id` đã commit cao nhất từng thấy ở match đó (`0` nếu chưa thấy tin nào).
- `messages_by_id[match_id]`: map/tập có thứ tự lấy khóa là `Message.id` (**Client-Visible Deduplication**: chèn một `id` đã có sẽ không thay đổi gì; thứ tự hiển thị theo `id` tăng dần).

### 6.2 Phát trực tiếp đa thiết bị và tự khử trùng phía người gửi

```mermaid
sequenceDiagram
    participant Dev1 as Sender Device 1
    participant Dev2 as Sender Device 2
    participant API as ChatController / ChatService
    participant PG as PostgreSQL 16
    participant SSE as ChatStreamRegistry
    participant Recv as Recipient Device

    Dev1->>API: POST /api/v1/matches/42/messages
    API->>PG: SELECT match FOR UPDATE + INSERT message + COMMIT
    PG-->>API: committed (id = 125)
    API-->>SSE: AFTER_COMMIT ChatMessageCommitted(42, 125, sender, recipient)
    API-->>Dev1: 201 Created {id: 125, ...}
    Note over Dev1: Merges id=125 into messages_by_id[42]<br/>last_seen_id[42] = 125

    par Fanout to both participants
        SSE-->>Dev1: SSE hint {match_id: 42, message_id: 125}
        Note over Dev1: 125 <= last_seen_id[42] → IGNORE (0 HTTP/SQL reads)
    and
        SSE-->>Dev2: SSE hint {match_id: 42, message_id: 125}
        Dev2->>API: GET /api/v1/matches/42/messages?after=124&limit=50
        API->>PG: 3 SQL SELECTs (users, matches, messages id > 124 ASC)
        PG-->>Dev2: {items: [125], next_before: null, next_after: null}
        Note over Dev2: Merges id=125; last_seen_id[42] = 125
    and
        SSE-->>Recv: SSE hint {match_id: 42, message_id: 125}
        Recv->>API: GET /api/v1/matches/42/messages?after=124&limit=50
        API->>PG: 3 SQL SELECTs (users, matches, messages id > 124 ASC)
        PG-->>Recv: {items: [125], next_before: null, next_after: null}
        Note over Recv: Merges id=125; last_seen_id[42] = 125
    end
```

### 6.3 Phục hồi nhiều match khi reconnect (không chỉ dựa vào `Last-Event-ID`)

Một kết nối SSE ghép chung hint của **toàn bộ** active match thuộc một **Member**. Một giá trị đơn `Last-Event-ID` không thể biểu diễn nhiều cursor độc lập của từng match hay tìm ra tin nhắn đã commit lúc rớt mạng khi server không giữ bộ đệm phát lại. Mỗi lần kết nối hoặc kết nối lại:

```mermaid
sequenceDiagram
    participant Client as Member Client
    participant SSE as GET /api/v1/chat/stream
    participant API as GET /api/v1/matches & /messages
    participant PG as PostgreSQL 16

    Note over Client: Network drop / JWT refresh / watchdog eviction
    Client->>SSE: Connect (Authorization: Bearer <valid_jwt>)
    SSE-->>Client: 200 OK (:connected, retry: 3000)

    Note over Client: Reconnect Recovery runs AFTER stream opens<br/>so concurrent live hints are not missed
    Client->>API: GET /api/v1/matches (refresh active match set)
    API->>PG: SELECT active matches
    PG-->>Client: active matches [42, 87]

    loop For each active match M in [42, 87]
        loop While next_after != null (starting at cursor = last_seen_id[M] or 0)
            Client->>API: GET /api/v1/matches/{M}/messages?after={cursor}&limit=50
            API->>PG: SELECT id > cursor ORDER BY id ASC (limit + 1)
            PG-->>Client: {items: [...], next_before: null, next_after: ...}
            Note over Client: Deduplicate into messages_by_id[M] by stable id<br/>Advance last_seen_id[M] = max(last_seen_id[M], item.id)
        end
    end
```

**Vì sao mở SSE stream *trước* khi chạy bắt kịp giúp không sót tin:** Bất kỳ tin nhắn nào commit *trong lúc* đang bắt kịp sẽ xuất hiện ngay trong kết quả truy vấn `after`, hoặc phát ra một hint trực tiếp trên stream đang mở (kích hoạt thêm một lượt đọc `after` nếu `hint.message_id > last_seen_id[M]`, còn nếu đã đọc rồi thì bỏ qua). Khử trùng phía client theo `Message.id` ổn định giúp các lượt đọc chồng lấn và hint lặp đều hoàn toàn lũy đẳng.

### 6.4 Hạ cấp/rollback sang polling và tranh chấp với unmatch

```mermaid
sequenceDiagram
    participant Client as Member Client
    participant SSE as GET /api/v1/chat/stream
    participant API as GET /api/v1/matches/{id}/messages

    rect rgb(245, 245, 245)
        Note over Client,API: Rollback / Capacity Degradation Fallback
        Client->>SSE: GET /api/v1/chat/stream
        SSE-->>Client: 503 CHAT_STREAM_DISABLED (Retry-After: 60) or SERVICE_BUSY (Retry-After: 5)
        loop While stream unavailable (until Retry-After + jitter elapses)
            Client->>API: Poll active open chat via ?after={last_seen_id} (or legacy ?limit=20)
            API-->>Client: 200 OK {items, next_before, next_after}
        end
    end

    rect rgb(255, 244, 244)
        Note over Client,API: Hint Racing With Completed Unmatch
        SSE-->>Client: SSE hint {match_id: 42, message_id: 125} (committed pre-unmatch)
        Note over API: Match 42 is cancelled via DELETE /api/v1/matches/42
        Client->>API: GET /api/v1/matches/42/messages?after=124
        API-->>Client: 404 MATCH_NOT_FOUND (no data leaked)
        Note over Client: Remove match 42 from active chat view; stop fetching
    end
```

---

## 7. Các bất biến về xác thực, transaction, admission và unmatch

Toàn bộ bất biến của Phase 1 và Phase 2 được giữ nguyên:

1. **Xác thực:** Cả `GET /api/v1/matches/{matchId}/messages` và `GET /api/v1/chat/stream` đều yêu cầu Bearer JWT hợp lệ qua `JwtAuthFilter` (`CurrentUser.ID`, `CurrentUser.EXPIRES_AT`) và người dùng phải tồn tại (`users.existsById(userId)`, thiếu trả `401 USER_NOT_FOUND`).
2. **Phân quyền theo phạm vi match:** `GET /api/v1/matches/{matchId}/messages` (cả `before` lẫn `after`) kiểm tra `requireParticipant(match, userId)` (`403 MATCH_FORBIDDEN` với người ngoài, `404 MATCH_NOT_FOUND` với match không tồn tại hoặc đã `CANCELLED`). Mọi câu SQL đều lọc `WHERE match_id = :matchId`, ngăn rò rỉ dữ liệu chéo match qua cursor.
3. **Không đưa dữ liệu trái phép vào khung SSE:** `ChatStreamRegistry` đánh khóa kết nối chỉ theo `userId` đã xác thực và chỉ phát `{match_id, message_id}` cho các match mà `userId` là `senderUserId` hoặc `recipientUserId` tại thời điểm commit. Không có văn bản tin nhắn nào đi qua SSE; lúc đọc nội dung bền vững vẫn kiểm tra lại quyền tham gia active match trong PostgreSQL.
4. **Commit trước khi phát và tuần tự hóa gửi/unmatch:** `ChatService.send()` giữ `MatchRepository.findByIdForMessage(matchId)` (`LockModeType.PESSIMISTIC_WRITE`), tuần tự hóa trực tiếp với `MatchRepository.cancelForUser(...)`. `ChatStreamRegistry.onMessageCommitted()` dùng `@TransactionalEventListener(phase = TransactionPhase.AFTER_COMMIT)`, nên transaction bị rollback hoặc lượt gửi bị từ chối sau unmatch **không bao giờ** phát hint.
5. **Tính bền vững khi hủy match:** Unmatch chuyển `matches.status` sang `CANCELLED` nhưng vẫn giữ nguyên các dòng đã commit trong `messages` và chặn mọi thao tác đọc/gửi mới (`404 MATCH_NOT_FOUND`).
6. **Cô lập admission DB và rate limit:**
   - Do `ChatStreamController.subscribe()` gọi trực tiếp Servlet `request.startAsync()` và trả về `void` (không dùng Spring `WebAsyncManager`), `DispatcherServlet` gọi `DatabaseAdmissionInterceptor.afterCompletion()` ngay khi controller trả về. Lease admission DB được giải phóng lập tức sau khi `chat.requireActiveUser(userId)` chạy xong, nên các stream SSE sống lâu không giữ kết nối DB hay slot admission.
   - `RateLimitInterceptor` tiếp tục chỉ bảo vệ `POST /api/v1/matches/{matchId}/messages` (`SEND_MESSAGE`); các lượt đọc bắt kịp `GET /messages` và `GET /chat/stream` không chịu giới hạn tốc độ ghi.

---

## 8. Chiến lược hoàn tác và cờ tính năng

### 8.1 Cấu hình phát hành tắt mặc định

Cấu hình mặc định production trong [application.properties](../../../heartlink/src/main/resources/application.properties):

```properties
# Issue #12 production chat delivery (forward cursor always available; SSE default-off until explicit rollout)
app.chat-delivery.sse-enabled=${CHAT_DELIVERY_SSE_ENABLED:false}
app.chat-delivery.sse-disabled-retry-after-seconds=${CHAT_DELIVERY_SSE_DISABLED_RETRY_AFTER_S:60}
app.chat-delivery.sse-max-connections-per-user=${CHAT_DELIVERY_SSE_MAX_CONN_PER_USER:5}
app.chat-delivery.sse-max-total-connections=${CHAT_DELIVERY_SSE_MAX_TOTAL_CONN:2000}
app.chat-delivery.sse-max-frames-per-write-callback=${CHAT_DELIVERY_SSE_MAX_FRAMES_PER_CALLBACK:16}
app.chat-delivery.sse-max-pending-matches-per-connection=${CHAT_DELIVERY_SSE_MAX_PENDING_MATCHES:64}
app.chat-delivery.sse-send-stall-timeout-ms=${CHAT_DELIVERY_SSE_SEND_STALL_MS:5000}
app.chat-delivery.sse-heartbeat-interval-ms=${CHAT_DELIVERY_SSE_HEARTBEAT_MS:15000}
app.chat-delivery.sse-watchdog-interval-ms=${CHAT_DELIVERY_SSE_WATCHDOG_MS:2000}
```

- **Trạng thái mặc định khi phát hành (`CHAT_DELIVERY_SSE_ENABLED=false`):**
  - `GET /api/v1/matches/{matchId}/messages` hỗ trợ cả `before` (giữ nguyên) và `after` (forward cursor bổ sung).
  - `GET /api/v1/chat/stream` vẫn được ánh xạ và trả `503 Service Unavailable` (`CHAT_STREAM_DISABLED`, `Retry-After: 60`) với 0 kết nối SSE và 0 chi phí phát hint.
  - `app.chat-experiment.mode` của Issue #11 giữ mặc định `disabled`.
- **Cổng bật có chủ đích:** Chuyển `CHAT_DELIVERY_SSE_ENABLED=true` đòi hỏi quyết định bật dùng thật rõ ràng của đội vận hành sau khi toàn bộ bài test tự động xanh và danh sách kiểm tra phát hành hoàn tất (tốt nhất là có bằng chứng Kaggle từ Issue #18).

### 8.2 Quy trình hoàn tác khả thi (không cần revert mã, không mất dữ liệu)

Để quay từ SSE hint về polling bất kỳ lúc nào:
1. Đặt `CHAT_DELIVERY_SSE_ENABLED=false` trong biến môi trường rồi khởi động lại instance đơn theo quy trình chuẩn (`SmartLifecycle.stop()` đóng sạch các stream SSE đang mở trước khi Tomcat bắt đầu chờ graceful shutdown).
2. Khi chạy lại, `GET /api/v1/chat/stream` trả nhất quán `503 CHAT_STREAM_DISABLED` kèm `Retry-After: 60`.
3. Client lập tức hạ cấp về poll `GET /api/v1/matches/{matchId}/messages?after={last_seen_id}` (hoặc polling cũ không có `before`), lấy đủ toàn bộ tin nhắn đã commit từ PostgreSQL mà không sót hay trùng.
4. Không cần hoàn tác database, không cần migration schema và không gây gãy tương thích API.

---

## 9. Kế hoạch kiểm thử, xác minh và đưa vào chạy

### 9.1 Unit test tự động (`ChatStreamRegistryTests`, không cần DB)

Dùng adapter giả `NonBlockingStreamChannel` nội bộ và đồng hồ đơn điệu giả (`nanoTimeSource`):
1. **Trần theo Member (`5`) và loại kết nối cũ nhất:** Mở stream thứ 6 cho cùng `userId` sẽ đóng kết nối #1 và giữ #2-#6 hoạt động.
2. **Trần toàn cục (`2000`):** Mở kết nối thứ `maxTotalConnections + 1` cho một `userId` mới bị từ chối với `503 SERVICE_BUSY` (`Retry-After: 5`); một user cũ đã chạm trần riêng vẫn reconnect được nhờ loại bỏ kết nối cũ nhất của chính họ.
3. **Gộp hint theo kết nối và đóng khi tràn hàng chờ:** Đẩy dồn 50 hint cho `(user, match 42)` lúc `isReady() == false` sẽ gộp về `message_id` cao nhất; vượt `maxPendingMatchesPerConnection` sẽ đóng kết nối gọn gàng (`evictedOverflowCount`) mà không ảnh hưởng tới kết nối khác.
4. **Nhường quyền theo hạn mức ghi:** Khi có nhiều hơn `maxFramesPerWriteCallback` match đang chờ lúc `isReady() == true`, một callback chỉ ghi tối đa `maxFramesPerWriteCallback` khung rồi lên lịch chạy tiếp.
5. **4 kết nối bị treo so với kết nối khỏe thứ 5:** Đưa 4 kết nối vào trạng thái backpressure (`isReady() == false`) kèm hint đang chờ; xác nhận kết nối khỏe thứ 5 nhận `message.created` ngay lập tức không bị chặn hay trễ, và watchdog loại cả 4 kết nối treo khi `now - stalledSinceNanos > sseSendStallTimeoutMs` (`evictedStalledCount == 4`).
6. **Hết hạn JWT và tắt máy êm:** Kết nối hết hạn đóng khi watchdog quét và khi xả dữ liệu; `ContextClosedEvent` / `@PreDestroy` đóng sạch mọi `AsyncContext` đang mở.
7. **Kiểm tra cấu hình khởi động và chặn xung đột:** Từ chối các ngưỡng cấu hình sai và từ chối chạy khi `app.chat-delivery.sse-enabled=true` đi cùng `app.chat-experiment.mode=sse`.

### 9.2 Test tích hợp PostgreSQL 16 và Embedded Tomcat (`HEARTLINK_DB_TESTS=true`)

1. **Forward và backward cursor production (`ChatDeliveryCursorApiTests`):**
   - `after=0` trên match rỗng ($H = 0$), thứ tự tăng dần, bắt kịp nhiều trang qua `next_after` không sót/không trùng, phân trang `before` giữ nguyên, `before` + `after` bị từ chối `400 VALIDATION_ERROR`, cô lập cursor chéo match, `403 MATCH_FORBIDDEN`, `404 MATCH_NOT_FOUND` sau unmatch và luôn xuất trường `next_after` có thể `null`.
2. **Chế độ rollback tắt mặc định (`ChatDeliveryDisabledTests`):**
   - Cấu hình mặc định đặt `app.chat-delivery.sse-enabled=false`; `GET /api/v1/chat/stream` trả `503 CHAT_STREAM_DISABLED` + `Retry-After: 60`; `GET /api/v1/matches/{matchId}/messages` hỗ trợ cả `before` và `after`; `/api/v1/experimental/...` của Issue #11 giữ `404`.
   - Cập nhật [ChatExperimentDisabledTests.java](../../../heartlink/src/test/java/com/example/heartlink/chat/experimental/ChatExperimentDisabledTests.java#L91) để kiểm tra `next_after` bằng `null` thay vì không tồn tại.
3. **SSE production đầu cuối trên Embedded Tomcat + PostgreSQL 16 (`ChatDeliverySseIntegrationTests`):**
   - Bật `CHAT_DELIVERY_SSE_ENABLED=true` trên Tomcat nhúng thật (`WebEnvironment.RANDOM_PORT`): xác thực (`401`), một stream mỗi thành viên ghép nhiều active match, **cả** thiết bị thứ hai của người gửi lẫn người nhận đều nhận `{match_id, message_id}` (không có nội dung tin trong khung SSE), commit trước khi phát (giao dịch rollback không phát hint), tranh chấp gửi/unmatch (`PESSIMISTIC_WRITE` + `404` khi đọc bắt kịp sau unmatch), ngắt kết nối + **Reconnect Recovery** nhiều match từ PostgreSQL, **Client-Visible Deduplication** khi trùng hint, loại kết nối cũ nhất theo user, `503 SERVICE_BUSY` toàn cục, đóng khi JWT hết hạn, trả lease của `DatabaseAdmissionInterceptor` (`ChatDeliveryAdmissionWebTests`), và chứng minh cô lập thật **4 TCP socket bị treo so với client khỏe thứ 5** trên Tomcat nhúng.
4. **Bộ test hồi quy:** Toàn bộ bộ test sẵn có gồm Phase 1 (`Phase1ApiTests`), Rate Limit (`RateLimitApiTests`), Admission (`DatabaseAdmission*Tests`), Issue #11 (`Chat*Tests`, `ci_smoke_issue11.py`) và unit test benchmark Python đều phải xanh.

### 9.3 Lộ trình phát hành theo giai đoạn và phụ thuộc vào Issue #18

| Giai đoạn | Hành động | Điều kiện qua cổng |
|---|---|---|
| **Phase 1: Merge mã ở trạng thái tắt mặc định** | Merge Issue #12 với `CHAT_DELIVERY_SSE_ENABLED=false` (cursor `after` hoạt động bổ sung; `/api/v1/chat/stream` trả `503 CHAT_STREAM_DISABLED`). | Toàn bộ Maven PG 16 test, javaagent test, Python test và GitHub Actions CI đều xanh. |
| **Phase 2: Kiểm toán benchmark Kaggle ở Issue #18** | Chạy theo [Bàn giao chạy đo Issue #11](../benchmark/issue-11-execution-handoff.md) trên Kaggle (4-vCPU / 32-GB, Java 21, PG 16): chốt tham số cùng nhóm, chạy mốc S6 `C = 32` + đo chi phí gắn giám sát theo cặp + 3 lần chạy độc lập ở tải cô lập và tải hỗn hợp so sánh Option A, B và C (cùng `ChatStreamRegistry` đã gia cố). | Bằng chứng thô xác nhận `p95 ≤ 2 s`, `≤ 100 idle DB reads/s per 1,000 chats`, 0 tin thiếu/trùng, `deadlocks_delta == 0`, lỗi/timeout `< 0.1%` và khoảng dư JVM/Tomcat đạt yêu cầu. |
| **Phase 3: Kích hoạt có kiểm soát** | Chủ động bật `CHAT_DELIVERY_SSE_ENABLED=true` và nâng trạng thái ADR 0001 từ **Provisional** sang **Benchmark-Supported** (hoặc hoàn tác bằng `CHAT_DELIVERY_SSE_ENABLED=false` nếu số liệu Kaggle bác bỏ Option C). | Nhóm phê duyệt báo cáo công bố của Issue #18. |
| **Phase 4: Dọn phần thử nghiệm (sau Issue #18)** | Gỡ `com.example.heartlink.chat.experimental` và `app.chat-experiment.*` sau khi các kết quả benchmark đối chứng của Issue #18 đã lưu trữ xong. | Issue #18 đã đóng. |
