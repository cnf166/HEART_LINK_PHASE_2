# Heartlink Phase 2: Thiết kế Kỹ thuật Bộ Giới hạn Tốc độ Trong Bộ nhớ (Issue #17)

**Trạng thái:** Thiết kế kỹ thuật Phase 2, sẵn sàng rà soát trước khi cài đặt.
**Issue:** [#17: `[Performance] Implement an evidence-based rate limiter`](https://github.com/cnf166/HEART_LINK_PHASE_2/issues/17)
**Hợp đồng đầu vào:** [#16](https://github.com/cnf166/HEART_LINK_PHASE_2/issues/16) và [`docs/phase_2/analysis/rate-limit-evidence-and-model.md`](../analysis/rate-limit-evidence-and-model.md)
**Yêu cầu:** [`docs/phase_2/analysis/requirements.md`](../analysis/requirements.md) (`BR-9`, `FR-14`, `NFR-R1`-`NFR-R4`, `NFR-P3`, §6.4, §7)

> [!IMPORTANT]
> Các mức giới hạn mặc định (`36 / 60s` và `12 / 10s` cho swipe; `12 / 60s` và `6 / 10s` cho gửi tin nhắn) là **giả định demo tổng hợp (synthetic) cho Phase 2** đặt ra ở Issue #16, **không phải** hạn mức đã duyệt cho production. Muốn bật trên production vẫn phải có dữ liệu sử dụng thực tế đảm bảo quyền riêng tư và có product owner duyệt rõ ràng.

---

## 1. Mục tiêu và ngoài phạm vi

### Mục tiêu
- Áp đặt giới hạn tốc độ hai cửa sổ theo từng thành viên và từng hành động cho ứng dụng Spring Boot đơn instance:
  - `POST /api/v1/swipes` -> khóa `(userId, SWIPE)`: **36 req / 60 s** (duy trì) và **12 req / 10 s** (burst).
  - `POST /api/v1/matches/{matchId}/messages` -> khóa `(userId, SEND_MESSAGE)` tính gộp trên mọi match: **12 req / 60 s** (duy trì) và **6 req / 10 s** (burst).
- Từ chối request vượt ngưỡng **sau bước xác thực JWT** (`CurrentUser.ID`) và **trước** bước giải mã JSON/validation ở controller, chạy service hay chạm PostgreSQL (`NFR-R3`).
- Trả về HTTP `429 Too Many Requests`, header số nguyên `Retry-After` (`>= 1` s) theo RFC 9110 §10.2.3 và khung JSON `ApiError` sẵn có (`FR-14`).
- Bảo đảm tính đúng đắn nguyên tử khi nhiều request chạy song song mà không dùng khóa toàn cục.
- Chặn trần bộ nhớ JVM heap rõ ràng mà không âm thầm đẩy các khóa đang hoạt động ra ngoài làm lọt giới hạn.
- Giữ thiết kế gọn, dễ kiểm thử qua giao diện deep-module hẹp, không kéo thêm thư viện ngoài (chỉ dùng Java 21 + các starter Spring Boot 4.1.1 sẵn có), cấu hình và tắt mở được hoàn toàn.

### Ngoài phạm vi
- Giới hạn tốc độ cho `GET /api/v1/matches/{matchId}/messages`, `/api/v1/auth/**`, `/api/v1/recommendations`, `/api/v1/matches` hoặc `/api/v1/notifications`.
- Hạn mức theo địa chỉ IP, các heuristic phát hiện bot hay chính sách kiểm duyệt.
- Redis, Kafka, API Gateway, đồng bộ nhiều instance hay bảng đếm rate-limit trong PostgreSQL (`NFR-R3`, `requirements.md` §2 & §7).
- Lưu bền vững bộ đếm rate-limit qua các lần khởi động lại ứng dụng.
- Sửa đổi logic nghiệp vụ, cơ chế xác thực hay các bất biến của Phase 1.

---

## 2. Đánh giá thuật toán và lựa chọn

Cả hai hành động đều áp **hai cửa sổ trượt đồng thời**: một **cửa sổ duy trì 60 giây** và một **cửa sổ burst 10 giây**. Hợp đồng kiểm thử trong [`rate-limit-evidence-and-model.md`](../analysis/rate-limit-evidence-and-model.md) yêu cầu trần nghiêm ngặt theo cửa sổ trượt (`RL-2a`-`RL-3b`: tối đa `N` request được chấp nhận trong bất kỳ khoảng 60 s / 10 s nào) và phục hồi chính xác sau khi chờ đúng `Retry-After` (`RL-5`).

### Bảng so sánh

| Tiêu chí | Fixed-Window Counter | Sliding-Window Counter (có trọng số) | Dual Token Bucket (60 s + 10 s) | **Sliding-Window Log (`long[]` Ring Buffer) (ĐƯỢC CHỌN)** |
|---|---|---|---|---|
| **Độ chính xác** | Chỉ đếm theo từng khung giờ cố định; **không** siết được cửa sổ trượt. | Xấp xỉ cửa sổ trượt bằng cách lấy tỷ trọng tuyến tính của khung trước. | Khống chế tốc độ nạp trung bình + dung lượng burst, không giữ đúng trần đếm cửa sổ trượt. | **Chính xác tuyệt đối** cho cả hai cửa sổ trượt 60 s và 10 s từ một ring buffer timestamp đơn điệu duy nhất. |
| **Hành vi tại biên cửa sổ** | **Không đạt:** cho lọt tới **2× giới hạn** qua ranh giới khung (ví dụ 12 swipe ở `t=9.9s` + 12 ở `t=10.1s` = 24 trong 0.2 s), vi phạm `RL-2`/`RL-3`. | Làm mượt đỉnh ở biên, nhưng nội suy tuyến tính giả định lưu lượng khung trước rải đều; có thể chặn nhầm burst hợp lệ hoặc lọt burst dồn cục. | Nạp liên tục cho phép `12` ở `t=0` + `11` token nạp thêm trong `0..10s` = tới **23 req trong 10 s**, phá vỡ trần cứng `12 / 10 s` của `RL-3a`. | **0 lọt biên.** Tại mọi thời điểm `now`, số đếm trong `(now - W, now]` đúng tuyệt đối về toán học. |
| **Bộ nhớ trên mỗi khóa hoạt động** | `O(1)` (~48 B/khóa) | `O(1)` (~64-80 B/khóa cho hai cửa sổ) | `O(1)` (~80-96 B/khóa cho hai bucket) | `O(sustainedLimit)` (~392 B/khóa cho `SWIPE` `[36]`, ~200 B/khóa cho `SEND_MESSAGE` `[12]`; 50,000 khóa hoạt động ≤ **20 MB**, <1% của 2 GB heap). |
| **CPU trên mỗi request** | `O(1)` | `O(1)` | `O(1)` | **`O(1)` khấu hao** (mỗi timestamp ghi vào 1 lần và đẩy ra đầu hàng 1 lần; kiểm tra burst là **tra chỉ số trực tiếp `O(1)`**, không vòng lặp, không cấp phát bộ nhớ mới mỗi request). |
| **Đồng thời** | Cập nhật nguyên tử theo khóa, nhưng bản thân thuật toán đã gãy ở biên. | Cập nhật nguyên tử theo khóa; phép xấp xỉ hai cửa sổ thêm nhiều góc khuất làm tròn và tranh chấp. | Phải kiểm tra nguyên tử cả hai bucket trước khi trừ token để tránh trừ dở một bên. | Một đoạn găng `ConcurrentHashMap.compute` theo từng khóa kiểm tra cả hai cửa sổ và ghi nguyên tử; request bị từ chối không làm đổi ring buffer. |
| **Độ chuẩn của `Retry-After`** | Đúng tới cuối khung nhưng lệch ngẫu nhiên theo thời điểm request đến. | Xấp xỉ; chờ hết `Retry-After` tính ra vẫn có thể trượt `RL-5` ngay khi thử lại. | Chính xác (`max(sustainedWait, burstWait)`). | **Chính xác:** tính đúng số nanosecond cho đến khi timestamp chặn cũ nhất của từng cửa sổ quá hạn hết tuổi; bảo đảm `RL-5` phục hồi thành công. |
| **Khả năng bảo trì** | Đơn giản nhưng không đạt yêu cầu đúng đắn. | Trung bình; sai số xấp xỉ khiến test biên dễ mong manh. | Trung bình; tính toán nạp lẻ và rollback hai bucket khó kiểm toán hơn. | Cao; ~100 dòng Java 21 tự chứa, 0 thư viện ngoài và có unit test tất định. |

### Quyết định và đánh đổi
Chọn **Sliding-Window Log chính xác dùng mảng nguyên thủy `long[]` ring buffer cố định dung lượng** cho mỗi khóa `(userId, action)`.

- **Đánh đổi chính:** Bộ nhớ trên mỗi khóa tỷ lệ tuyến tính với `sustainedLimit` (`O(sustainedLimit)`) thay vì `O(1)`. Với ngưỡng nhỏ của Phase 2 (`36` và `12`), mức chiếm dụng rất nhẹ (~200-400 B/khóa; ≤ 20 MB ở 50,000 khóa hoạt động). Bước kiểm tra cấu hình lúc khởi động chặn trần `sustainedLimit` (ví dụ `<= 10_000`) để tránh cấu hình nhầm làm phình heap.
- **Khớp với Phase 1:** Thống nhất với khuyến nghị Phase 1 (cửa sổ trượt chính xác 60 s & 10 s, chặn trước validation, chỉ ghi nhận request được chấp nhận, tính `Retry-After` chuẩn). *(Ghi chú: GitHub Issue #17 chưa được sửa để thay phần chữ cũ nhắc Issue #15; điểm đồng bộ này vẫn nằm trong bước rà soát trước khi viết code.)*

---

## 3. Kiến trúc và trách nhiệm các module

Theo nguyên tắc deep-module của repo (`/codebase-design`), toàn bộ hành vi rate limiting nằm sau một **giao diện gọn, dùng chung thống nhất** trong đúng một package `com.example.heartlink.common.ratelimit` (đồng bộ với `common.security` và `common.error` sẵn có). Không thêm lớp mở rộng đoán trước, factory thừa hay thư viện bên thứ ba.

```
com.example.heartlink.common.ratelimit
├── RateLimitAction.java          (enum: SWIPE, SEND_MESSAGE)
├── RateLimited.java              (annotation mức phương thức đánh dấu handler cần bảo vệ)
├── RateLimitDecision.java        (record: allowed, retryAfterSeconds)
├── RateLimitProperties.java      (@ConfigurationProperties("app.rate-limit") record + kiểm tra hợp lệ)
├── SlidingWindowRateLimiter.java (DEEP MODULE: ring buffer hai cửa sổ, đồng thời, TTL, maxKeys)
├── RateLimitInterceptor.java     (HTTP ADAPTER: Spring MVC HandlerInterceptor + ghi ApiError 429)
└── RateLimitConfig.java          (@Configuration + @ConditionalOnProperty đấu nối WebMvcConfigurer)
```

### Danh mục module

| Module | Vai trò (`/codebase-design`) | Giao diện và trách nhiệm |
|---|---|---|
| `SlidingWindowRateLimiter` | **Deep Module** | **Interface:** `RateLimitDecision tryConsume(long userId, RateLimitAction action)` (kèm `evictExpired()` và `trackedKeyCount()` mức package-private cho test). **Cài đặt ẩn:** ring buffer timestamp đơn điệu (`WindowState`), kiểm tra hai cửa sổ `O(1)`, cập nhật nguyên tử theo khóa bằng `ConcurrentHashMap.compute`, tính `Retry-After` chuẩn, hết hạn TTL khi rảnh và chặn trần `maxKeys`. |
| `LongSupplier` (`nanoTimeSource`) | **Seam** | Nguồn thời gian nanosecond đơn điệu tiêm vào `SlidingWindowRateLimiter`. Có hai adapter thật: `System::nanoTime` trên production và đồng hồ giả điều khiển được trong unit/integration test. |
| `RateLimitInterceptor` | **Adapter** (HTTP Seam) | Cài đặt Spring MVC `HandlerInterceptor#preHandle`. Đọc `RateLimitAction` từ `HandlerMethod` đã ánh xạ, lấy `CurrentUser.ID`, gọi `tryConsume`; nếu bị từ chối thì ghi `429` + `Retry-After` + thân JSON `ApiError` rồi trả về `false`. |
| `RateLimitProperties` | **Configuration Module** | Java `record` bất biến gắn với `app.rate-limit.*` (giống `JwtProperties`). Kiểm tra chặt mọi hạn mức, cửa sổ và biên dung lượng ngay lúc khởi động. |
| `RateLimitDecision` | **Value Type** | `record RateLimitDecision(boolean allowed, long retryAfterSeconds)` bất biến kèm hai hàm tạo `allow()` và `reject(long retryAfterSeconds)`. Giá trị thuần, không dính HTTP vào module lõi. |
| `RateLimitConfig` | **Wiring Module** | `@Configuration` + `WebMvcConfigurer` kích hoạt `RateLimitProperties`, cung cấp bean `SlidingWindowRateLimiter` và chỉ đăng ký `RateLimitInterceptor` **khi `app.rate-limit.enabled=true`**. |

**Phép thử xóa bỏ:** Xóa `SlidingWindowRateLimiter` sẽ đẩy toàn bộ phép tính hai cửa sổ, đồng bộ hóa, tính `Retry-After` và kiểm soát bộ nhớ tràn vào controller hay filter. Mọi lớp còn lại đều là adapter hoặc value type mỏng cần thiết, không có lớp trung gian thừa.

---

## 4. Điểm chặn (Seam) và vòng đời request

### Vòng đời request thực tế (đã kiểm chứng trên mã nguồn)

```
HTTP Request
  → Tomcat Servlet Container
  → JwtAuthFilter (OncePerRequestFilter; xác thực Bearer JWT, gán CurrentUser.ID, trả 401 nếu sai)
  → DispatcherServlet
      → RequestMappingHandlerMapping (tìm đúng HandlerMethod)
      → RateLimitInterceptor.preHandle()  ◀── ĐIỂM CHẶN (ENFORCEMENT SEAM)
            ├── BỊ TỪ CHỐI → HTTP 429 + Retry-After + ApiError JSON → trả về false
            │                 (KHÔNG giải mã JSON, KHÔNG @Valid, KHÔNG controller, KHÔNG service, KHÔNG PostgreSQL)
            └── ĐƯỢC PHÉP  → trả về true
      → RequestMappingHandlerAdapter (giải mã thân JSON, gắn @PathVariable, chạy @Valid)
      → SwipeController#swipe / ChatController#send
      → SwipeService / ChatService (@Transactional)
      → PostgreSQL 16 (HikariCP)
```

### So sánh: Servlet Filter và `HandlerInterceptor`

Các điểm đã kiểm chứng trong repo ([`JwtAuthFilter.java`](../../../heartlink/src/main/java/com/example/heartlink/common/security/JwtAuthFilter.java), [`SecurityConfig.java`](../../../heartlink/src/main/java/com/example/heartlink/common/security/SecurityConfig.java), [`Phase1ApiTests.java`](../../../heartlink/src/test/java/com/example/heartlink/Phase1ApiTests.java#L52)):
- Heartlink **không** dùng filter chain của Spring Security (`pom.xml` chỉ kéo `spring-security-crypto`).
- `JwtAuthFilter` là một `@Component` kế thừa `OncePerRequestFilter`, **không có `@Order`** và **không có `FilterRegistrationBean`**.
- `Phase1ApiTests.java:52` khởi tạo `MockMvc` bằng `MockMvcBuilders.webAppContextSetup(context).addFilters(filter).build()`, chỉ gắn duy nhất `JwtAuthFilter`.

| Khía cạnh | Option A: Servlet Filter (`OncePerRequestFilter`) | **Option B: Spring MVC `HandlerInterceptor` (ĐƯỢC CHỌN)** |
|---|---|---|
| **Thứ tự sau `JwtAuthFilter`** | Phải sửa `JwtAuthFilter` (thêm `@Order` hoặc dùng `FilterRegistrationBean` cho cả hai filter) để bảo đảm thứ tự chạy. | **Được vòng đời Servlet/Spring MVC bảo đảm sẵn:** mọi servlet filter đều chạy xong trước khi `DispatcherServlet` gọi interceptor, nên `CurrentUser.ID` luôn sẵn sàng và request chưa xác thực đã nhận `401` từ trước. |
| **Khớp endpoint và phương thức** | Phải lặp lại logic khớp URI/HTTP method (`POST /api/v1/swipes`, regex `/api/v1/matches/[^/]+/messages`), dễ lệch với annotation controller, dấu gạch chéo cuối hay context path. | Khớp đúng `HandlerMethod` đã phân giải (`SwipeController#swipe` và `ChatController#send`). Tự động bỏ qua `GET /messages`, `DELETE /matches/{id}`, `/api/v1/auth/**`, `404` và `405`. |
| **Từ chối trước controller / trước DB** | Từ chối trước `DispatcherServlet`. | Từ chối trong `HandlerExecutionChain.applyPreHandle()`, chạy **trước hẳn** khi `RequestMappingHandlerAdapter` đọc/giải mã JSON, gắn `@PathVariable`, chạy `@Valid`, vào controller, mở `@Transactional` hay chạm PostgreSQL. |
| **Khả năng kiểm thử với `MockMvc`** | Không tự chạy trong `MockMvcBuilders.webAppContextSetup(context).addFilters(jwtAuthFilter)` trừ khi mọi bài test tự thêm filter thứ hai. | Tự động hoạt động trong `MockMvcBuilders.webAppContextSetup(context)` thông qua `WebMvcConfigurer`. |

### Quyết định
Dùng **Option B: Spring MVC `HandlerInterceptor` (`RateLimitInterceptor`)** đăng ký qua `WebMvcConfigurer` cho các pattern `"/api/v1/swipes"` và `"/api/v1/matches/*/messages"`, xác định `RateLimitAction` từ annotation `@RateLimited` đặt trên `SwipeController#swipe` và `ChatController#send` (tránh import ngược từ `common.ratelimit` sang các package nghiệp vụ và bỏ hẳn cách khớp chuỗi tên hàm dễ gãy).

- **Bảo vệ phòng thủ:** Nếu `request.getAttribute(CurrentUser.ID)` bất ngờ là `null` (do ngữ cảnh test cấu hình thiếu `JwtAuthFilter`), dừng lỗi ngay với `IllegalStateException` thay vì âm thầm bỏ qua kiểm tra hay ném `NullPointerException`.

---

## 5. Biểu đồ tuần tự

```mermaid
sequenceDiagram
    autonumber
    participant Client
    participant JwtFilter as JwtAuthFilter
    participant MVC as DispatcherServlet
    participant Inter as RateLimitInterceptor
    participant Engine as SlidingWindowRateLimiter
    participant Ctrl as Swipe/Chat Controller & Service
    participant DB as PostgreSQL

    Client->>JwtFilter: POST /api/v1/swipes (Bearer JWT)
    JwtFilter->>JwtFilter: Verify JWT & set CurrentUser.ID
    JwtFilter->>MVC: chain.doFilter()
    MVC->>MVC: HandlerMapping -> SwipeController#swipe
    MVC->>Inter: preHandle(request, response, handlerMethod)
    Inter->>Inter: Resolve RateLimitAction.SWIPE & userId
    Inter->>Engine: tryConsume(userId, SWIPE)

    rect rgb(235, 245, 255)
        Note over Engine: Per-key ConcurrentHashMap.compute(Key(userId, SWIPE))
        Engine->>Engine: Read monotonic nowNanos inside lock
        Engine->>Engine: Evict head entries older than 60s
        Engine->>Engine: Check sustained (36/60s) & burst (12/10s)
    end

    alt Allowed (within both windows)
        Engine->>Engine: Append nowNanos to ring buffer
        Engine-->>Inter: RateLimitDecision(allowed=true, 0)
        Inter-->>MVC: return true
        MVC->>Ctrl: Deserialize, @Valid, invoke controller & service
        Ctrl->>DB: Execute transaction
        DB-->>Ctrl: Commit
        Ctrl-->>Client: 201 Created
    else Rejected (sustained or burst exceeded, or capacity full)
        Engine-->>Inter: RateLimitDecision(allowed=false, retryAfterSeconds)
        Note over Engine: Ring buffer NOT mutated (rejected request consumes 0 quota)
        Inter-->>Client: 429 Too Many Requests + Retry-After + ApiError JSON
        Inter-->>MVC: return false (Controller, Service & DB never invoked)
    end
```

---

## 6. Cấu trúc khóa và chuyển đổi trạng thái

### Cấu trúc khóa
```java
private record Key(long userId, RateLimitAction action) {}
```
- **Khóa swipe:** `Key(userId, RateLimitAction.SWIPE)`
- **Khóa tin nhắn:** `Key(userId, RateLimitAction.SEND_MESSAGE)`. **Cố tình bỏ qua match ID** để hạn mức tính gộp trên toàn bộ các cuộc chat của thành viên đó (`BR-9`, Issue #16).
- **Tính cô lập:** `(userId, SWIPE)` và `(userId, SEND_MESSAGE)` là hai khóa tách biệt hoàn toàn; swipe không làm cạn hạn mức gửi tin và ngược lại. Hai `userId` khác nhau đứng sau cùng một IP ánh xạ sang hai khóa riêng (`RL-4`).

### Trạng thái từng khóa (`WindowState`)
```java
private static final class WindowState {
    private final long[] timestamps; // dung lượng cố định = sustainedLimit
    private int head;                // chỉ số timestamp còn hiệu lực cũ nhất
    private int size;                // số phần tử còn hiệu lực trong [0, sustainedLimit]
    private long lastTimestampNanos; // mốc bảo đảm đơn điệu & đánh dấu TTL lúc rảnh
}
```

### Chuyển đổi trạng thái

```mermaid
stateDiagram-v2
    [*] --> Absent
    Absent --> Active: First allowed request (if size < maxKeys)
    Absent --> CapacityRejected: New key when active keys == maxKeys (429, Retry-After=1)
    Active --> Active: Allowed request (evict expired head, append nowNanos)
    Active --> Throttled: Burst or sustained limit reached (429, no append)
    Throttled --> Throttled: Additional requests before oldest blocking entry expires (429, no append)
    Throttled --> Active: Blocking entry expires & next request allowed
    Active --> Expired: Idle >= sustainedWindow (all entries aged out)
    Throttled --> Expired: Idle >= sustainedWindow (all entries aged out)
    Expired --> Absent: Removed atomically by cleanup (computeIfPresent -> null)
    Expired --> Active: New request arrives before cleanup (ring buffer empties & records nowNanos)
```

---

## 7. Chiến lược xử lý đồng thời

### Kiểm tra và ghi nhận nguyên tử không dùng khóa toàn cục
- Bảng trạng thái: `ConcurrentHashMap<Key, WindowState> buckets`.
- Mỗi lượt `tryConsume(userId, action)` chạy trong `buckets.compute(key, (k, state) -> ...)`.
- Trong Java 21 `ConcurrentHashMap`, `compute` chỉ giữ **khóa theo từng bin** của `key`, loại trừ tương hỗ chặt cho đúng khóa đó trong khi các khóa khác vẫn chạy song song toàn phần, **không có khóa toàn cục**.

### Phân tách vùng găng (critical section)

| Chạy **ngoài** khóa theo khóa | Chạy **trong** `buckets.compute(key, ...)` |
|---|---|
| Ánh xạ `HandlerMethod` -> `RateLimitAction` | Đọc `long nowNanos = nanoTimeSource.getAsLong()` *(bắt buộc)* |
| Đọc thuộc tính `CurrentUser.ID` | Kẹp đơn điệu `nowNanos = Math.max(nowNanos, state.lastTimestampNanos)` |
| Kiểm tra cờ kích hoạt dọn dẹp cơ hội (`AtomicBoolean`) | Đẩy bỏ các timestamp quá hạn ở đầu hàng (`nowNanos - ring[head] >= sustainedWindowNanos`) |
| Tạo và ghi phản hồi JSON HTTP `429` kèm header `Retry-After` | Kiểm tra trần duy trì và kiểm tra trần burst `O(1)` |
| Trả quyền điều khiển cho Spring MVC | Nối `nowNanos` (nếu cho phép) hoặc tính `retryAfterSeconds` (nếu từ chối) |

**Vì sao `nowNanos` bắt buộc đọc trong khóa của từng khóa:**
Nếu Thread A đọc `t = 1000` *bên ngoài* khóa rồi bị ngắt ngữ cảnh, sau đó Thread B đọc và ghi `t = 1005` trước, thì khi Thread A ghi `t = 1000` tiếp theo sẽ phá vỡ tính đơn điệu tăng dần của ring buffer và làm sai phép tra chỉ số burst `O(1)`. Đọc `nanoTimeSource` ngay *trong* `compute` bảo đảm mảng `timestamps` luôn không giảm.

### Kiểm chứng theo tình huống
- **Nhiều request đồng thời từ cùng một thành viên (ở mức hoặc vượt trần):** Chạy tuần tự trên bin lock của `Key(userId, action)`; nếu 20 luồng cùng gửi `SWIPE` (trần burst 12), **đúng 12** request qua và **đúng 8** request nhận `429`.
- **Gửi tin nhắn đồng thời sang nhiều match khác nhau:** `POST /api/v1/matches/10/messages` và `POST /api/v1/matches/20/messages` từ cùng `userId` cùng quy về `Key(userId, SEND_MESSAGE)` và tính nguyên tử trên chung hạn mức `6 / 10s` và `12 / 60s`.
- **Cô lập giữa `(userId, SWIPE)` và `(userId, SEND_MESSAGE)`:** Khác khóa trong map nên không tranh chấp hay ăn lấn hạn mức của nhau.
- **Dọn dẹp song song lúc request đang đến:** Tác vụ dọn gọi `buckets.computeIfPresent(key, (k, st) -> st.isExpired(nowNanos, sustainedWindowNanos) ? null : st)`. Vì `computeIfPresent` lấy đúng bin lock của khóa đó, request đến cùng lúc hoặc chạy trước khi xóa (làm mới `lastTimestampNanos` khiến `isExpired` thành `false` và giữ nguyên mục) hoặc chạy sau khi xóa (tạo mục mới, tương đương mục đã hết hạn). **Không mất ghi, không hỏng mục đang sống.**

---

## 8. Ngữ nghĩa cửa sổ thời gian và cách tính `Retry-After`

### Nguồn thời gian đơn điệu
- Dùng `LongSupplier nanoTimeSource` tiêm vào từ ngoài, gắn với `System::nanoTime` trong `RateLimitConfig`.
- Nanosecond đơn điệu không bị ảnh hưởng khi đồng hồ hệ thống nhảy do NTP (điều có thể làm lệch phép trừ thời gian của `Clock.systemUTC()`).
- Unit test và integration test tiêm đồng hồ đơn điệu giả (ví dụ `AtomicLong`) để tua thời gian chính xác tới từng nanosecond, loại bỏ hoàn toàn sự chập chờn của `Thread.sleep`.

### Quy tắc hết hạn cửa sổ trượt
- Một cửa sổ dài `W` nanosecond là khoảng nửa mở: `(nowNanos - W, nowNanos]`.
- Một mục có mốc `t` còn **hiệu lực** trong cửa sổ `W` khi và chỉ khi `nowNanos - t < W`, và **hết hạn** khi `nowNanos - t >= W`.
- Dùng phép trừ có dấu (`nowNanos - t >= W`) xử lý an toàn trường hợp tràn vòng của `System.nanoTime()` trong Java.

### Kiểm tra hai cửa sổ `O(1)` và tính `Retry-After` chính xác
Bên trong `WindowState.tryConsume(nowNanos, sustainedLimit, sustainedWindowNanos, burstLimit, burstWindowNanos)`:

1. **Đẩy bỏ các mục quá hạn của cửa sổ duy trì:**
   ```java
   while (size > 0 && nowNanos - timestamps[head] >= sustainedWindowNanos) {
       head = (head + 1) % timestamps.length;
       size--;
   }
   ```
   *(Khấu hao `O(1)`: mỗi timestamp chỉ vào 1 lần và ra 1 lần.)*

2. **Kiểm tra cửa sổ duy trì (`O(1)`):**
   ```java
   long sustainedWaitNanos = 0L;
   if (size >= sustainedLimit) {
       sustainedWaitNanos = sustainedWindowNanos - (nowNanos - timestamps[head]);
   }
   ```

3. **Kiểm tra cửa sổ burst (tra chỉ số trực tiếp `O(1)`, không quét vòng lặp):**
   Vì `timestamps` không giảm, có `>= burstLimit` mục nằm trong `burstWindowNanos` **khi và chỉ khi** mục gần nhất thứ `burstLimit` vẫn nằm trong `burstWindowNanos`:
   ```java
   long burstWaitNanos = 0L;
   if (size >= burstLimit) {
       int burstIdx = (head + size - burstLimit) % timestamps.length;
       long ageNanos = nowNanos - timestamps[burstIdx];
       if (ageNanos < burstWindowNanos) {
           burstWaitNanos = burstWindowNanos - ageNanos;
       }
   }
   ```

4. **Gộp vi phạm đồng thời và làm tròn `Retry-After`:**
   ```java
   long waitNanos = Math.max(sustainedWaitNanos, burstWaitNanos);
   if (waitNanos > 0L) {
       long retryAfterSeconds = Math.max(1L, (waitNanos + 999_999_999L) / 1_000_000_000L);
       return RateLimitDecision.reject(retryAfterSeconds); // không sửa ring buffer
   }
   int tail = (head + size) % timestamps.length;
   timestamps[tail] = nowNanos;
   size++;
   lastTimestampNanos = nowNanos;
   return RateLimitDecision.allow();
   ```

**Vì sao cách này bảo đảm phục hồi `RL-5`:**
- `waitNanos = max(sustainedWaitNanos, burstWaitNanos)` thỏa mãn **cả hai** cửa sổ cùng lúc khi hai ngưỡng đều bị vượt.
- Phép chia làm tròn lên `(waitNanos + 999_999_999L) / 1_000_000_000L` bảo đảm `retryAfterSeconds * 1e9 >= waitNanos`, nên client chờ đủ `Retry-After` giây sẽ đến tại `now' >= blockingTimestamp + W` và không bị thử lại quá sớm.
- `Math.max(1L, ...)` bảo đảm `Retry-After` luôn là số nguyên dương tính theo giây (`>= 1`, chuẩn RFC 9110 §10.2.3).

---

## 9. Vòng đời bộ nhớ, thu hồi và hành vi khi khởi động lại

### Ngân sách bộ nhớ
| Loại khóa | Ring buffer | Ước tính tổng mỗi khóa (JVM 64-bit bật compressed OOPs) | Ở `maxKeys = 50,000` |
|---|---:|---:|---:|
| `(userId, SWIPE)` | `long[36]` (288 B) | ~392 B | ~19.6 MB |
| `(userId, SEND_MESSAGE)` | `long[12]` (96 B) | ~200 B | ~10.0 MB |

So với cấu hình heap Kaggle cố định (`-Xmx2g`), `maxKeys = 50,000` ghìm dung lượng heap tối đa của rate limiter ở mức **≤ 20 MB (< 1% heap)** mà vẫn bao trọn tập 50,000 người dùng của bộ benchmark.

### Hết hạn khóa rảnh và dọn dẹp hai tầng
- **Quy tắc hết hạn:** Một khóa hết hiệu lực khi `nowNanos - state.lastTimestampNanos >= sustainedWindowNanos` (60 s). Lúc đó mọi timestamp trong ring buffer đều đã hết tuổi nên xóa khóa không làm mất trạng thái hạn mức nào.
- **Tầng 1, quét định kỳ / khấu hao:** Một lượt quét cơ hội không chặn chạy khi `nowNanos - lastCleanupNanos >= cleanupIntervalNanos` (mặc định `60 s`), được khóa bằng `AtomicBoolean cleanupInProgress` để chỉ tối đa 1 luồng đi quét còn các luồng request khác chạy bình thường. Quét duyệt khóa và xóa mục hết hạn bằng `buckets.computeIfPresent` an toàn tranh chấp.
- **Tầng 2, quét theo nhu cầu khi chạm trần:** Khi có khóa **mới** đến mà `buckets.size() >= maxKeys`, bộ giới hạn chạy đồng bộ một lượt thu hồi khóa hết hạn trước khi kết luận hết dung lượng.

### Hành vi khi cạn dung lượng (không âm thầm đẩy khóa đang hoạt động)
Nếu một khóa **hoàn toàn mới** xuất hiện và `buckets.size() >= maxKeys` **ngay cả sau khi đã thu hồi hết mọi khóa quá hạn** (tức là có đủ `maxKeys` khóa khác nhau đều đang hoạt động trong cửa sổ 60 s):
- **Không loại mục đang hoạt động.** Đẩy mục đang hoạt động ra (như kiểu LRU) sẽ mở lỗ hổng để kẻ tấn công xả bộ đếm và qua mặt giới hạn.
- **Đóng an toàn (fail closed) với khóa mới chưa theo dõi:** Trả `RateLimitDecision.reject(1)` (`HTTP 429 Too Many Requests`, `Retry-After: 1`) mà không chèn khóa mới vào `buckets`, kèm một dòng log cảnh báo có tiết chế tần suất.
- **Các khóa đã theo dõi chạy bình thường:** Mọi khóa có sẵn trong `buckets` vẫn được kiểm tra bình thường mà không bị vướng trần dung lượng.
- *Lưu ý về `ConcurrentHashMap.size()`:* Vì `mappingCount()` chỉ là ước lượng khi có nhiều luồng, dùng thêm `AtomicInteger activeKeyCount` tăng khi chèn và giảm khi xóa trong `compute` / `computeIfPresent` (hoặc giữ chỗ bằng CAS nhẹ khi thêm khóa mới trước khi cấp phát `WindowState`) sẽ bảo đảm trần chặt `<= maxKeys` mà không cần khóa toàn cục.

### Hành vi khi khởi động lại và bật/tắt
- **Khởi động lại:** Toàn bộ bộ đếm nằm trong bộ nhớ JVM và **đưa về 0 khi ứng dụng khởi động lại**. Khoảng hở tối đa chỉ bằng một cửa sổ `60 s` cho mỗi lần khởi động lại. Đây là đánh đổi đã chấp nhận cho kiến trúc đơn instance (`NFR-R3`: không ghi DB, không dùng Redis).
- **Tắt và bật lại:** Điều khiển qua `app.rate-limit.enabled` (thuộc tính khởi động bất biến giống `JwtProperties`). Muốn tắt cần khởi động lại; khi `enabled = false`, `RateLimitInterceptor` không được đăng ký nên chi phí chạy bằng 0 và giữ đúng hành vi Phase 1. Bật lại sẽ bắt đầu với các cửa sổ trống.

---

## 10. Hợp đồng HTTP và thiết kế cấu hình

### Hợp đồng phản hồi HTTP 429 (`FR-14`)
Khớp với [`ApiError.java`](../../../heartlink/src/main/java/com/example/heartlink/common/error/ApiError.java) và [`JwtAuthFilter.java`](../../../heartlink/src/main/java/com/example/heartlink/common/security/JwtAuthFilter.java#L46-L51):
- **HTTP Status:** `429 Too Many Requests`
- **Headers:**
  - `Retry-After: <số nguyên giây >= 1>` (RFC 9110 §10.2.3)
  - `Content-Type: application/json;charset=UTF-8`
- **Thân phản hồi:**
  ```json
  {"error":{"code":"RATE_LIMIT_EXCEEDED","message":"Too many requests. Retry after 4 seconds."}}
  ```
  *(Tuần tự hóa qua Jackson `ObjectMapper` hoặc cấu trúc `ApiError` để đồng nhất hoàn toàn với `GlobalExceptionHandler`.)*

### Cấu hình (`application.properties` và ghi đè biến môi trường)
Theo quy ước `@ConfigurationProperties` `record` nhóm `app.*` sẵn có ([`JwtProperties.java`](../../../heartlink/src/main/java/com/example/heartlink/common/security/JwtProperties.java)):

```properties
# Rate limiting (Phase 2 synthetic demo defaults - NOT production-approved quotas)
app.rate-limit.enabled=${RATE_LIMIT_ENABLED:true}
app.rate-limit.max-keys=${RATE_LIMIT_MAX_KEYS:50000}
app.rate-limit.cleanup-interval=${RATE_LIMIT_CLEANUP_INTERVAL:60s}

app.rate-limit.swipe.sustained-limit=36
app.rate-limit.swipe.sustained-window=60s
app.rate-limit.swipe.burst-limit=12
app.rate-limit.swipe.burst-window=10s

app.rate-limit.message.sustained-limit=12
app.rate-limit.message.sustained-window=60s
app.rate-limit.message.burst-limit=6
app.rate-limit.message.burst-window=10s
```

### Kiểm tra hợp lệ lúc khởi động (Fail-Fast)
Trong compact constructor của `RateLimitProperties` (chạy ngay lúc Spring Boot khởi động khi bind cấu hình):
- `maxKeys >= 1`
- `cleanupInterval != null && !cleanupInterval.isNegative() && !cleanupInterval.isZero()`
- Với cả `swipe` và `message`:
  - `sustainedLimit >= 1` và `sustainedLimit <= 10_000` (bảo vệ bộ nhớ ring buffer)
  - `burstLimit >= 1` và `burstLimit <= sustainedLimit`
  - `sustainedWindow > 0`, `burstWindow > 0` và `burstWindow <= sustainedWindow`
- Bất kỳ vi phạm nào đều dừng khởi động ứng dụng ngay với `IllegalArgumentException` rõ ràng, tuyệt đối không âm thầm lùi về mặc định hay tắt lớp bảo vệ.

### Tương thích với bộ test sẵn có và benchmark baseline
- **`Phase1ApiTests.java` (phát hiện quan trọng đã kiểm chứng):** [`Phase1ApiTests.java:121-135`](../../../heartlink/src/test/java/com/example/heartlink/Phase1ApiTests.java#L121-L135) gửi **7 request `POST /api/v1/matches/{matchId}/messages`** từ user `a` trong `< 1 s` (6 body sai định dạng + 1 body hợp lệ), sẽ đụng trần burst `6 / 10 s` khi đếm trước validation. Vì vậy, `Phase1ApiTests` đặt `"app.rate-limit.enabled=false"` trong `@SpringBootTest(properties = ...)` để giữ cô lập hồi quy chức năng Phase 1, còn các bài test tích hợp rate-limit riêng chạy với `app.rate-limit.enabled=true`.
- **Benchmark baseline S1-S7 trên Kaggle:** Các kịch bản tải nặng sẵn có (như `S7b_send_hot_match`, nơi 2 user gửi hàng nghìn tin nhắn trong 30 s và kỳ vọng `ok=(201,)`) có thể chạy với `RATE_LIMIT_ENABLED=false` cho đối chứng baseline, và bật `RATE_LIMIT_ENABLED=true` cho các kịch bản rate-limit riêng của Phase 2 (`RL-1a`-`RL-5` + đo chi phí tải hỗn hợp).

---

## 11. Chiến lược kiểm thử và các điểm chặn (Seam)

Các bài test đi qua **đúng những seam** mà caller production sử dụng, tránh mock nội bộ:
1. **Unit test thuần (`SlidingWindowRateLimiterTests`)** gọi thẳng `SlidingWindowRateLimiter` kèm đồng hồ đơn điệu giả `LongSupplier` (chạy nhanh, tất định, không cần Spring context).
2. **Test đồng thời đa luồng thật** (ngay trong `SlidingWindowRateLimiterTests`, dùng `ExecutorService` + `CyclicBarrier`).
3. **Test tích hợp Spring WebMVC / HTTP (`RateLimitInterceptorTests` / `RateLimitApiTests`)** dùng `MockMvc` + `JwtAuthFilter` + `RateLimitInterceptor` + bean service thật/mock để xác nhận không có lời gọi service/DB nào sau khi trả `429` và kiểm tra đủ hợp đồng HTTP.
4. **Kiểm chứng benchmark 3 lần chạy trên Kaggle** (`RL-1a`-`RL-5` + tác động p95 chat/đọc dưới tải hỗn hợp theo Issue #16).

### Ánh xạ đầy đủ các ca kiểm thử bắt buộc

| # | Ca kiểm thử bắt buộc | Tầng test và Seam | Nội dung xác minh |
|---|---|---|---|
| 1 | **Biên giới hạn duy trì** | Unit (`SlidingWindowRateLimiter`) | Gửi rải đều trong trần burst (`<= 12/10s` swipe; `<= 6/10s` tin nhắn): lượt swipe thứ 36 / tin thứ 12 qua; lượt 37 / tin 13 bị từ chối `429`. |
| 2 | **Biên giới hạn burst** | Unit | Gửi dồn trong 10 s: lượt swipe thứ 12 / tin thứ 6 qua; lượt 13 / tin 7 bị từ chối `429`. |
| 3 | **Hành vi tại biên cửa sổ trượt** | Unit (đồng hồ đơn điệu giả) | Gửi 12 swipe ở `t = 9.0s`, tua tới `t = 10.5s` (sau 1.5 s): lượt 13 **bị từ chối** (chứng minh không bị lọt 2× kiểu fixed-window); tua tới `t = 19.0s`: thành công. |
| 4 | **Request đồng thời đúng bằng trần** | Đồng thời thật (`CyclicBarrier`, 12 / 6 luồng) | Cả 12 swipe đồng thời (hoặc 6 tin nhắn đồng thời) đều thành công; 0 lượt bị từ chối. |
| 5 | **Request đồng thời vượt trần** | Đồng thời thật (`CyclicBarrier`, 32 luồng) | Đúng 12 swipe (hoặc 6 tin nhắn) được phép; 20 (hoặc 26) lượt còn lại nhận `429`; không bao giờ vượt trần. |
| 6 | **Cô lập giữa các thành viên khác nhau** | Unit + HTTP (`MockMvc` cùng `127.0.0.1`) | Member A chạm `429` (`RL-3a`/`RL-3b`); Member B sau cùng IP vẫn nhận `100%` `201` (`RL-4`). |
| 7 | **Hạn mức tin nhắn toàn cục qua nhiều match** | HTTP (`MockMvc`) + Đồng thời | Member A gửi 3 tin tới `matchId=1` và 3 tin tới `matchId=2` trong <10 s -> tin thứ 7 tới `matchId=3` trả `429`. |
| 8 | **Loại trừ GET và các endpoint auth công khai** | HTTP (`MockMvc`) | Dùng cạn hạn mức swipe + tin nhắn của Member A; xác nhận `GET /api/v1/matches/{id}/messages`, `GET /api/v1/recommendations`, `GET /api/v1/matches` và `POST /api/v1/auth/login` không bị rate-limit. |
| 9 | **Tính toán `Retry-After`** | Unit (đồng hồ giả) | Kiểm tra riêng vi phạm burst, riêng vi phạm duy trì, vi phạm cả hai (`max(sustained, burst)`), làm tròn lên phần lẻ giây (`>= 1`) và không sửa cửa sổ khi các lần thử lại bị từ chối. |
| 10 | **Phục hồi sau hết hạn** | Unit + HTTP (`MockMvc` + đồng hồ giả) | Kích `429`, đọc `Retry-After = R`, tua đồng hồ thêm `R` giây -> request kế tiếp trả `201` (`RL-5`). |
| 11 | **Hết hạn bộ nhớ và dọn dẹp** | Unit (đồng hồ giả) | Ghi nhận N khóa, tua đồng hồ `>= 60 s`, gọi `evictExpired()` / request kế tiếp -> `trackedKeyCount()` về 0; dọn dẹp chạy song song với `tryConsume` không làm mất khóa đang hoạt động. |
| 12 | **Hành vi chạm trần (`maxKeys`)** | Unit (`maxKeys = 2`) | Lấp đầy 2 khóa đang hoạt động -> khóa thứ 3 bị từ chối (`429`, `Retry-After: 1`) mà không đẩy khóa 1 hay khóa 2; tua đồng hồ `>= 60 s` -> khóa hết hạn được thu hồi và khóa thứ 3 thành công. |
| 13 | **Hành vi khi khởi động lại ứng dụng** | Unit / Spring context mới | Dùng cạn hạn mức trên instance 1, tạo mới `SlidingWindowRateLimiter` (mô phỏng restart) -> hạn mức về trống và request thành công. |
| 14 | **Hành vi khi tắt limiter** | Tích hợp Spring (`app.rate-limit.enabled=false`) | Gửi >24 swipe và >12 tin nhắn trong 1 s -> `0` phản hồi `429`; không đăng ký bean/interceptor `RateLimitInterceptor`; `Phase1ApiTests` chạy xanh nguyên trạng. |
| 15 | **Không gọi service/DB sau khi từ chối** | HTTP (`MockMvc` dùng spy/mock `SwipeService` & `ChatService`) | Gửi 13 swipe (hoặc 7 tin nhắn) -> xác nhận `SwipeService.swipe` chỉ được gọi **đúng 12 lần** (hoặc `ChatService.send` **đúng 6 lần**), chứng minh request bị từ chối không đi tới service hay PostgreSQL (`NFR-R3`). |

---

## 12. Rủi ro hiệu năng và đánh đổi

| Rủi ro / Đánh đổi | Tác động | Cách giảm thiểu |
|---|---|---|
| **Mất trạng thái trong bộ nhớ khi khởi động lại** | Tối đa 1 cửa sổ 60 s lịch sử rate-limit bị đặt lại trong lần restart. | Ghi rõ và chấp nhận cho phạm vi đơn instance Phase 2 (`NFR-R3`); không ghi DB, không dùng Redis. |
| **Fail-closed khi cạn `maxKeys`** | Nếu >50,000 thành viên khác nhau cùng hoạt động trong một cửa sổ 60 s, khóa hoàn toàn mới chưa theo dõi sẽ nhận `429` (`Retry-After: 1`) cho tới khi khóa hết hạn được dọn. | Mặc định `maxKeys = 50,000` bao trọn toàn bộ tập 50,000 người dùng benchmark; bảo vệ heap và chặn lỗ hổng xả khóa đang hoạt động; chỉnh được qua `RATE_LIMIT_MAX_KEYS`. |
| **Bộ nhớ mỗi khóa tăng theo `sustainedLimit`** | Ring buffer cấp phát `8 * sustainedLimit` byte cho mỗi khóa hoạt động. | Với `36` và `12`, heap tối đa là ≤ 20 MB; bước kiểm tra lúc khởi động chặn trần `sustainedLimit <= 10,000`. |
| **Đỉnh trễ quét cơ hội trên một luồng** | Nếu `50,000` khóa hết hạn cùng lúc, luồng duy nhất kích hoạt dọn định kỳ sẽ quét 50k phần tử map (~1-3 ms). | Chặn bằng `AtomicBoolean` (tại một thời điểm chỉ 1 luồng quét, các luồng khác không bị khóa); có thể chuyển sang luồng định kỳ nhẹ (`@Scheduled` hoặc daemon `ScheduledExecutorService`) nếu số đo p99 trên Kaggle cho thấy có độ trễ đuôi do quét. |
| **Đếm trước validation với request sai định dạng** | Client đã xác thực gửi payload lỗi vẫn tốn hạn mức (chủ đích để chặn bot spam), ảnh hưởng tới `Phase1ApiTests` dòng 121-135. | `Phase1ApiTests` tắt rõ ràng rate limiting (`app.rate-limit.enabled=false`); `RateLimitApiTests` riêng kiểm chứng từ chối trước validation. |

---

## 13. Truy vết yêu cầu

| Nguồn | Yêu cầu / Kịch bản | Được xử lý tại |
|---|---|---|
| [`requirements.md`](../analysis/requirements.md) | `BR-9` (giới hạn theo thành viên và hành động; không chặn người dùng bình thường) | §1, §6, §10 |
| [`requirements.md`](../analysis/requirements.md) | `FR-14` (`429` + `Retry-After`) | §8, §10 |
| [`requirements.md`](../analysis/requirements.md) | `NFR-R1` (`≤ 0.1%` chặn nhầm trên mô hình bình thường) | §2, §8, §11 |
| [`requirements.md`](../analysis/requirements.md) | `NFR-R2` (`≥ 3×` đỉnh mô hình bình thường) | §1, §10 |
| [`requirements.md`](../analysis/requirements.md) | `NFR-R3` (không ghi bộ đếm xuống DB theo từng request trên hot path) | §3, §4, §11 (#15) |
| [`requirements.md`](../analysis/requirements.md) | `NFR-R4` (benchmark tải bình thường + burst lạm dụng) | §10, §11 |
| [`requirements.md`](../analysis/requirements.md) | `NFR-P3` (ngân sách p95 chat/đọc dưới tải hỗn hợp) | §4, §7, §11 |
| [`rate-limit-evidence-and-model.md`](../analysis/rate-limit-evidence-and-model.md) | `RL-1a`-`RL-5`, Quyền riêng tư & Bàn giao Issue #17 | §1, §2, §6, §8, §10, §11 |
| GitHub Issue #17 | Limiter đơn instance, `429` + `Retry-After`, tắt/hoàn tác được, hành vi restart | §1-§12 |
