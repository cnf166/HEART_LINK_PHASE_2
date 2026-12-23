# Heartlink Phase 2 — Giới hạn Bằng chứng Rate-Limit, Mô hình Người dùng Bình thường và Hợp đồng Kiểm thử

**Trạng thái:** Giả định thiết kế đề xuất cho Phase 2 phục vụ đánh giá và benchmark demo (Issue [#16](https://github.com/cnf166/HEART_LINK_PHASE_2/issues/16)).  
**Chưa được phê duyệt cho Production:** Các mức giới hạn đề xuất trong tài liệu này là **giả định thiết kế tổng hợp (synthetic) phục vụ kiểm thử Phase 2**, **KHÔNG PHẢI** tần suất request thực tế đo được trên production và **KHÔNG PHẢI** quota production đã được product owner phê duyệt. Việc triển khai lên production bắt buộc phải có dữ liệu sử dụng thực tế đảm bảo quyền riêng tư và có sự phê duyệt rõ ràng từ product owner.

**Các nguồn chính đã được xác minh trong repository này:**
- [requirements.md](./requirements.md) (`BR-9`, `FR-14`, `NFR-R1`–`NFR-R4`, §2, §3, §6.3, §6.4, §8 A6, §9)
- [SwipeController.java](../../../heartlink/src/main/java/com/example/heartlink/swipe/SwipeController.java) và [SwipeService.java](../../../heartlink/src/main/java/com/example/heartlink/swipe/SwipeService.java)
- [ChatController.java](../../../heartlink/src/main/java/com/example/heartlink/chat/ChatController.java) và [ChatService.java](../../../heartlink/src/main/java/com/example/heartlink/chat/ChatService.java)
- [JwtAuthFilter.java](../../../heartlink/src/main/java/com/example/heartlink/common/security/JwtAuthFilter.java) và [CurrentUser.java](../../../heartlink/src/main/java/com/example/heartlink/common/security/CurrentUser.java)
- [GlobalExceptionHandler.java](../../../heartlink/src/main/java/com/example/heartlink/common/error/GlobalExceptionHandler.java) và [ApiError.java](../../../heartlink/src/main/java/com/example/heartlink/common/error/ApiError.java)
- [heartlink_kaggle_bench.ipynb](https://github.com/cnf166/HEART_LINK_PHASE_2/blob/1080aea8722c4a0d8efeedb9fc90ac4e31c73f6d/heartlink/benchmark/heartlink_kaggle_bench.ipynb) (`CFG`, `S2`, `S4`, `S6`, `S7`)
- [seed.sql](../../../heartlink/seed/seed.sql)
- [RFC 9110 §10.2.3 (`Retry-After`)](https://www.rfc-editor.org/rfc/rfc9110#section-10.2.3)

---

## 1. Tính sẵn có của Dữ liệu và Giới hạn Bằng chứng

### 1.1 Những gì repository chứng minh được (bằng chứng thực tế)

| Phát hiện | Nguồn chính |
|---|---|
| Không có log request production, dấu vết timestamp theo từng thành viên, hay phân phối p99 của người dùng thật nào tồn tại trong repository. | [requirements.md](./requirements.md) §2, `BR-9`, §6.3, §8 A6; [seed.sql](../../../heartlink/seed/seed.sql) (chỉ có dữ liệu seed giả lập); cập nhật phạm vi nhóm Issue #16 (`2026-12-02`). |
| Hiện tại chưa có bộ giới hạn tốc độ (rate limiter) nào trên các endpoint swipe hoặc chat. | [SwipeController.java](../../../heartlink/src/main/java/com/example/heartlink/swipe/SwipeController.java), [ChatController.java](../../../heartlink/src/main/java/com/example/heartlink/chat/ChatController.java), [JwtAuthFilter.java](../../../heartlink/src/main/java/com/example/heartlink/common/security/JwtAuthFilter.java), [requirements.md](./requirements.md) §1 P6. |
| Endpoint ghi thao tác swipe là `POST /api/v1/swipes`, nhận `SwipeRequest(targetId, action)` (`like` \| `pass`) và trả về `201 Created`. | [SwipeController.java](../../../heartlink/src/main/java/com/example/heartlink/swipe/SwipeController.java#L16-L39), [SwipeService.java](../../../heartlink/src/main/java/com/example/heartlink/swipe/SwipeService.java#L31-L61). |
| Endpoint gửi tin nhắn là `POST /api/v1/matches/{matchId}/messages`, nhận `SendMessageRequest(content)` (1–2.000 ký tự không rỗng) và trả về `201 Created`. `GET /api/v1/matches/{matchId}/messages` là đọc/polling lịch sử chat (được theo dõi riêng ở P4 / Issues #11–#12) và không phải là hành động gửi tin nhắn. | [ChatController.java](../../../heartlink/src/main/java/com/example/heartlink/chat/ChatController.java#L16-L43), [ChatService.java](../../../heartlink/src/main/java/com/example/heartlink/chat/ChatService.java#L28-L56). |
| Danh tính thành viên đã xác thực (`Long userId`) được trích xuất từ `Authorization: Bearer <jwt>` trong `JwtAuthFilter` và gắn vào `CurrentUser.ID` trước khi controller thực thi—không cần truy vấn PostgreSQL. | [JwtAuthFilter.java](../../../heartlink/src/main/java/com/example/heartlink/common/security/JwtAuthFilter.java#L21-L57), [CurrentUser.java](../../../heartlink/src/main/java/com/example/heartlink/common/security/CurrentUser.java#L5-L12). |
| Các phản hồi lỗi API tuân theo định dạng JSON `{"error":{"code":"...","message":"..."}}`. | [ApiError.java](../../../heartlink/src/main/java/com/example/heartlink/common/error/ApiError.java), [GlobalExceptionHandler.java](../../../heartlink/src/main/java/com/example/heartlink/common/error/GlobalExceptionHandler.java), [JwtAuthFilter.java](../../../heartlink/src/main/java/com/example/heartlink/common/security/JwtAuthFilter.java#L50-L51). |

### 1.2 Những gì repository không thể chứng minh (giới hạn rõ ràng)

1. **Tần suất request và mức burst thực tế của con người:** Vì không có telemetry production hay log phiên người dùng, repository này không thể xác định các mức p50/p95/p99 thực tế về tốc độ swipe hay gửi tin nhắn của mỗi thành viên, quy luật theo khung giờ trong ngày, hay phân phối hành vi lạm dụng ngoài thực tế.
2. **Benchmark Kaggle KHÔNG PHẢI là bằng chứng về người dùng thật:** [heartlink_kaggle_bench.ipynb](https://github.com/cnf166/HEART_LINK_PHASE_2/blob/1080aea8722c4a0d8efeedb9fc90ac4e31c73f6d/heartlink/benchmark/heartlink_kaggle_bench.ipynb) (`CFG`, `SEED=42`, `N_USERS=50_000`) chạy các trình tạo tải giả lập không có thời gian nghỉ (`zero-think-time`) (`S2_swipe_uniform` với 1–64 client, `S4` Zipf 1.2 với 32 client, `S6_mixed_sessions` lặp 1 lần lấy gợi ý + 5 lần swipe liên tiếp ngay lập tức, và `S7a`/`S7b` với 32 client) đặt cùng trên một máy qua loopback (`127.0.0.1`). Các con số này đo thông lượng/độ trễ của server dưới tải đồng thời giả lập, **không phải** hành vi của con người.
3. **Ghi chú về yêu cầu (đối chiếu với [requirements.md](./requirements.md)):** `requirements.md` định nghĩa `BR-9`, `FR-14`, và `NFR-R1`–`NFR-R4` (không có `NFR-R5` trong `requirements.md`; cũng lưu ý một điểm chưa đồng bộ nhỏ ở dòng 79 của `requirements.md` ghi "Phase 2 only adds FR-12 and FR-13" dù dòng 96 đã thêm `FR-14 *(new)*`). Tài liệu này bám sát `BR-9`, `FR-14`, và `NFR-R1`–`NFR-R4` mà không viết lại `requirements.md`.

### 1.3 Bằng chứng thực tế vs. Giả định tổng hợp

| Phân loại | Ví dụ | Trạng thái |
|---|---|---|
| **Bằng chứng thực tế trong repo** | Đường dẫn endpoint, sự sẵn có của `CurrentUser.ID` từ `JwtAuthFilter`, định dạng JSON `ApiError`, chưa có bộ giới hạn nào, không có log production, kiến trúc triển khai 1 instance Spring Boot + PostgreSQL 16. | Đã xác minh từ các file trong repository. |
| **Giả định tổng hợp Phase 2** | Tốc độ duy trì/burst mô phỏng của người dùng bình thường, giới hạn demo đề xuất gấp 3 lần, kịch bản benchmark bình thường/lạm dụng mô phỏng. | **Chỉ là giả định** — được gắn nhãn rõ `SYNTHETIC` trong mọi tài liệu/kết quả kiểm thử; không phải bằng chứng production hay quota production đã duyệt. |

---

## 2. Phạm vi: Giới hạn theo Tài khoản (Account-Level) vs. theo IP (IP-Level)

Kết luận về giới hạn theo tài khoản và theo IP được tách biệt hoàn toàn:

### 2.1 Phạm vi theo tài khoản (được khuyến nghị cho Phase 2)

- **Khóa (Key):** `(userId, action)` trong đó `userId` là `CurrentUser.ID` (`Long`) do `JwtAuthFilter` thiết lập, và `action` là một trong hai giá trị:
  - `SWIPE` → `POST /api/v1/swipes`
  - `SEND_MESSAGE` → `POST /api/v1/matches/{matchId}/messages` (**tính gộp toàn cục theo từng thành viên trên mọi phòng chat**, không tách theo `matchId`, để bot không thể nhân tốc độ gửi tin bằng cách spam dàn trải qua nhiều match cùng lúc)
- **Lý do chọn theo tài khoản:** Khớp trực tiếp với `BR-9` ("Giới hạn áp dụng theo từng tài khoản thành viên và từng hành động (swipe, message)") và phần `Actors` ("Abusive client: Bot hoặc script sử dụng tài khoản thành viên hợp lệ"). Vì `userId` đã được xác thực trong `JwtAuthFilter` trước khi vào controller/service, việc chặn có thể thực hiện trong bộ nhớ (in-memory) ngay tại ranh giới HTTP/controller **trước khi** chạm tới `SwipeService`, `ChatService`, hoặc PostgreSQL—đáp ứng `NFR-R3` (không ghi bộ đếm xuống database trên hot path) và đảm bảo các request spam lỗi/trùng lặp từ bot đã xác thực bị chặn trước khi tiêu tốn kết nối DB.

### 2.2 Hạn chế của việc giới hạn theo IP (nằm ngoài phạm vi Issue #16 / #17)

- **Rủi ro chặn nhầm trên IP dùng chung:** Nhiều người dùng thật thường xuyên dùng chung một địa chỉ IP công cộng (Wi-Fi gia đình, NAT trường học/văn phòng, Carrier-Grade NAT mạng di động). Áp dụng quota theo IP sẽ phạt nhầm những người dùng vô tội đứng sau cùng một IP và vi phạm `BR-9` cũng như `NFR-R1` (tỷ lệ chặn nhầm ≤ 0,1%).
- **Hiệu ứng loopback khi benchmark:** Trên môi trường Kaggle cố định (4 vCPU / 32 GB, chạy chung app + PostgreSQL + trình tạo tải), mọi người dùng ảo đều xuất phát từ `127.0.0.1`. Giới hạn theo IP sẽ gộp toàn bộ người dùng giả lập vào chung một rổ (bucket).
- **Các endpoint chưa xác thực:** Bảo vệ theo IP cho các endpoint công khai `/api/v1/auth/**` là một bài toán bảo mật/hạ tầng riêng và nằm ngoài phạm vi Phase 2 (`requirements.md` §2 Out of scope).

---

## 3. Mô hình Hành vi Người dùng Bình thường (Giả định Tổng hợp)

Vì không có tập dữ liệu thực tế theo từng thành viên, `NFR-R2` yêu cầu định nghĩa rõ mô hình hành vi người dùng bình thường trên hai khung thời gian cho mỗi hành động:

- **Cửa sổ duy trì (`60 giây` - Sustained window):** Phản ánh mức độ tương tác liên tục trong một phút sử dụng bình thường của con người.
- **Cửa sổ bùng phát (`10 giây` - Burst window):** Phản ánh các đợt thao tác nhanh ngắn hạn tự nhiên (ví dụ: lướt bỏ qua nhanh vài hồ sơ hoặc gửi 2 tin nhắn ngắn liên tiếp) mà không cho phép lưu lượng tốc độ bot kéo dài.

### 3.1 Hồ sơ bình thường mô phỏng *(SYNTHETIC — Giả định Thiết kế)*

| Hành động | Endpoint | Tốc độ duy trì mô phỏng (cửa sổ 60s) | Đỉnh burst mô phỏng (cửa sổ 10s) | Cơ sở hành vi |
|---|---|---:|---:|---|
| **Swipe** | `POST /api/v1/swipes` | **12 request / 60s** *(TB 1 swipe mỗi 5,0s)* | **4 request / 10s** *(TB 1 swipe mỗi 2,5s)* | Con người xem hồ sơ đọc tên/bio và quyết định like hay pass ở mức ~1 hồ sơ mỗi 5s trong suốt 1 phút, thi thoảng có đợt lướt pass nhanh trong 10s với tốc độ gấp đôi. |
| **Gửi tin nhắn** | `POST /api/v1/matches/{matchId}/messages` | **4 request / 60s** *(TB 1 tin mỗi 15,0s)* | **2 request / 10s** *(TB 1 tin mỗi 5,0s)* | Con người đọc tin nhắn trả lời và gõ phản hồi (1–2.000 ký tự) duy trì khoảng ~4 tin/phút trên các cuộc trò chuyện đang mở, thi thoảng có đợt 10s gửi 2 tin ngắn liên tiếp. |

---

## 4. Giới hạn Demo Đề xuất cho Phase 2 và Lý giải Hệ số 3×

Theo `NFR-R2`, mỗi giới hạn đề xuất được đặt ở mức **tối thiểu gấp 3 lần** đỉnh bình thường mô phỏng ở cả hai chiều duy trì và burst, giúp người dùng thật có khoảng đệm rộng rãi (`BR-9`, `NFR-R1` ≤ 0,1% chặn nhầm) trong khi vẫn kiềm chế được script/bot.

### 4.1 Giới hạn demo đề xuất *(SYNTHETIC — Chỉ phục vụ Đánh giá Phase 2)*

| Hành động | Phạm vi khóa (Key) | Giới hạn duy trì đề xuất (60s) | Hệ số so với mức duy trì mô phỏng | Giới hạn burst đề xuất (10s) | Hệ số so với mức burst mô phỏng |
|---|---|---:|---:|---:|---:|
| **Swipe** | `(userId, SWIPE)` | **36 request / 60s** *(0,60 req/s)* | `36 / 12 = 3,0×` | **12 request / 10s** *(1,20 req/s)* | `12 / 4 = 3,0×` |
| **Gửi tin nhắn** | `(userId, SEND_MESSAGE)` *(toàn cục mọi match)* | **12 request / 60s** *(0,20 req/s)* | `12 / 4 = 3,0×` | **6 request / 10s** *(0,60 req/s)* | `6 / 2 = 3,0×` |

### 4.2 Kiểm tra tính nhất quán về toán học và hành vi

- **Tuân thủ chính xác hệ số 3× (`NFR-R2`):**
  - Swipe duy trì: `12 × 3 = 36` req / 60s ✅
  - Swipe burst: `4 × 3 = 12` req / 10s ✅
  - Tin nhắn duy trì: `4 × 3 = 12` req / 60s ✅
  - Tin nhắn burst: `2 × 3 = 6` req / 10s ✅
- **Tính nhất quán giữa hai cửa sổ thời gian:**
  - Với **Swipe**, `12 req / 10s` < `36 req / 60s` < `6 × 12 = 72 req / 60s`. Người dùng có thể burst ở tốc độ `1,2 req/s` trong 10s, nhưng không thể duy trì `1,2 req/s` suốt cả một phút.
  - Với **Gửi tin nhắn**, `6 req / 10s` < `12 req / 60s` < `6 × 6 = 36 req / 60s`. Người dùng có thể burst ở tốc độ `0,6 req/s` trong 10s, nhưng không thể duy trì `0,6 req/s` suốt cả một phút.
- **Phân tách rõ ràng hành vi lạm dụng:** Các kịch bản kiểm thử lạm dụng ở mục §5 bắn tải gấp **2 lần giới hạn đề xuất** (**gấp 6 lần mức bình thường mô phỏng**), đảm bảo ranh giới tách biệt sạch sẽ giữa hành vi bình thường và lạm dụng bất kể sai số đồng hồ (timer jitter) nhỏ.
- **Giữ nguyên các điểm chưa chắc chắn:** Các con số này là **giả định demo đề xuất cho Phase 2**. Chúng chưa được kiểm chứng trên phiên người dùng Heartlink thực tế; mọi kế hoạch lên production đều phải xem xét lại bằng dữ liệu tổng hợp thực tế an toàn về quyền riêng tư và được product owner ký duyệt.

---

## 5. Hợp đồng Kiểm thử Xác định (Deterministic Test Contract) cho Issue #17

Phần này định nghĩa các kịch bản xác minh và benchmark xác định mà Issue #17 phải đáp ứng. Mọi kết quả benchmark phải được gắn nhãn `profile_source: "SYNTHETIC_PHASE2_MODEL"` và chạy trên môi trường Kaggle cố định (4 vCPU / 32 GB) theo quy tắc đo trung vị/khoảng biến thiên của 3 lần chạy (`requirements.md` §6.4).

### 5.1 Tóm tắt các kịch bản

| ID | Kịch bản | Hành động mục tiêu | Lịch bắn tải (mỗi tài khoản thử nghiệm) | Tổng request / tài khoản | Hành vi chấp nhận / từ chối kỳ vọng |
|---|---|---|---|---:|---|
| **RL-1a** | Bình thường mô phỏng — Swipe | `POST /api/v1/swipes` | 12 req rải đều trong 60s (1 req mỗi 5,0s), cộng thêm một đợt burst bình thường 10s gồm 4 req (1 req mỗi 2,5s) trong một cửa sổ 60s khác vẫn giữ ≤ 12 req / 60s | 24 req (qua 2 cửa sổ 60s) | **0% bị từ chối bởi HTTP 429** (nghiêm ngặt ≤ 0,1% ngân sách chặn nhầm theo `NFR-R1`). |
| **RL-1b** | Bình thường mô phỏng — Tin nhắn | `POST /api/v1/matches/{matchId}/messages` | 4 req rải đều trong 60s (1 req mỗi 15,0s), cộng thêm một đợt burst bình thường 10s gồm 2 req (1 req mỗi 5,0s) trong một cửa sổ 60s khác vẫn giữ ≤ 4 req / 60s | 8 req (qua 2 cửa sổ 60s) | **0% bị từ chối bởi HTTP 429** (nghiêm ngặt ≤ 0,1% ngân sách chặn nhầm theo `NFR-R1`). |
| **RL-2a** | Lạm dụng kéo dài — Swipe | `POST /api/v1/swipes` | **≥ 72 req / 60s** từ 1 tài khoản (VD: 72 req với nhịp 1 req mỗi `0,833s` trong 60s = 2× giới hạn duy trì đề xuất) | ≥ 72 req / 60s | Tối đa **36 request** được chấp nhận trong bất kỳ cửa sổ 60s nào; toàn bộ phần dư (≥ 36) bị từ chối với **HTTP 429** kèm header `Retry-After` hợp lệ. |
| **RL-2b** | Lạm dụng kéo dài — Tin nhắn | `POST /api/v1/matches/{matchId}/messages` | **≥ 24 req / 60s** từ 1 tài khoản (VD: 24 req với nhịp 1 req mỗi `2,5s` trong 60s = 2× giới hạn duy trì đề xuất, có thể chia sang ≥ 2 match để kiểm chứng phạm vi toàn cục theo user) | ≥ 24 req / 60s | Tối đa **12 request** được chấp nhận trong bất kỳ cửa sổ 60s nào trên mọi match; toàn bộ phần dư (≥ 12) bị từ chối với **HTTP 429** kèm header `Retry-After` hợp lệ. |
| **RL-3a** | Lạm dụng burst — Swipe | `POST /api/v1/swipes` | **≥ 24 req / 10s** từ 1 tài khoản (VD: 24 req bắn 1 req mỗi `0,40s` trong 10s = 2× giới hạn burst đề xuất) | ≥ 24 req / 10s | Tối đa **12 request** được chấp nhận trong cửa sổ burst 10s; ≥ 12 request còn lại bị từ chối với **HTTP 429** kèm header `Retry-After` hợp lệ. |
| **RL-3b** | Lạm dụng burst — Tin nhắn | `POST /api/v1/matches/{matchId}/messages` | **≥ 12 req / 10s** từ 1 tài khoản (VD: 12 req bắn 1 req mỗi `0,80s` trong 10s = 2× giới hạn burst đề xuất) | ≥ 12 req / 10s | Tối đa **6 request** được chấp nhận trong cửa sổ burst 10s; ≥ 6 request còn lại bị từ chối với **HTTP 429** kèm header `Retry-After` hợp lệ. |
| **RL-4** | Cô lập tài khoản (IP dùng chung) | `POST /api/v1/swipes` và `POST /api/v1/matches/{matchId}/messages` | Hai tài khoản đã xác thực khác nhau (`Member A`, `Member B`) cùng xuất phát từ **một IP kiểm thử** (`127.0.0.1` hoặc máy client chung). `Member A` chạy **RL-3a** (hoặc **RL-3b**) đến khi nhận HTTP 429; song song đó, `Member B` chạy **RL-1a** (hoặc **RL-1b**). | Member A: ≥ 24 swipe / ≥ 12 msg; Member B: 12 swipe / 4 msg | `Member A` bị chặn với **HTTP 429** khi vượt ngưỡng của chính mình; `Member B` có **0% bị từ chối HTTP 429** (chứng minh `Member A` không làm tiêu hao hạn mức của `Member B`). |
| **RL-5** | Phục hồi sau 429 (`Retry-After`) | `POST /api/v1/swipes` và `POST /api/v1/matches/{matchId}/messages` | Kích hoạt **HTTP 429** qua **RL-3a** (swipe) và **RL-3b** (tin nhắn). Lấy giá trị header `Retry-After` là `R` (số nguyên giây ≥ 1). Chờ `R` giây (cộng thêm sai số đồng hồ nhỏ phía client, VD ≤ 0,25s) rồi gửi 1 request hợp lệ tiếp theo. | Burst + 1 request phục hồi cho mỗi hành động | Phản hồi bị chặn chứa `Retry-After: <số nguyên giây>` (RFC 9110 §10.2.3) và thân JSON `ApiError`; sau khi chờ `R` giây, request tiếp theo thành công (**HTTP 201**) mà không cần can thiệp thủ công. |

### 5.2 Kiểm tra tải hỗn hợp & chi phí phụ trội (cho benchmark Issue #17)

Để thỏa mãn `NFR-R3`, `NFR-R4`, và tiêu chí nghiệm thu của Issue #17:
- Chạy lưu lượng bình thường mô phỏng (`RL-1a` / `RL-1b` trên nhiều thành viên ảo đồng thời) **cùng lúc** với các đợt lạm dụng swipe/tin nhắn (`RL-2a` / `RL-3a` từ các tài khoản lạm dụng) song song với luồng đọc chat/lấy gợi ý bình thường.
- Xác minh không có lệnh ghi bộ đếm xuống DB theo từng request (`NFR-R3`) và độ trễ p95 của luồng đọc/chat không bị suy giảm vượt quá ngân sách tải hỗn hợp (`NFR-P3`: tăng ≤ 20% so với chạy độc lập).

### 5.3 Các chỉ số bắt buộc phải báo cáo (cho mọi kịch bản)

Mỗi lần chạy trong Issue #17 phải ghi nhận:
- **Siêu dữ liệu (Metadata):** `commit_sha`, `notebook_revision`, `profile_source: "SYNTHETIC_PHASE2_MODEL"`, mã kịch bản (`RL-1a`–`RL-5`), kích thước cửa sổ, giới hạn đề xuất, và cấu hình phần cứng (4 vCPU / 32 GB).
- **Số lượng & tốc độ:** `total_requests`, `accepted_count` (`201`), `rejected_429_count`, `other_error_count`, `accepted_rps`, `rejected_rps`, và `false_positive_pct` (với hồ sơ bình thường phải `≤ 0.1%`).
- **Độ trễ & chi phí phụ trội:** `p50_ms`, `p95_ms`, `p99_ms` cho cả request được chấp nhận lẫn phản hồi bị từ chối `429`, cộng thêm chi phí phụ trội trước/sau khi bật rate limiter trên lưu lượng bình thường và p95 của luồng đọc/chat chạy song song.
- **Phục hồi & tranh chấp tài nguyên:** Các giá trị `Retry-After` ghi nhận được (min/trung vị/max theo giây), trạng thái phục hồi thành công sau khi chờ `Retry-After`, tác động lên CPU/heap của JVM, và số kết nối hoạt động / chênh lệch số lệnh ghi SQL trên PostgreSQL (xác nhận 0 lệnh ghi bộ đếm DB trên hot path).
- **Quy tắc chạy nhiều lần:** Ba lần chạy Kaggle độc lập cho mỗi phép so sánh benchmark, báo cáo bằng giá trị trung vị và khoảng biến thiên (`requirements.md` §6.4).

---

## 6. Yêu cầu về Quyền riêng tư và Vệ sinh Tài liệu (Artifact Hygiene)

Mọi tài liệu thử nghiệm, file CSV, log và báo cáo tạo ra trong Issues #16 và #17 phải tuân thủ:

1. **Không chứa định danh trực tiếp hay nội dung người dùng:** Tuyệt đối không ghi nội dung tin nhắn thô, email, mật khẩu, JWT bearer token, hay địa chỉ IP thô của client vào các file commit hoặc báo cáo benchmark.
2. **Chỉ báo cáo dữ liệu tổng hợp:** Chỉ báo cáo ID tài khoản kiểm thử giả lập (hoặc vai trò kịch bản ẩn danh như `normal_member_1`, `abusive_member_1`), tổng số request, các phân vị (percentile), và thống kê theo mã trạng thái HTTP.
3. **Gắn nhãn giả lập rõ ràng:** Mọi bảng, biểu đồ, và file JSON/CSV sinh ra từ các hồ sơ này phải ghi rõ lưu lượng là **giả lập** (`SYNTHETIC_PHASE2_MODEL`) và **không phải** hành vi người dùng thực tế trên production.
4. **Không tự ý thêm telemetry:** Không bổ sung cơ chế ghi log hay thu thập telemetry lưu lượng production nếu chưa có sự phê duyệt rõ ràng từ owner.

---

## 7. Bàn giao sang Issue #17 (`[Performance] Implement an evidence-based rate limiter`)

Issue [#17](https://github.com/cnf166/HEART_LINK_PHASE_2/issues/17) đã được gỡ chặn để triển khai demo Phase 2 theo đúng hợp đồng sau:

1. **Các endpoint trong phạm vi:**
   - `POST /api/v1/swipes` → khóa `(userId, SWIPE)`, giới hạn demo đề xuất `36 req / 60s` (duy trì) và `12 req / 10s` (burst).
   - `POST /api/v1/matches/{matchId}/messages` → khóa `(userId, SEND_MESSAGE)` tính toàn cục trên mọi match, giới hạn demo đề xuất `12 req / 60s` (duy trì) và `6 req / 10s` (burst).
   - Mọi endpoint khác (bao gồm `GET /api/v1/matches/{matchId}/messages` và `/api/v1/auth/**`) đều nằm ngoài phạm vi.
2. **Ranh giới thực thi:**
   - Thực thi **sau `JwtAuthFilter`** (sử dụng `CurrentUser.ID`) và **trước** các transaction DB của `SwipeService` / `ChatService` để các request lạm dụng (kể cả payload lỗi/trùng lặp từ bot đã xác thực) bị từ chối mà không chiếm kết nối PostgreSQL (`NFR-R3`).
3. **Nơi lưu bộ đếm & ràng buộc triển khai:**
   - Ứng dụng Spring Boot chạy 1 instance (`requirements.md` §7): dùng bộ giới hạn **in-memory** có giới hạn bộ nhớ/cơ chế dọn dẹp (eviction) và cho phép cấu hình mức giới hạn. **Không** thêm Redis, gateway bên ngoài, hay ghi bộ đếm xuống PostgreSQL theo từng request (`NFR-R3`).
   - Hỗ trợ tắt/khôi phục qua cấu hình mà không làm thay đổi dữ liệu nghiệp vụ hay hành vi của Phase 1.
4. **Hợp đồng phản hồi HTTP 429 (`FR-14`):**
   - Trạng thái: `429 Too Many Requests`
   - Header: `Retry-After: <số nguyên giây >= 1>` (RFC 9110 §10.2.3)
   - Thân phản hồi (Body): nhất quán với [ApiError.java](../../../heartlink/src/main/java/com/example/heartlink/common/error/ApiError.java), ví dụ: `{"error":{"code":"RATE_LIMIT_EXCEEDED","message":"..."}}`.
5. **Xác minh:**
   - Vượt qua các bài unit/integration test tự động cho `RL-1a`–`RL-5` (biên giới hạn, burst, duy trì, đồng thời, hành vi khi khởi động lại, cô lập tài khoản trên IP chung, phục hồi theo `Retry-After`).
   - Vượt qua so sánh benchmark Kaggle 3 lần chạy cho tải hỗn hợp bình thường + lạm dụng (`NFR-R1`, `NFR-R3`, `NFR-R4`, `NFR-P3`).
6. **Cổng kiểm duyệt Production (vẫn đang mở):**
   - Trước bất kỳ đợt triển khai production nào, phải thay thế các giả định demo tổng hợp này bằng phân phối tốc độ/burst thực tế đảm bảo quyền riêng tư và nhận được sự phê duyệt chính thức từ product owner cho các mức quota cuối cùng.