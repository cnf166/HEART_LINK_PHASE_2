# Nghiệm thu Phase 2 - Heartlink (Issue #18)

**Issue liên quan:** [#18 - `[QA] Run Phase 2 acceptance audit and publish results`](https://github.com/cnf166/HEART_LINK_PHASE_2/issues/18)  
**Nhánh mục tiêu:** `main-phase-2`  
**Kết luận tổng thể:** **Đạt** - Toàn bộ 125 bài kiểm thử đơn vị và tích hợp/đồng thời PostgreSQL 16 đều đạt (`0` lỗi, `0` vi phạm correctness); các mục tiêu P1, P2, P5 và chống trùng tin nhắn đạt trên Kaggle; P4 đạt trên local (khi bật SSE).

---

## 1. Thông tin ghim phiên bản, môi trường và cấu hình (Provenance)

### 1.1 Commit ứng dụng và benchmark

| Vai trò | Ref / Branch | Commit SHA | Ghi chú |
|---|---|---|---|
| Phase 1 gốc | `upstream/main` | `b7fd0cb593838db99cea2e165a6b9513621dbe6f` | Mốc tham chiếu Phase 1 trong Issue #3 |
| Phase 2 baseline (Issue #3) | - | `6703b4fe7c33d319a0eb9154033e9719d3e48974` | Cùng mã ứng dụng với Phase 1; mốc đối chiếu chính thức theo `requirements.md` |
| Liked-first baseline | `bench/baseline-liked-first` | `7452e03972eb8b819ea9c284bc86bb256f3d13e5` | Thêm liked-first trên khóa dòng user Phase 1 để đo riêng hiệu quả tối ưu |
| **Ứng viên cuối đã benchmark** | `main-phase-2` (PR #41) | `53b7747e88614c334a0c9ddd04f2b14a9aebf44e` | Commit ứng dụng dùng trong `docs/phase_2/report.md` |
| **HEAD kiểm toán test/docs** | `main-phase-2` | `55b71826f4de2c7341ba0dbfc4421ef681ae0cd6` | Xác nhận `git diff 53b7747..55b7182 -- heartlink/src heartlink/pom.xml` **rỗng** (mã ứng dụng giống hệt `53b7747`) |
| Notebook S1–S7 gốc (Issue #3) | - | `1080aea8722c4a0d8efeedb9fc90ac4e31c73f6d` | Dùng cho 6 lượt chạy baseline Issue #3 |
| Script stress S1–S8 (`stress.py`) | `main-phase-2` | `bdfd44b872b4ec8c1e79580931eca991b6ee3b21` | `stress_bench.ipynb` @ `5e9eaf767982ee56e8e5340b21bbea93a9f703c0` |
| Script user simulation (`bench.py`) | `main-phase-2` | `1d1faabfeed1261328ceab485e32387c209d643d` | `bench.ipynb` @ `f40533def9490d84733c09abdc7b3b5f0b35b485` |
| Script đo P4 local (`p4_idle_chats.py`) | `main-phase-2` | `d99c921f175ba5450a25fae19a41b70ddf8de93d` | Đo trực tiếp trên production API `/api/v1` |
| Notebook Issue #9 (`issue9_bench.ipynb`) | `main-phase-2` | `5410f70a9710298dc3c30cbce0037a5c36f3f5bc` | Đã có harness, chưa chạy phép đo P3 trên Kaggle |

### 1.2 Môi trường và cấu hình mặc định

| Thành phần | Môi trường Kaggle (benchmark chính) | Môi trường Local (kiểm toán 23/12/2026) |
|---|---|---|
| Phần cứng / Hệ điều hành | Kaggle CPU: 4 vCPUs (Xeon 2.20 GHz), ~31–32 GB RAM | Windows host, Docker Engine 29.9.3 |
| Runtime Java | Java 21 (app + DB + load generator cùng máy) | Java 25 LTS (biên dịch Maven `--release 21`) |
| Cơ sở dữ liệu | PostgreSQL 16.16 | PostgreSQL 16.16 (`postgres:16-alpine`, cổng `127.0.0.1:55432`) |
| Python / Load gen | Python 3.12, `k6 1.0.0` | Python 3.12.10 |
| Tập dữ liệu benchmark | 50.000 synthetic users, seed `42`, `QUICK=False` | Test DB cô lập (`heartlink_test`, `ddl-auto=create-drop`) |
| Pool & Web defaults | Spring Boot 4.1.1 defaults: HikariCP max pool = `10`, Tomcat threads = `200` | Giống mặc định (riêng các test có override rõ ràng) |

**Feature flags mặc định trong `heartlink/src/main/resources/application.properties`:**
- `app.db-admission.enabled` (`DB_ADMISSION_ENABLED`): **`false`** (`reserved-non-swipe-slots=2`).
- `app.chat-delivery.sse-enabled` (`CHAT_DELIVERY_SSE_ENABLED`): **`false`** (forward cursor `after` luôn bật; `/api/v1/chat/stream` trả `503 CHAT_STREAM_DISABLED` + `Retry-After: 60` khi tắt; giới hạn `5` kết nối/user, `2000` kết nối toàn cục).
- `app.chat-experiment.mode` (`CHAT_EXPERIMENT_MODE`): **`disabled`**.
- `app.rate-limit.enabled` (`RATE_LIMIT_ENABLED`): **`true`** (`swipe`: 36/60s & 12/10s; `message`: 12/60s & 6/10s; `max-keys=50000`). Trong kịch bản stress S1–S7, `stress.py` khởi chạy app với rate limiter tắt; `bench.py` chạy với rate limiter bật.

### 1.3 Vị trí báo cáo và dữ liệu thô (Raw Result Locations)

| Nguồn | Vị trí | Tình trạng raw artifacts |
|---|---|---|
| Baseline Issue #3 (`b7fd0cb` vs `6703b4f`) | [benchmark-baseline-report.md](benchmark/benchmark-baseline-report.md), PR #24 (`benchmark-comparison.csv`, `benchmark-runs.csv`) | Có file CSV tổng hợp đính kèm PR #24; raw ZIP từng trial không lưu trong Git |
| User simulation `f40533d` vs `7452e03` | [simulation-report-2026-12-20.md](benchmark/simulate/simulation-report-2026-12-20.md) | Đầy đủ `median [min–max]` 3 runs; raw k6/pg logs nằm ngoài Git |
| Báo cáo cuối Phase 2 (`53b7747` vs `7452e03`) | [report.md](report.md) | **Cảnh báo provenance:** chỉ ghi số median; các file ZIP/CSV raw của Kaggle và `p4.json` local chưa được commit vào repo hay đính kèm link lưu trữ công khai |
| Kết quả chi tiết từng tối ưu | [pair-likes-design.md](design/pair-likes-design.md), [recommendation-design.md](design/recommendation-design.md), [chat-retry-dedup.md](design/chat-retry-dedup.md), PR #25/#37/#40/#41/#42 | Tóm tắt số liệu từng đợt đo |

---

## 2. Kết quả kiểm thử tự động & kiểm toán Correctness (Testing Requirements)

### 2.1 Bộ kiểm thử chạy trực tiếp trên bản ứng viên cuối (23/12/2026)

Toàn bộ các bài test được chạy trên commit `55b71826f4de2c7341ba0dbfc4421ef681ae0cd6` (mã nguồn ứng dụng giống hệt `53b7747e88614c334a0c9ddd04f2b14a9aebf44e`) trước khi đánh giá nghiệm thu benchmark:

| Bộ kiểm thử | Lệnh chạy | Kết quả | Thời gian |
|---|---|---|---|
| **Java Unit + PostgreSQL 16 Integration & Concurrency** | `HEARTLINK_DB_TESTS=true ./mvnw -B test` (dùng `docker-compose.test.yml` trên `localhost:55432`) | **125 run, 0 failures, 0 errors, 0 skipped** (`BUILD SUCCESS`) | 43.4 s |
| **Benchmark Instrumentation Agent (Java)** | `./mvnw -B -f benchmark/instrumentation/pom.xml test` | **5 run, 0 failures, 0 errors, 0 skipped** (`BUILD SUCCESS`) | 9.3 s |
| **Python Benchmark Harness Unit Tests** | `python -m unittest discover -s . -p "test_*.py" -v` | **41 run, 40 passed, 1 skipped, 0 failures** *(1 test `test_async_sse_...` skip do Python hệ thống chưa cài `aiohttp`)* | 3.8 s |
| **Đặc tả OpenAPI** | `yaml.safe_load(open('heartlink/openapi.yaml'))` | **Pass** (`OPENAPI_YAML_OK`) | < 1 s |

**Chi tiết các lớp kiểm thử tích hợp/đồng thời PostgreSQL trọng yếu (trong 28/28 test classes pass):**
- `Phase1ApiTests` (`20/20`): like hai chiều đồng thời (2 luồng & 20 cặp đồng thời), duplicate swipe đồng thời (`201` + `409`), rollback nguyên tử khi lỗi insert match/notification, chặn gửi/đọc sau unmatch & cuộc đua send vs unmatch, chat retry replay + 8 luồng gửi trùng key tạo đúng 1 tin + `409` khi tái sử dụng key, recommendations loại chính mình & hồ sơ đã quẹt, liked-first, cờ `swiped_back`, phân trang cursor `after`/`next_after`.
- `RateLimitApiTests` (`2/2`): cưỡng chế hạn mức swipe và chat toàn cục qua nhiều match, kiểm tra `pg_stat_user_tables` xác nhận **0 DB tuple writes** khi trả `429` (`NFR-R3`), cô lập giữa 2 thành viên trên cùng IP `127.0.0.1` (`RL-4`), phục hồi sau `Retry-After` (`RL-5`), không giới hạn `GET` lịch sử chat.
- `ChatDeliverySseIntegrationTests` (`4/4`): Embedded Tomcat + PostgreSQL 16 - phát hint sau commit (không phát khi rollback), cô lập 4 kết nối chậm bị ngắt với client thứ 5 khỏe mạnh, khôi phục theo forward cursor từng match khi reconnect, chặn truy cập sau unmatch.
- `ChatDeliveryAdmissionWebTests` (`1/1`): 5 kết nối SSE mở đồng thời trên pool Hikari 3 slot + admission control bật không giữ database admission lease.
- `DatabaseAdmissionTests` / `DatabaseAdmissionWebTests` / `DatabaseAdmissionConfigurationTests` / `DatabaseAdmissionInterceptorTests` (`9/9`): không vượt giới hạn `P` và `P - R`, từ chối `503 SERVICE_BUSY` trước controller và không tiêu thụ quota rate limit.
- `SlidingWindowRateLimiterTests` / `RateLimitInterceptorTests` / `RateLimitPropertiesTests` / `RateLimitDisabledWebTests` (`22/22`): biên cửa sổ trượt 60s/10s, đồng thời bằng `CyclicBarrier`, dọn bộ nhớ, fail-closed ở `maxKeys`, và hành vi khi tắt limiter.
- `HeartlinkApplicationTests` (`1/1`), `ChatSendKeysTests` (`4/4`), `ChatStreamRegistryTests` (`7/7`), `ChatDeliveryCursorApiTests` (`2/2`), `ChatDeliveryDisabledTests` (`2/2`), `AuthServiceTests` (`10/10`), `RecommendationServiceTests` (`7/7`), `SwipeServiceTests` (`5/5`), và các test experimental Issue #11 (`17/17`).

### 2.2 Kiểm toán bất biến Correctness (NFR-C1 – NFR-C5)

| ID | Bất biến yêu cầu | Bằng chứng kiểm thử & benchmark | Trạng thái |
|---|---|---|---|
| **NFR-C1** | Không mất match, không trùng match khi like hai chiều đồng thời (BR-4) | `Phase1ApiTests` (20 cặp racing likes, atomic rollback); S3 Kaggle (`1.150 / 1.150` matches, `0` missing/orphan/duplicate/non-canonical/notification mismatch); Mixed simulation `bench.py` (`0` violation) | **Pass** |
| **NFR-C2** | Không tạo tin nhắn trùng khi gửi lại (BR-8) | `Phase1ApiTests` (replay, 8 luồng đồng thời → 1 tin, rollback giải phóng key); `ChatDeliverySseIntegrationTests` (replay không phát SSE thứ hai); `retry_check.py` (2 lần liên tiếp → 1 tin, 8 bản đồng thời → 1 tin, 2 tin khác nhau → 2 tin) | **Pass** *(trong cửa sổ 2 phút, cùng 1 instance)* |
| **NFR-C3** | Không gợi ý chính mình hoặc hồ sơ đã quẹt (BR-1) | `Phase1ApiTests` (`recommendationsExcludeSelfAndBothActionsButKeepIncomingLikes`, `likeIsMarkedSwipedBackWhicheverSwipeComesFirst`, `recommendationsPageByCursorAndKeepLikers`); `RecommendationServiceTests` (`7/7`) | **Pass** |
| **NFR-C4** | Không lộ/ghi tin nhắn cho người ngoài match hoặc sau khi hủy match (BR-6, BR-7) | `Phase1ApiTests` (403 non-member, 404 sau unmatch, 20 cặp racing send vs cancel); `ChatDeliverySseIntegrationTests`; S7d (`0` vi phạm trên Kaggle) | **Pass** |
| **NFR-C5** | Không deadlock; tỷ lệ lỗi/timeout < 0.1% dưới mọi tải benchmark | S3 (`0` deadlocks); `bench.py` mixed workload (`0%` lỗi, `0` deadlock); Issue #3 baseline (`0%` lỗi) | **Pass** *(trên các kịch bản đã chạy; P3/P4 Kaggle/S8 chưa chạy trên `53b7747`)* |

---

## 3. Đánh giá mục tiêu hiệu năng (Median / Range & Pass/Fail)

### 3.1 Tổng hợp theo NFR (P1 – P5 & Rate Limiting)

| Mục tiêu | Kịch bản & Môi trường | Ngưỡng yêu cầu | Phase 1 / Baseline #3 (`b7fd0cb` / `6703b4f`) | Liked-first Baseline (`7452e03`) | Ứng viên cuối (`53b7747`) | Trạng thái |
|---|---|---|---|---|---|---|
| **NFR-P1** | S1 · Gợi ý khi đã quẹt 20.000 hồ sơ, 8 clients *(Kaggle, 3 runs, có cursor `after`)* | p95 ≤ 35 ms | 52.2 `[47.2–60.1]` / 49.1 `[47.9–56.8]` ms | 58.9 ms *(range N/R)* | **22.2 ms** *(range N/R)* | **Pass** *(với cursor; lần gọi đầu không cursor: 59.9 ms)* |
| | | SQL ≤ 7.5 ms | 14.7 ms *(Phase 1 eval)* | 12.8 ms *(range N/R)* | **4.7 ms** *(range N/R)* | **Pass** |
| | | Throughput ≥ 340 req/s | 170 req/s *(Phase 1 eval)* | 192 req/s *(range N/R)* | **535 req/s** *(range N/R)* | **Pass** |
| | S1 · Người dùng mới (`H = 0`) | Không giảm hiệu năng | 5.8 ms (`6703b4f`) | 1,729 req/s, p95 7.6 ms *(no cursor, `vinh/issue-27` r1)* | 1,889 req/s, p95 6.3 ms *(`vinh/issue-27` r1)* | **Pass** *(cần ghi rõ số 3-run trên `53b7747`)* |
| **NFR-P2** | S4 · Quẹt hồ sơ nổi tiếng Zipf 1.2, 32 clients *(Kaggle, 3 runs)* | Throughput ≥ 1,235 req/s | 1,119 req/s *(Phase 1 eval)* | 1,276 req/s *(range N/R)* | **1,628 req/s** *(range N/R)* | **Pass** |
| | | Popular p95 ≤ 45 ms | 53.5 `[41.8–54.6]` / 52.6 `[43.3–54.0]` ms | 45.7 ms *(range N/R)* | **32.2 ms** *(range N/R)* | **Pass** |
| | | Giảm throughput vs uniform ≤ 5% | −14% *(Phase 1 eval)* | 9.9% *(range N/R)* | **3.6%** *(range N/R)* | **Pass** |
| **NFR-P3** | Issue #9 · Shared-pool fairness (isolated vs mixed matched-rate, 10/25/50% chat) *(Kaggle)* | Cross-workload p95 tăng ≤ 20%; Hikari acquire p95 ≤ 50 ms; lỗi < 0.1% | Chưa đo | Chưa đo | **Chưa đo** (`DB_ADMISSION_ENABLED=false`) | **Deferred (thiếu số đo Kaggle)** |
| **NFR-P4** | 1.000 cuộc chat mở không có tin mới *(Local, `p4_idle_chats.py`, 3 runs, SSE bật)* | ≤ 100 DB reads/s / 1.000 chats | 498.9 `[498.9–499.1]` / 499.0 `[498.8–499.4]` req/s *(S7e Kaggle)* | 500 reads/s *(local, polling 2s)* | **0 reads/s** *(local, SSE bật; mặc định tắt)* | **Pass ở local / Chờ xác thực Kaggle** |
| | | Độ trễ hiển thị tin p95 ≤ 2,000 ms | ~2,000 ms *(polling 2s)* | 1,899 ms *(local, polling 2s)* | **13 ms** *(local, SSE bật)* | **Pass ở local / Chờ xác thực Kaggle** |
| **NFR-P5** | S2 · Trần throughput quẹt ngẫu nhiên, 32 clients *(Kaggle, 3 runs)* | Không giảm so với baseline | 1,408 `[1,248–1,630]` / 1,346 `[1,339–1,638]` req/s | 1,507 req/s *(range N/R)* | **1,790 req/s** *(range N/R)* | **Pass** |
| **NFR-R1–R5** | S8 · Rate limiting (`RL-1a`–`RL-5`, mixed abusive impact) *(Kaggle)* | ≤ 0.1% false rejection (modeled-normal); 0 DB writes on 429; chặn abusive burst | Không có limiter | Không có limiter | Unit/DB tests pass; 0% lỗi trong `bench.py`; **chưa chạy báo cáo S8 Kaggle** | **Implemented (synthetic) / Deferred cho production quota** |

*Ghi chú: `range N/R` = khoảng `[min–max]` của 3 trial chưa được trích ghi trong `docs/phase_2/report.md` và raw archive chưa có trong repo.*

### 3.2 Kết quả Mixed Workload & Kịch bản phụ trợ

**User simulation (`bench.py`, Kaggle, 2.000 active users, 50.000 seeded users, 5 phút đo sau 60s warm-up, 20% swipe vào 20 hồ sơ hot Zipf 1.2, 3 runs, `0%` lỗi, `0` data violation):**

| Chỉ số p95 (ms) | Baseline (`7452e03`) | Candidate (`53b7747`) | Thay đổi | Ghi chú biến thiên / Borderline |
|---|---:|---:|---|---|
| Tất cả request | 31.1 | **24.5** | −21% | Cải thiện rõ |
| `POST /api/v1/swipes` | 26.6 | **20.0** | −25% | Cải thiện rõ |
| `GET /api/v1/recommendations` | 35.4 | **28.0** | −21% | Cải thiện rõ |
| `POST /api/v1/matches/{id}/messages` | 22.9 | **20.7** | **Chưa kết luận** | **Borderline / chồng lấn khoảng dao động** giữa hai bản; theo quy tắc mục 6.4 cần chạy bổ sung và báo cáo `[min–max]` tách riêng |

*(Tham khảo bổ sung từ đợt chạy `simulation-report-2026-12-20.md` trên `f40533d` trước khi tối ưu `#36/#40/#41`: All p95 `50.8 [45.5–91.0]` → `33.0 [26.6–42.4]` ms; Swipes p95 `44.5 [39.8–78.6]` → `25.9 [21.7–35.2]` ms - khoảng `42.4` vs `45.5` sát nhau nên cũng ghi nhận cần chạy thêm.)*

**Đo bổ sung trên các thành phần đã đổi trong Phase 2:**
- **Cải tiến gợi ý (`findLikers`, local, 8 clients, 5.000 incoming likes / 90% đã phản hồi, PR #41 / `#38`):** throughput `45` → `1,396 req/s`, p95 `187` → `8.5 ms`, SQL `172` → `2.3 ms` (ở 50% answered: `135` → `2,043 req/s`, p95 `76` → `5.7 ms`).
- **Chi phí chống trùng tin nhắn (S7, Kaggle, 3 runs, `#36` `40f668b` vs `7452e03`):** spread sends `1,286` → `1,112 req/s` (−13.5%, p95 `54` → `63 ms`), PostgreSQL CPU/send giữ nguyên (`0.61` vs `0.62 ms`), hot-match sends `342` → `335 req/s` (−2%), S7d `0` vi phạm. *(Phục hồi lớn so với `#15` dùng bảng DB chỉ đạt `473 req/s` = 29% baseline.)*
- **Các kiểm soát S1–S7 chưa có bảng kết quả mới trên `53b7747`:** **S5** (SSE `match.created` ở 100–3.000 kết nối; mốc Issue #3 ghi nhận mất 0–6/200 sự kiện ở 3.000 kết nối), **S6** (closed-loop mixed sessions 8–64 clients), và bảng **S7** đầy đủ trên `53b7747`.

### 3.3 Kiểm tra quy tắc Borderline & High-Variance

Theo mục 6.4 của `requirements.md` và Testing Requirement #3 của Issue #18:
- **Mục cần chạy bổ sung:**
  1. `POST /messages` trong mixed workload (`22.9` vs `20.7 ms`): khoảng dao động hai bản chồng lên nhau → giữ trạng thái **"Chưa kết luận"**, cần bổ sung thêm trial và công bố đầy đủ `[min–max]`.
  2. Toàn bộ các chỉ số P1, P2, P4, P5 trong `report.md`: hiện mới công bố median; cần đính kèm `[min–max]` từ raw CSV/JSON để xác nhận không có chỉ số nào nằm trong vùng 5% biên hoặc có range cắt ngang ngưỡng mục tiêu (ví dụ: P2 throughput loss `3.6%` so với ngưỡng `≤ 5%` là tương đối gần biên nên cần thấy rõ range `[min–max]`).

---

## 4. Kết luận rõ ràng cho cả 6 khu vực chất lượng (P1 – P6)

| Khu vực | Vấn đề gốc (Phase 1) | Issues liên quan | Trạng thái nghiệm thu | Tóm tắt bằng chứng & giới hạn |
|---|---|---|---|---|
| **P1** | Gợi ý chậm dần theo lịch sử quẹt & số lượt thích đã phản hồi | `#5`, `#6`, `#27`, `#38` *(all closed)* | **Implemented (Đạt mục tiêu có điều kiện cursor)** | Đạt cả 3 ngưỡng NFR-P1 tại `H = 20k` khi client gửi `after` (`535 req/s`, p95 `22.2 ms`, SQL `4.7 ms`). Cờ `swiped_back` + partial index xử lý xong nghẽn `findLikers`. **Giới hạn:** request đầu tiên không có cursor vẫn p95 `59.9 ms`; hồ sơ chưa quẹt bị bỏ qua tới khi client reset `after=0`. |
| **P2** | Hồ sơ nổi tiếng gây hàng đợi khóa dòng user khi quẹt | `#7`, `#8`, `#26` *(all closed)* | **Implemented (Đạt toàn bộ mục tiêu)** | Bảng `pair_likes` + 1 câu SQL/swipe loại bỏ khóa dòng user (`lock waiters = 0`). Đạt NFR-P2 (`1,628 req/s`, p95 `32.2 ms`, giảm `3.6%` vs uniform) và NFR-P5 (`1,790 req/s`). S3 `1,150/1,150` matches, `0` deadlock. |
| **P3** | Quẹt tải cao có thể chiếm hết pool kết nối DB, làm chậm chức năng khác | `#9`, `#10` *(all closed)* | **Deferred (thiếu bằng chứng đo Kaggle)** | Đã triển khai Bounded Database Admission Control (PR #28, 9/9 unit/web tests pass), nhưng **tắt mặc định** (`DB_ADMISSION_ENABLED=false`) vì chưa chạy bộ đo Hikari acquisition p95 & isolated-vs-mixed matched-rate theo runbook Issue #9 trên Kaggle. |
| **P4** | 1.000 cuộc chat mở polling mỗi 2s tốn tải đọc DB khi không có tin mới | `#11`, `#12` *(all closed)* | **Implemented (Đạt ở local; chờ xác thực Kaggle / SSE tắt mặc định)** | Forward cursor `after`/`next_after` đã bật mặc định. Kênh SSE non-blocking Servlet 6 (`GET /api/v1/chat/stream`) qua toàn bộ integration tests (kể cả 4 socket chậm + 0 DB lease) và đạt NFR-P4 ở local (`500 → 0 reads/s`, p95 `13 ms`). Giữ `CHAT_DELIVERY_SSE_ENABLED=false` cho tới khi xác thực 3 trial trên Kaggle. |
| **P5** | Gửi lại tin nhắn khi rớt mạng tạo tin nhắn trùng | `#15`, `#36` *(completed)*; `#13`, `#14` *(closed `not_planned`)* | **Implemented (Đạt mục tiêu correctness)** | `ChatSendKeys` in-memory 2 phút với `idempotency_key` số nguyên 32-bit vượt qua toàn bộ test & `retry_check.py` (0 tin trùng). Chấp nhận trade-off: mất key khi restart, chỉ 1 instance, quá 2 phút có thể trùng, spread send S7 giảm 13.5% (nhưng DB CPU giữ nguyên). `#13` và `#14` (swipe retry replay) đóng `not_planned` hợp lệ theo `requirements.md` (BR-2 đã chống trùng swipe). |
| **P6** | Bot dùng tài khoản hợp lệ spam quẹt/nhắn tin không giới hạn | `#16`, `#17` *(all closed)* | **Implemented (Synthetic model) / Deferred cho hạn mức production** | Đã triển khai Sliding-Window Rate Limiter in-memory (`429` + `Retry-After`, 0 DB writes đã chứng minh qua `RateLimitApiTests`, 0% false rejection trên `bench.py`). **Deferred cho production quota** do không có dữ liệu request thật (`NFR-R5`); còn thiếu bảng chạy S8 3 trial trên Kaggle. |

---

## 5. Rà soát Trade-off, ADR và các phương án không được chọn

### 5.1 Các quyết định đã chọn và tài liệu hỗ trợ hiện có

| Quyết định đã chọn | Trade-off chính | Tài liệu hiện có trong repo |
|---|---|---|
| Chat SSE hints + PostgreSQL forward cursor (`GET /api/v1/chat/stream` + `after`) | Chỉ hỗ trợ 1 JVM instance; tắt mặc định cho tới khi đo Kaggle; client chịu trách nhiệm chống trùng theo `message.id` và khôi phục theo từng match | [ADR 0001](../adr/0001-chat-delivery-sse-hints-with-postgres-cursor.md) *(Provisional)*, [issue-12-chat-delivery-design.md](design/issue-12-chat-delivery-design.md) |
| Servlet 6 non-blocking `AsyncContext` + `WriteListener` cho Chat SSE | Bỏ qua `SseEmitter` để tránh nghẽn `writeLock`; giữ nguyên prototype Issue #11 đến hết #18 | [ADR 0002](../adr/0002-servlet-non-blocking-sse-transport.md) *(Provisional)* |
| Bảng `pair_likes` thay khóa dòng `users` | Thêm 1 bảng phải đồng bộ (mọi thao tác xóa swipe phải xóa/reset `pair_likes`) | [pair-likes-design.md](design/pair-likes-design.md) |
| Recommendation client-side cursor `after` + cờ `swiped_back` | Hồ sơ đã trả về nhưng chưa quẹt bị bỏ qua tới khi reset `after=0`; DB cũ cần chạy `UPDATE` backfill 1 lần | [recommendation-design.md](design/recommendation-design.md) |
| Chat idempotency in-memory 2 phút (`int32` key) | Mất trạng thái khi restart, chỉ 1 instance, giới hạn 2 phút; đổi lại giữ nguyên chi phí DB | [chat-retry-dedup.md](design/chat-retry-dedup.md) |
| Sliding-window log in-memory rate limiter (`long[]` ring buffer) | State trong RAM (reset khi restart), fail-closed tại `maxKeys = 50,000`, hạn mức là giả định tổng hợp | [rate-limiter-design.md](design/rate-limiter-design.md), [rate-limit-evidence-and-model.md](analysis/rate-limit-evidence-and-model.md) |
| Bounded Database Admission Control (default-off) | Có thể trả `503 SERVICE_BUSY` khi bão hòa; chưa chứng minh lợi ích bằng benchmark nên giữ tắt | [issue-10-admission-control-design.md](benchmark/issue-10-admission-control-design.md) |

### 5.2 Các phương án đã loại

Các lựa chọn sau đã được cân nhắc và **không được chọn** trong Phase 2:
- **Redis Pub/Sub / external message broker** (ngoài phạm vi single-instance).
- **Pair advisory locks cho swipe** (bỏ qua ở `#26` vì `pair_likes` đã triệt tiêu lock contention).
- **Bảng DB `chat_idempotency_keys` 24 giờ (`#15`)** (đã gỡ bỏ ở `#36` do làm giảm 66% throughput gửi tin và tăng 5× PostgreSQL CPU/send).
- **Swipe retry replay (`#13`, `#14`)** (đóng `not_planned` vì `BR-2` đã chặn trùng swipe).
- **Partial index `swipes (target_id, created_at) WHERE action = 'LIKE'` không có cờ `swiped_back`** (bỏ qua ở `#27` vì thay đổi throughput < 3%).
- **Tăng HikariCP max pool size / thêm nhiều pool** (không chọn ở `#10` vì chưa có bằng chứng bottleneck từ Issue #9).
- **Spring MVC `SseEmitter` + blocking executor hoặc virtual threads cho Chat SSE** (loại ở ADR 0002 do `ResponseBodyEmitter.writeLock`).
- **Rate limit theo IP hoặc lưu bộ đếm vào PostgreSQL** (vi phạm `BR-9` / `NFR-R1` shared-IP và `NFR-R3` zero DB writes).
