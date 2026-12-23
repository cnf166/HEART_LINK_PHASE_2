# Issue #10: Thiết kế Cổng Kiểm soát Truy cập Database Giới hạn (Bounded Database Admission)

Trạng thái: **Thiết kế ứng viên sẵn sàng cài đặt; chưa được chứng minh bằng benchmark.**

Tài liệu này giải quyết GitHub Issue [#10](https://github.com/cnf166/HEART_LINK_PHASE_2/issues/10). Người dùng đã cho phép tiếp tục dù bằng chứng từ Issue #9 chưa đầy đủ. Tài liệu không khẳng định cơ chế kiểm soát truy cập này sẽ tăng throughput hoặc đạt các mục tiêu hiệu năng của Issue #9.

## 1. Quyết định

Chọn **kiểm soát truy cập giới hạn (bounded admission control)** làm biện pháp ứng viên duy nhất. Không thay đổi cấu hình Hikari pool.

Cơ chế này là một cổng kiểm soát nội bộ trong tiến trình, không chặn luồng (nonblocking), áp dụng cho các HTTP request cần truy cập database, kèm trần số request đang xử lý chặt hơn cho thao tác swipe. Khi vượt ngưỡng, hệ thống từ chối ngay trước khi vào controller, nhờ đó ngăn tạo transaction hoặc giữ kết nối database. Cổng này không có hàng đợi chờ.

Cần xem đây là biện pháp chặn quá tải và là một phương án ứng viên cần đo đạc, không phải một tối ưu đã được chứng minh. Mặc định tính năng này tắt. Chỉ bật khi chạy so sánh có đối chứng cho đến khi các tiêu chí chấp nhận nguyên vẹn của Issue #9 đều đạt.

### Vì sao đây là phương án ứng viên gọn nhất có thể bảo vệ

- Ứng dụng hiện dùng một Hikari datasource và một transaction manager. Cổng kiểm soát có thể đặt ngay tại điểm chặn Spring MVC interceptor sẵn có, sau bước xác thực và trước khi chạy controller hoặc service.
- Cơ chế từ chối sớm (fail-fast) không làm tăng số kết nối đổ vào PostgreSQL. Tăng kích thước pool có thể đẩy mức đồng thời lên cao hơn và dồn tranh chấp sang PostgreSQL mà không cải thiện tính công bằng giữa các luồng tải.
- Mã nguồn swipe hiện tại đã bỏ kiểu khóa rộng trên dòng bảng `users` như trước. Khóa dòng còn lại trên `pair_likes` chỉ áp dụng ở phạm vi từng cặp (pair-scoped), tác động tới các lượt ghi đồng thời của cùng một cặp không phân biệt thứ tự. Một giới hạn riêng cho swipe (bulkhead) giúp ghìm số request swipe chạy song song trong khi vẫn giữ lại phần dung lượng cho các thao tác khác.
- Phương án tăng kích thước pool chưa có số liệu làm cơ sở: kích thước pool thực tế lúc chạy chưa được ghi nhận trong bản checkout này, số liệu công bằng và thời gian chờ lấy kết nối của Issue #9 chưa có, và khoảng dư tài nguyên của database dưới tải hỗn hợp mục tiêu vẫn chưa đo.

Cổng kiểm soát có thể làm giảm throughput được chấp nhận và sinh ra phản hồi 503. Rủi ro này được ghi nhận rõ; đó là lý do tính năng phải tắt mặc định và phải đo đối chứng với bản baseline nguyên gốc trước khi cân nhắc bật trên production.

## 2. Bằng chứng và giới hạn

### Issue #7 và Issue #26

Issue [#7](https://github.com/cnf166/HEART_LINK_PHASE_2/issues/7) đã đóng ở trạng thái hoàn thành một phần. Bình luận trên issue ghi nhận PR #25 đã so sánh khóa dòng cũ với `pair_likes` kèm một câu lệnh swipe duy nhất ở mức 3,000 người dùng: 3 lần chạy cho mỗi phương án, swipe p50 giảm 9%, p95 giảm 77%, không ghi nhận lock wait và không có lỗi kiểm toán tính đúng đắn. Chính bình luận đó cũng nêu rõ tải hồ sơ nổi tiếng theo phân phối Zipf, so sánh với advisory lock và giai đoạn ổn định đuôi sau khi seed chưa nằm trong phạm vi đo. Những kết quả này không phải bằng chứng về độ công bằng dưới tải hỗn hợp của Issue #9.

Issue [#26](https://github.com/cnf166/HEART_LINK_PHASE_2/issues/26) hiện vẫn mở. Issue này yêu cầu so sánh ba hướng cho tải hồ sơ nổi tiếng gồm khóa dòng, pair advisory lock và `pair_likes`, kèm độ trễ nóng/lạnh và ổn định sau seed. Kết quả của Issue #26 có thể làm thay đổi mức độ cần thiết của Issue #10.

### Issue #9

Issue [#9](https://github.com/cnf166/HEART_LINK_PHASE_2/issues/9) đã đóng, nhưng [báo cáo baseline](benchmark-baseline-report.md) đang lưu trong repo chỉ chứa phần tóm tắt lịch sử của Phase 1 và các kịch bản S1-S7 giai đoạn đầu của Phase 2, chưa có số liệu đo độ công bằng cho tải hỗn hợp có chat ở tốc độ khớp nhau đã duyệt. Tài liệu [runbook đo Issue #9](issue-9-measurement-runbook.md) vẫn giữ nguyên các mục tiêu thống nhất: độ trễ p95 giữa các tải tăng ≤20%, thời gian lấy kết nối Hikari p95 ≤50 ms, và tỷ lệ lỗi/timeout <0.1%. Runbook cũng đòi hỏi bằng chứng về chi phí gắn giám sát (instrumented overhead) và khả năng phục hồi. Phần harness chạy local hiện chưa cung cấp các số đo ứng dụng này.

Vì vậy, mã nguồn ứng dụng và benchmark hiện tại mới ủng hộ một giả thuyết về cơ chế, chưa chứng minh rằng tranh chấp pool vẫn còn đáng kể sau khi đổi sang `pair_likes`, cũng chưa chứng minh biện pháp này sẽ đạt các mục tiêu đặt ra.

## 3. Kiến trúc hiện tại và phân tích nguyên nhân gốc

### Luồng request và transaction

`POST /api/v1/swipes` đi qua bước xác thực ở `JwtAuthFilter`, sau đó qua interceptor giới hạn tốc độ theo tài khoản rồi mới tới `SwipeService.swipe`. Hàm swipe giữ một transaction mức `READ_COMMITTED`. Bên trong, nó gọi một câu lệnh native ở repository để chèn vào `swipes` và, nếu là lượt LIKE mới chèn thành công, chạy upsert trên `pair_likes`. Khi hai bên thích nhau, `MatchService.createForMutualLike` tham gia cùng transaction đó: ghi dòng match chuẩn hóa, rồi `NotificationService.recordMatchCreated` bắt buộc chạy trong transaction này để ghi cả hai dòng thông báo. Sự kiện SSE được phát ra từ các bản ghi thông báo đã lưu. Toàn bộ các thao tác ghi này hiện có tính nguyên tử (atomic).

Mã nguồn liên quan nằm tại [SwipeService.java](../../../heartlink/src/main/java/com/example/heartlink/swipe/SwipeService.java), [SwipeRepository.java](../../../heartlink/src/main/java/com/example/heartlink/repository/SwipeRepository.java), [MatchService.java](../../../heartlink/src/main/java/com/example/heartlink/match/MatchService.java) và [NotificationService.java](../../../heartlink/src/main/java/com/example/heartlink/notification/NotificationService.java).

### Những điểm vẫn có thể tranh chấp

- Các lượt swipe đồng thời thuộc những cặp khác nhau sẽ cập nhật các khóa `pair_likes` khác nhau. Cơ chế cũ từng xếp hàng tuần tự mọi request không liên quan trên cùng dòng `users` đã không còn trong mã nguồn hiện tại.
- Hai lượt thích qua lại xảy ra đồng thời của cùng một cặp vẫn phải xếp hàng trên đúng dòng duy nhất của cặp đó trong `pair_likes`, để chỉ đúng một request nhìn thấy trạng thái chuyển sang match. Thời gian chờ này diễn ra bên trong transaction swipe và giữ một kết nối Hikari cho tới lúc commit.
- Một lượt swipe tạo match còn phải chèn thêm dòng match và 2 dòng thông báo trước khi commit, làm tăng lượng công việc của transaction hoàn tất cặp match.
- Thời gian chờ trên Hikari pool, áp lực CPU/lock của PostgreSQL và độ trễ chéo giữa các nhóm tải sau thay đổi này vẫn chưa được đo. Thí nghiệm tải hồ sơ nổi tiếng ở Issue #26 vẫn đang mở.

Do đó, chưa thể kết luận nguyên nhân gốc là thiếu dung lượng pool nói chung. Thiết kế này là một ứng viên fail-fast thận trọng cho các đợt dồn tải đồng thời; nó không xóa bỏ chuyện tuần tự hóa cùng một cặp hay rút ngắn transaction của cặp đó.

## 4. Ngân sách kết nối Pool và PostgreSQL

File POM của ứng dụng dùng Spring Boot `4.1.1` kèm JPA starter nhưng không đặt bất kỳ thuộc tính `spring.datasource.hikari.*` nào. File `application.properties` chỉ khai báo URL/thông tin đăng nhập datasource và hành vi JPA. Các biến môi trường lúc chạy có thể ghi đè cấu hình pool, nên không được mặc nhiên coi con số 10 trong tài liệu cũ là kích thước pool thực tế khi vận hành.

File [docker-compose.local.yml](../../../heartlink/docker-compose.local.yml) dùng riêng cho benchmark đặt rõ PostgreSQL `max_connections=200`. File [docker-compose.yml](../../../heartlink/docker-compose.yml) dùng chung không đặt `max_connections`, và bản checkout này không ghi nhận giới hạn triển khai production nào. Vì thế, ngân sách kết nối thực tế hiện **chưa rõ bên ngoài cấu hình compose benchmark local đó**. Các client khác, phiên quản trị và kết nối giám sát cũng chiếm phiên PostgreSQL.

Khi ứng dụng khởi động, bản ứng viên phải đọc trực tiếp giá trị kích thước pool tối đa `P` đang chạy của `HikariDataSource` mà không gán hay thay đổi nó. Các ngưỡng kiểm soát được suy ra từ đúng giá trị thực tế đó. Nếu bật admission nhưng datasource không phải Hikari, không đọc được kích thước pool, hoặc cấu hình không hợp lệ, ứng dụng phải dừng lỗi ngay khi khởi động, tuyệt đối không âm thầm dùng một con số đoán chừng.

## 5. Thiết kế kỹ thuật

### Module sâu và điểm chặn (seam)

Đưa vào một module nội bộ `DatabaseAdmission` với giao diện gọn:

- `tryAcquire(requestClass)` trả về ngay lập tức một lease có tính lũy đẳng (idempotent) hoặc quyết định từ chối.
- `requestClass` phân biệt `SWIPE` với `OTHER_DATABASE_HTTP`.
- Phần cài đặt bên trong duy trì một bộ đếm tổng đang xử lý và một bộ đếm riêng cho swipe bằng các bộ đếm có giới hạn. Module không lưu khóa theo từng người dùng, không tạo hàng đợi và không khóa chặn luồng xử lý request.
- Spring MVC `HandlerInterceptor` làm adapter phía HTTP. Nó chạy sau `JwtAuthFilter` và trước khi phân giải tham số controller, chạy logic controller, gọi service hay chạm vào database.

Áp dụng adapter cho `/api/v1/**`, kể cả các đường dẫn xác thực công khai có truy cập database. Loại trừ các đường dẫn tài liệu hoặc tệp tĩnh không thuộc API. Phân loại đúng route và phương thức swipe là `SWIPE`; mọi handler API khác có dùng database thuộc nhóm `OTHER_DATABASE_HTTP`.

Với một giá trị tối đa thực tế `P` của Hikari, công thức giới hạn như sau:

- `global_limit = P` HTTP request cần database được phép đi vào cùng lúc.
- `swipe_limit = P - reserved_non_swipe_slots` request swipe đồng thời.
- Điểm khởi đầu cho thí nghiệm: `reserved_non_swipe_slots = 2`. Đây là mốc thử nghiệm độ nhạy đặt ra tường minh, không phải thông số rút ra từ lưu lượng thực tế. Giữ cấu hình này thay đổi được để đo so sánh với bản không có cổng; không gọi đây là cấu hình đã tinh chỉnh cho production.

Bắt buộc thỏa `1 <= reserved_non_swipe_slots < P`. Khi bật tính năng, giá trị sai phải làm lỗi khởi động. Nếu `P=10`, bản ứng viên ban đầu nhận tối đa 10 HTTP request dùng database cùng lúc, trong đó tối đa 8 là swipe. Nếu pool thực tế khác 10, giới hạn phải tính từ đúng giá trị `P` đó, không gán cứng số 10.

Luồng cấp phép lấy giấy phép toàn cục (global permit) trước bằng thao tác không chặn. Với swipe, lấy thêm giấy phép swipe. Nếu bất kỳ bước nào thất bại, phải trả lại ngay giấy phép đã lấy trước đó rồi từ chối. Không thao tác cấp phép nào được phép chờ. Trần toàn cục giữ lượng công việc HTTP được nhận không vượt quá pool duy nhất; trần phụ của swipe ngăn luồng swipe chiếm trọn toàn bộ trần khi các thao tác khác đang cần phục vụ.

### Vòng đời giấy phép (permit)

- Chỉ gắn lease vào request attribute sau khi đã lấy đủ mọi giấy phép cần thiết.
- Trả lease đúng một lần trong `afterCompletion`, bao gồm cả trường hợp controller ném ngoại lệ hoặc lỗi ghi phản hồi.
- Với xử lý bất đồng bộ của Spring MVC, trả lease trong `afterConcurrentHandlingStarted` sau khi handler đã trả quyền điều khiển. Luồng đăng ký SSE hiện tại kiểm tra người dùng trong database trước khi trả về `SseEmitter`; nó không được giữ giấy phép database suốt vòng đời stream. Thao tác trả lease phải lũy đẳng để chịu được các nhánh async redispatch và đường lỗi.
- Thiết kế này không sửa bất kỳ phương thức service, repository, annotation transaction, câu lệnh SQL hay lược đồ database nào.

### Thứ tự chạy với bộ giới hạn tốc độ theo tài khoản sẵn có

Thứ tự thực thi: xác thực trước, tới cổng kiểm soát database, rồi bộ giới hạn tốc độ theo tài khoản sẵn có, cuối cùng mới vào controller. Cách xếp này đảm bảo request bị từ chối do hệ thống quá tải ở cổng toàn cục sẽ không làm hao hụt hạn mức swipe/tin nhắn của riêng tài khoản đó. Khi bão hòa, một request có thể nhận 503 trước khi gặp 429; ngoài lúc bão hòa, hành vi 429 theo tài khoản giữ nguyên như cũ.

## 6. Cấu hình và khả năng hoàn tác

Chỉ thêm các cấu hình ở tầng ứng dụng, không sửa cấu hình Hikari hay Tomcat:

```properties
app.db-admission.enabled=${DB_ADMISSION_ENABLED:false}
app.db-admission.reserved-non-swipe-slots=${DB_ADMISSION_RESERVED_NON_SWIPE_SLOTS:2}
```

Cấu hình tắt mặc định giữ nguyên hành vi hiện tại. Khi chạy benchmark ứng viên, bật bằng `DB_ADMISSION_ENABLED=true` và ghi rõ kích thước Hikari tối đa thực tế, giới hạn global/swipe tính được, và giá trị slot dự phòng. Ứng dụng không được tự đổi kích thước pool khi tính các giới hạn này.

Để hoàn tác (rollback), đặt `DB_ADMISSION_ENABLED=false` rồi khởi động lại ứng dụng bình thường. Cách này gỡ bỏ cổng kiểm soát mà vẫn giữ nguyên cấu hình Hikari, transaction, schema và bộ giới hạn tốc độ sẵn có. Không cần migration hay dọn dữ liệu.

## 7. Hành vi khi lỗi và quá tải

- **Còn dung lượng:** đi thẳng tới bộ giới hạn theo tài khoản hiện có và controller.
- **Trần toàn cục hoặc trần swipe đầy:** từ chối ngay trước khi vào controller và trước khi có thể lấy bất kỳ kết nối database nào. Trả về HTTP `503 Service Unavailable`, JSON theo định dạng sẵn có `{ "error": { "code", "message" } }`, mã lỗi `SERVICE_BUSY`, kèm header `Retry-After: 1`.
- **Thời gian chờ (wait timeout):** thời gian chờ cấp phép bằng đúng 0; không có request nào phải đợi giấy phép. Thời gian chờ lấy kết nối cấu hình trên Hikari giữ nguyên. Nếu timeout ở database xảy ra sau khi đã được cho qua cổng, đó vẫn là lỗi database và không được gắn nhãn nhầm thành từ chối admission.
- **Phục hồi:** mỗi request hoàn tất hoặc lỗi đều trả lại lease; dung lượng lập tức sẵn sàng cho request tiếp theo. Không có hàng đợi nền cần xả. Khởi động lại tiến trình sẽ đưa các bộ đếm trong bộ nhớ về 0.
- **Lỗi cấu hình:** dừng khởi động ứng dụng khi tính năng đang bật mà không xác thực được dung lượng pool thực tế hoặc số slot dự phòng bắt buộc. Không khởi chạy với số giấy phép không giới hạn hoặc đoán mò.
- **Nhiều instance:** đây là cổng nằm trong phạm vi một tiến trình, khớp với phạm vi đơn instance hiện tại. Nếu sau này chạy thêm replica, giới hạn sẽ nhân lên theo số replica và thiết kế này phải tính lại; không được coi đây là trần toàn cụm (cluster-wide cap).

Việc cổng từ chối request là hành vi API người dùng nhìn thấy được và có thể từ chối cả request hợp lệ nếu đặt trần quá thấp. Bản ứng viên bắt buộc báo cáo riêng số phản hồi 503 và tính chúng vào lỗi/từ chối khi chấm tiêu chí chấp nhận của Issue #9; không thể vượt qua mục tiêu bằng cách che giấu số request đầu vào.

## 8. Đảm bảo tính nhất quán dữ liệu và đồng thời

- Cổng chạy trước khi mở transaction. Request bị từ chối không ghi gì xuống database và không thể giữ kết nối trong lúc chờ, vì cơ chế này không hề chờ.
- Request swipe được cho qua vẫn đi theo đúng transaction duy nhất của `SwipeService`. Thao tác chèn swipe, tính tương hỗ trên `pair_likes`, chèn dòng match chuẩn hóa và ghi cả 2 thông báo vẫn giữ tính nguyên tử.
- Cổng không ép tất cả các lượt swipe chạy tuần tự trên một mutex duy nhất. Các lease khác nhau vẫn chạy đồng thời tới đúng trần cấu hình. Các lượt LIKE qua lại trên cùng một cặp vẫn do dòng duy nhất của cặp đó phối hợp.
- Hành vi swipe trùng lặp giữ nguyên (`409 ALREADY_SWIPED`); Issue #10 không đưa vào cơ chế idempotency cho retry swipe.
- Thao tác trả lease phải chạy đúng một lần trong mọi nhánh: hoàn tất bình thường, ngoại lệ trong controller, chuyển sang async và hủy/ngắt kết nối.

## 9. Chiến lược kiểm thử và đo đạc

### Kiểm thử tự động

1. **Cấu hình:** đọc đúng `P` thực tế từ datasource đang chạy; tính đúng các giới hạn suy ra; tổ hợp pool/slot dự phòng sai làm lỗi khởi động; khi tắt tính năng thì không đăng ký cổng hoạt động.
2. **Tính bị chặn (boundedness):** gọi lấy phép đồng thời không bao giờ vượt quá tổng `P` hay trần swipe `P-R`; bộ đếm nằm gọn trong biên; không có luồng chờ trong hàng đợi hay bị đỗ luồng (thread parking).
3. **Từ chối trước database:** khi đầy, request nhận 503, `Retry-After` và cấu trúc JSON `ApiError`; controller, service và repository không bị gọi.
4. **Trả giấy phép:** lease trả đúng một lần sau phản hồi thành công, lỗi validation/controller, ngoại lệ ném ra và bước bàn giao async/SSE. Request đến sau vẫn được chấp nhận khi dung lượng trống lại.
5. **Bộ giới hạn tốc độ sẵn có:** request khi chưa đầy trần vẫn giữ nguyên hành vi 429/`Retry-After`; từ chối ở cổng admission không trừ vào hạn mức theo tài khoản.
6. **Bất biến nghiệp vụ:** giữ và chạy đầy đủ các bài test tích hợp PostgreSQL sẵn có cho hai lượt like đồng thời, swipe trùng lặp, tạo đúng 1 match chuẩn hóa, 2 thông báo, rollback nguyên tử khi lưu match/thông báo thất bại và không deadlock. Thêm một bài test đồng thời hỗn hợp để chắc chắn module admission không làm sai lệch các kết quả đó.
7. **Hoàn tác bằng cách tắt:** khi tắt tính năng, cùng tập request đi theo luồng cũ và không phát sinh phản hồi `SERVICE_BUSY`.

### Tiêu chí chấp nhận benchmark

So sánh cấu hình chưa thay đổi với bản ứng viên trên cùng một application SHA đã ghim, cùng tập dữ liệu, seed, khung phần cứng Kaggle, lịch tốc độ tải đầu vào, warmup, thời lượng đo, bộ sinh tải, cấu hình Hikari và cấu hình PostgreSQL. Chạy 3 lần độc lập, báo cáo trung vị (median) và khoảng biến thiên (range), đồng thời áp dụng quy tắc chạy lại khi chênh lệch 5% hoặc hai khoảng giao nhau.

Với bản ứng viên, phải báo cáo theo từng thao tác: số lượng đầu vào (offered), bắt đầu, hoàn tất, bị từ chối, timeout, thất bại và bị rơi; các phân vị p50/p95/p99; throughput; độ trễ bộ sinh tải (generator lag); số lần `SERVICE_BUSY`; phân vị và chỉ số thời gian chờ lấy kết nối Hikari; số phiên/lock/CPU của PostgreSQL; CPU và bộ nhớ tiến trình/máy chủ; cùng chuỗi thời gian phục hồi sau quá tải. So sánh p95 tải hỗn hợp với p95 tải đơn độc có cùng tốc độ theo công thức đã chốt.

Giữ nguyên các mục tiêu của Issue #9: p95 giữa các tải tăng ≤20%, thời gian lấy kết nối Hikari p95 ≤50 ms, và lỗi/timeout <0.1%. Tính toàn bộ phản hồi 503 từ cổng admission vào nhóm lỗi bị từ chối trong phép tính này. Áp dụng quy tắc burst 2× trong 30 giây và phục hồi trong 120 giây đã duyệt. Một phương án chỉ giảm được độ trễ nhờ từ chối bớt lượng lớn lưu lượng bị coi là không đạt; nó phải gánh được tốc độ đầu vào và nằm trong ngân sách lỗi. Báo cáo mọi mức sụt giảm throughput thực đạt; không đưa ra khẳng định tối ưu khi chưa có số đo.

Nếu tính năng chưa đạt mục tiêu, chỉ tăng số slot dự phòng cho swipe dưới dạng một bản ứng viên mới có ghi chép rõ; không chỉnh Hikari hay ghép thêm cơ chế khác trong cùng lượt so sánh. Nếu cổng admission không cải thiện được độ công bằng mà vẫn giữ ngân sách lỗi, tắt tính năng và xem xét lại sau khi có bằng chứng của Issue #26 và Issue #9.

## 10. Các phương án thay thế đã cân nhắc

### Tăng kích thước tối đa của Hikari pool

Không chọn. Giá trị tối đa thực tế hiện chưa được xác minh, các phân vị thời gian chờ lấy kết nối chưa có, và khoảng dư của PostgreSQL dưới tải hỗn hợp chưa đo. File compose benchmark local cho phép 200 kết nối PostgreSQL, nhưng đó không phải ngân sách kết nối production và không chứng minh CPU hay lock còn dư tải. Tăng Hikari có thể đẩy số truy vấn song song lên cao và chuyển nút thắt vào PostgreSQL. Chỉ cân nhắc lại khi có bằng chứng cho thấy thời gian chờ lấy kết nối đóng góp đáng kể vào sai lệch mục tiêu và database đích còn khoảng dư, tuân theo quy tắc đổi một biến `N+5` trong runbook của Issue #9.

### Không can thiệp và đóng Issue #10

Đây là kết quả có khả năng xảy ra nếu các phép đo sau này cho thấy sau khi đổi sang `pair_likes` đã không còn vi phạm mục tiêu kéo dài, như bình luận trên Issue #10 từng nêu. Phương án này chưa được chọn lúc này vì yêu cầu của người dùng cho phép thiết kế Issue #10 trước khi đợi kết quả Issue #9. Cổng đề xuất vẫn mặc định tắt và bắt buộc chứng minh hiệu quả khi đo ứng viên.

### Nhiều pool, nhiều transaction manager, khóa trong database hoặc hàng đợi ngoài

Không chọn. Các hướng này kéo theo độ phức tạp về ngân sách kết nối, tính nguyên tử của transaction, cài đặt và vận hành mà mã nguồn đơn instance hiện tại chưa cần tới. Một hàng đợi còn làm tăng độ trễ và phát sinh bài toán phục hồi; cổng được chọn không dùng hàng đợi.

## 11. Kế hoạch hoàn tác (Rollback)

1. Đặt `DB_ADMISSION_ENABLED=false` và khởi động lại ứng dụng.
2. Xác nhận log/metadata khởi động ghi nhận admission đang tắt và request đi theo luồng cũ.
3. Nếu cần gỡ mã nguồn, chỉ revert module admission, MVC adapter/cấu hình, properties, bộ test và tài liệu. Không cần hoàn tác datasource, Hikari, Tomcat, transaction, schema hay dữ liệu đã lưu.

## 12. Tiêu chí chấp nhận sẵn sàng cài đặt

- Bản ứng viên chỉ là cổng kiểm soát truy cập giới hạn không chặn; không sửa cấu hình Hikari/Tomcat hay thêm dependency production.
- Giới hạn toàn cục lúc chạy không bao giờ vượt kích thước tối đa thực tế của Hikari pool duy nhất; giới hạn swipe thấp hơn đúng bằng số slot dự phòng cấu hình tường minh.
- Hết giấy phép phải trả ngay `503 SERVICE_BUSY` kèm `Retry-After`; không tồn tại hàng đợi vô hạn, không chờ khóa giấy phép và không lấy kết nối DB cho request bị từ chối.
- Giấy phép được trả đúng một lần trong mọi nhánh thành công, ngoại lệ và bàn giao async của SSE hiện tại.
- Hành vi giới hạn tốc độ 429 sẵn có và tính nguyên tử của swipe/match/notification giữ nguyên khi request qua được cổng.
- Tính năng tắt mặc định và đảo ngược được chỉ bằng một biến môi trường kèm khởi động lại.
- So sánh benchmark dùng đúng nguyên trạng điều kiện và tiêu chí chấp nhận của Issue #9. Không đưa ra tuyên bố hiệu năng trước khi bản ứng viên vượt qua các phép đo đó.

## 13. Các điểm thực tế chưa xác định cần ghi nhận khi cài đặt

- Giá trị tối đa và timeout thực tế của Hikari trên môi trường chạy đã chọn; không chỉ dựa vào giá trị mặc định trong mã nguồn.
- Giá trị `max_connections` thực tế của PostgreSQL, phần dự trữ cho superuser, và số kết nối do ứng dụng, tiến trình giám sát benchmark cùng các client khác sử dụng trong môi trường đo.
- Hệ thống thực tế có giữ đúng 1 instance ứng dụng hay không.
- Issue #26 có làm thay đổi cách cài đặt swipe hay cho thấy áp lực hồ sơ nổi tiếng đã hết hay không.
- Mức dự phòng ban đầu 2 slot cho nhóm non-swipe có cho tỷ lệ từ chối và độ công bằng chấp nhận được không; đây là tham số ứng viên có thể điều chỉnh, không phải hạn mức production mặc định.
