# BÀI 5: Thực hành Thiết kế Hệ thống Hướng Sự kiện và Xử lý Đơn hàng (Creative/Advanced)

### 1. Ý đồ thiết kế quy trình 3 bước

Quy trình 3 bước này được thiết kế theo chuẩn tư duy của một Kiến trúc sư Hệ thống (System Architect) kết nối với Kỹ sư Phát triển (Senior Developer), đi từ tổng quan đến chi tiết (Top-Down Approach):
* **Bước 1 (Architectural Decision - Lựa chọn công nghệ):** Tránh việc vội vàng viết code khi chưa chọn đúng công cụ. Đặt hai công nghệ Message Broker hàng đầu (Kafka và RabbitMQ) lên bàn cân để đánh giá sự phù hợp với bài toán phân phối sự kiện đơn hàng của SpeedyCart.
* **Bước 2 (Risk Management - Quản trị rủi ro):** Đưa ra kịch bản thảm họa (What-if) phổ biến nhất trong hệ thống phân tán: Down-time của Consumer. Bước này buộc AI phải giải quyết bài toán cốt lõi của Event-Driven Architecture là tính bất biến (Idempotency) để bảo vệ trải nghiệm người dùng cuối (không gửi spam email).
* **Bước 3 (Implementation & Reliability - Hiện thực hóa):** Chuyển từ bản thiết kế sang mã nguồn. Việc yêu cầu sử dụng Chain-of-Thought (CoT) kết hợp với Retry và DLQ (Dead Letter Queue) ép AI phải viết ra dòng code đạt tiêu chuẩn doanh nghiệp (Production-ready), có khả năng tự phục hồi và cảnh báo khi hệ thống sụp đổ thực sự.

### 2. Nội dung 3 Prompt được thiết kế

**Prompt Bước 1 (Tư vấn và lựa chọn Broker):**
> **[Role & Context]** Hãy đóng vai trò là một System Architect cho hệ thống E-commerce SpeedyCart. Khi đơn hàng hoàn tất, hệ thống cần phát ra sự kiện `OrderCompletedEvent` để các dịch vụ khác (Email, Điểm thưởng, Nhà kho) tiêu thụ một cách độc lập thông qua Message Broker.
> **[Options & Trade-offs]** Hãy đề xuất và lập bảng so sánh chi tiết giữa 2 giải pháp: Apache Kafka và RabbitMQ cho kiến trúc này. Tiêu chí so sánh: Hiệu năng (Throughput/Latency), Khả năng mở rộng (Scalability), Độ tin cậy (Cơ chế lưu trữ message) và Mô hình phân phối (Pub/Sub vs Queue).

**Prompt Bước 2 (Phân tích kịch bản sập hệ thống - What-if Scenario):**
> **[Role & Context]** Tiếp tục với vai trò System Architect. Cấu hình hiện tại đã chọn Kafka làm Message Broker.
> **[What-if Scenario]** Hãy phân tích kịch bản sự cố sau: Nếu dịch vụ gửi Email (Email Service) bị sập nguồn trong 3 tiếng, các tin nhắn `OrderCompletedEvent` trên Broker có bị mất không? 
> **[Problem Solving]** Khi Email Service hoạt động trở lại, nó sẽ đọc lại một loạt tin nhắn cũ. Làm thế nào để đảm bảo nó chỉ tiêu thụ và gửi đúng 1 email cho mỗi đơn hàng (chống gửi trùng lặp - Idempotency)? Hãy đề xuất giải pháp chi tiết sử dụng Redis làm Idempotency Key Store.

**Prompt Bước 3 (Sinh mã nguồn với CoT, Retry & DLQ):**
> **[Role & Context]** Bây giờ, hãy chuyển sang vai trò Senior Java Developer. Nhiệm vụ của bạn là hiện thực hóa giải pháp trên bằng Spring Boot.
> **[Tasks - CoT & Implementation]** Hãy áp dụng tư duy suy luận từng bước (Chain-of-thought) để viết mã nguồn cho `OrderEventListener` (Kafka Consumer). 
> **[Constraints]**:
> 1. Trình bày các bước logic trước khi code.
> 2. Sử dụng `@KafkaListener` để lắng nghe sự kiện.
> 3. Tích hợp `RedisTemplate` để kiểm tra event_id (Idempotency Key). Nếu đã xử lý, bỏ qua. Nếu chưa, tiến hành gửi email và lưu key vào Redis có thời hạn (TTL).
> 4. Cấu hình cơ chế tự động Retry 3 lần nếu gọi Mail Server thất bại, sau 3 lần thì đẩy message vào Dead Letter Queue (DLQ) bằng `@RetryableTopic`.
> 5. Ghi log tiến trình bằng `@Slf4j`.

### 3. Minh chứng thực tế (Log chat Iterative Prompting)

Dưới đây là mô phỏng quá trình tương tác thực tế với AI qua 3 lượt chat:

#### [LƯỢT CHAT 1 - BƯỚC 1]

**USER:** *Thiết kế prompt yêu cầu AI đề xuất và so sánh 2 giải pháp: Dùng Apache Kafka và RabbitMQ để phân phối sự kiện đơn hàng (OrderCompletedEvent) cho các dịch vụ tiêu thụ (consumers). Lập bảng so sánh về hiệu năng, khả năng mở rộng (Scalability) và độ tin cậy.*

**AI:** Chào bạn, đối với bài toán Event-Driven Architecture cho SpeedyCart, cả Kafka và RabbitMQ đều là những lựa chọn xuất sắc, nhưng chúng phục vụ các triết lý thiết kế khác nhau. Dưới đây là bảng so sánh chi tiết để bạn dễ dàng ra quyết định:

| Tiêu chí | Apache Kafka | RabbitMQ |
| :--- | :--- | :--- |
| **Mô hình cốt lõi** | Distributed Commit Log (Lưu vết dữ liệu dạng Append-only). Các consumer tự "kéo" (Pull) tin nhắn. | Smart Broker / Dumb Consumer. Broker chủ động "đẩy" (Push) tin nhắn đến các queue theo định tuyến (Routing). |
| **Hiệu năng & Thông lượng** | Thông lượng (Throughput) cực kỳ khủng khiếp (hàng triệu msg/s). Độ trễ thấp. | Thông lượng tốt (hàng chục ngàn msg/s) nhưng độ trễ (Latency) cực thấp, tính bằng sub-millisecond. |
| **Khả năng mở rộng (Scale)** | Rất dễ dàng scale theo chiều ngang nhờ cơ chế Partitioning. | Phức tạp hơn, scale theo dạng Cluster nhưng dễ bị nghẽn ở các node đồng bộ. |
| **Độ tin cậy & Lưu trữ** | Tin nhắn được lưu trên ổ cứng (Disk) theo thời gian cấu hình (vd: 7 ngày). Consumer đọc xong tin nhắn KHÔNG bị xóa. | Tin nhắn chủ yếu lưu trên RAM. Mặc định đọc xong (ACK) là bị xóa ngay. |
| **Sự phù hợp cho SpeedyCart** | Phù hợp nhất. Một sự kiện `OrderCompleted` có thể được nhiều Service (Email, Kho, Điểm) cùng đọc độc lập mà không ảnh hưởng nhau (Fan-out). | Cũng làm được (Dùng Fanout Exchange), nhưng quản lý nhiều Queue phức tạp hơn nếu thêm nhiều Service tiêu thụ sau này. |

**Kết luận:** Với hệ thống thương mại điện tử cần lưu vết sự kiện dài hạn và mở rộng nhiều dịch vụ phụ trợ trong tương lai, **Apache Kafka** là lựa chọn kiến trúc tối ưu nhất.

#### [LƯỢT CHAT 2 - BƯỚC 2]

**USER:** *Thiết kế prompt thứ hai giả định sự cố: "Nếu dịch vụ gửi Email bị sập nguồn trong 3 tiếng, tin nhắn trên Broker có bị mất không? Khi Email Service hoạt động trở lại, làm thế nào để đảm bảo nó chỉ tiêu thụ và gửi đúng 1 email cho mỗi đơn hàng (chống gửi trùng email - Idempotency), tránh làm phiền khách hàng? Hãy đề xuất giải pháp sử dụng Redis làm Idempotency Key Store."*

**AI:** Một kịch bản rất thực tế! Trong hệ thống phân tán, sự cố đứt gãy dịch vụ (Downtime) là điều chắc chắn sẽ xảy ra.

**1. Tin nhắn có bị mất khi Email Service sập 3 tiếng không?**
**KHÔNG.** Vì kiến trúc của chúng ta dùng Kafka. Kafka lưu tin nhắn dưới dạng log file trên ổ cứng. Tin nhắn sẽ tồn tại ở đó (theo cấu hình Retention Policy, thường là 7 ngày) bất kể Consumer có đang sống hay chết. Khi Email Service (Consumer) khởi động lại, nó sẽ tiếp tục đọc tin nhắn từ vị trí (Offset) cuối cùng mà nó đã lưu (commit) trước khi sập.

**2. Giải pháp chống gửi trùng lặp (Idempotency) với Redis:**
Dù Kafka đảm bảo phân phối tin nhắn (At-least-once delivery), rủi ro lớn nhất là khi Email Service gửi email thành công nhưng sập ngay trước khi kịp báo cáo (commit offset) cho Kafka. Khi sống lại, nó đọc lại tin nhắn cũ và gửi email lần thứ 2. 
Để giải quyết, ta biến Redis thành một **Idempotency Key Store**:
* Mỗi `OrderCompletedEvent` phải chứa một `eventId` duy nhất (UUID).
* Trước khi Email Service gửi thư, nó hỏi Redis: `SETNX processed_event:{eventId} "DONE"` (Lệnh SET if Not eXists).
* Nếu Redis trả về `1` (True): Key chưa tồn tại -> Đây là tin nhắn mới -> Gửi Email -> Ghi nhận thành công. Thiết lập TTL cho key này khoảng 24-48 giờ để giải phóng bộ nhớ.
* Nếu Redis trả về `0` (False): Key đã tồn tại -> Tin nhắn này đã được xử lý trong quá khứ -> **BỎ QUA (Skip)**, không gửi email nữa, chỉ commit offset cho Kafka.

#### [LƯỢT CHAT 3 - BƯỚC 3]

**USER:** *Thiết kế prompt thứ ba yêu cầu AI đóng vai là Senior Developer, áp dụng cấu trúc CoT (suy nghĩ từng bước) để viết mã nguồn Java Spring Boot cho một Kafka Consumer (OrderEventListener). Ràng buộc: Sử dụng @KafkaListener, tích hợp với Redis Template để kiểm tra xem event ID đã được xử lý chưa trước khi gọi Email Service gửi thư. Nếu gặp lỗi kết nối với Mail Server, hãy cấu hình cơ chế tự động gửi lại (Retry) và chuyển sang Dead Letter Queue (DLQ) sau 3 lần thất bại. Code phải có logging bằng @Slf4j.*

**AI:** Rất tuyệt. Để đảm bảo hệ thống vận hành trơn tru trên Production, tôi sẽ áp dụng Chain-of-Thought trước khi bắt tay vào code.

**[Suy luận từng bước - CoT]**
1.  **Tiếp nhận sự kiện:** Tạo một method gắn `@KafkaListener` để lắng nghe topic `order-completed-topic`. Spring Boot sẽ tự động map payload JSON thành object `OrderEvent`.
2.  **Kiểm tra Idempotency (Redis):** Tạo một key từ `eventId`. Sử dụng `redisTemplate.opsForValue().setIfAbsent(key, "COMPLETED", Duration.ofHours(24))`.
    * Nếu trả về `false`: Cảnh báo log và return ngay lập tức.
    * Nếu trả về `true`: Đi tiếp sang bước gửi email.
3.  **Xử lý nghiệp vụ:** Gọi hàm gửi email mô phỏng.
4.  **Thiết lập Retry & DLQ:** Nếu server mail chập chờn ném ra Exception, Spring Kafka cung cấp một vũ khí mạnh mẽ là `@RetryableTopic`. Tôi sẽ cấu hình thử lại 3 lần (Backoff: 2s, 4s, 8s). Nếu sau 3 lần vẫn lỗi, tin nhắn tự động bị ném sang topic `order-completed-topic-dlt` (Dead Letter Topic) để xử lý nhân công sau, đảm bảo không chặn (block) luồng đọc của các đơn hàng khác.
5.  **Rollback Redis (Trường hợp ngoại lệ):** Nếu lỗi xảy ra TRƯỚC KHI email được gửi đi thành công, ta phải xóa key trong Redis để lần Retry sau còn có thể chạy được.

**[Mã nguồn Java Spring Boot]**

```java
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.kafka.annotation.DltHandler;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.annotation.RetryableTopic;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.retry.annotation.Backoff;
import org.springframework.stereotype.Service;

import java.time.Duration;

@Slf4j
@Service
@RequiredArgsConstructor
public class OrderEventListener {

    private final StringRedisTemplate redisTemplate;
    private final EmailService emailService; // Mocked Service

    private static final String IDEMPOTENCY_PREFIX = "email_processed:event:";
    private static final long TTL_HOURS = 24;

    /**
     * Lắng nghe Kafka, có cơ chế Retry 3 lần với backoff cấp số nhân.
     * Nếu sau 3 lần vẫn lỗi -> tự động đẩy sang DLT (Dead Letter Topic)
     */
    @RetryableTopic(
            attempts = "3",
            backoff = @Backoff(delay = 2000, multiplier = 2.0),
            autoCreateTopics = "false" // Thường cấu hình tự động tạo topic qua Terraform/DevOps
    )
    @KafkaListener(topics = "order-completed-topic", groupId = "email-service-group")
    public void handleOrderCompleted(OrderEvent event) {
        log.info("Nhận sự kiện đơn hàng: EventID={}, OrderID={}", event.getEventId(), event.getOrderId());

        String idempotencyKey = IDEMPOTENCY_PREFIX + event.getEventId();

        // BƯỚC 1: Kiểm tra tính bất biến (Idempotency) với Redis SETNX
        Boolean isNewEvent = redisTemplate.opsForValue()
                .setIfAbsent(idempotencyKey, "PROCESSING", Duration.ofHours(TTL_HOURS));

        if (Boolean.FALSE.equals(isNewEvent)) {
            log.warn("Sự kiện EventID={} đã được xử lý. Bỏ qua để tránh gửi trùng Email!", event.getEventId());
            return;
        }

        try {
            // BƯỚC 2: Thực thi nghiệp vụ gửi Email
            log.info("Đang gửi email xác nhận cho đơn hàng: {}", event.getOrderId());
            emailService.sendOrderConfirmation(event.getCustomerEmail(), event.getOrderId());
            
            // Đánh dấu hoàn tất
            redisTemplate.opsForValue().set(idempotencyKey, "COMPLETED", Duration.ofHours(TTL_HOURS));
            log.info("Gửi email thành công cho EventID={}", event.getEventId());

        } catch (Exception ex) {
            // LỖI: Xóa key Redis để các luồng Retry tiếp theo có thể thực thi lại
            redisTemplate.delete(idempotencyKey);
            log.error("Lỗi khi gửi email cho EventID={}. Đang chờ Retry...", event.getEventId(), ex);
            
            // Ném exception để kích hoạt cơ chế Retry của @RetryableTopic
            throw ex; 
        }
    }

    /**
     * Lắng nghe Dead Letter Queue (DLQ)
     * Chạy khi message đã thất bại cả 3 lần Retry
     */
    @DltHandler
    public void handleDlt(OrderEvent event, @Header(KafkaHeaders.EXCEPTION_MESSAGE) String errorMsg) {
        log.error("CẢNH BÁO DLQ: Gửi email thất bại vĩnh viễn cho OrderID={} (EventID={}). Nguyên nhân: {}. Đang lưu vào database để xử lý thủ công!", 
                event.getOrderId(), event.getEventId(), errorMsg);
        // Logic phụ: Lưu vào bảng `failed_events` trong DB để admin xem xét
    }
}

// --- DTO mô phỏng ---
@lombok.Data
class OrderEvent {
    private String eventId;
    private String orderId;
    private String customerEmail;
}
```