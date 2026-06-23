# SS01_HW05 - Thiết kế Hệ thống Hướng Sự kiện và Xử lý Đơn hàng

## 1. Ý đồ thiết kế quy trình 3 bước

SpeedyCart sử dụng kiến trúc Event-Driven Architecture để xử lý các tác vụ sau khi đơn hàng hoàn tất.

Luồng thiết kế:

Order Service → Message Broker → Consumer Services

Trong đó:

- Order Service phát sinh OrderCompletedEvent.
- Message Broker phân phối event.
- Email Service gửi email xác nhận.
- Reward Service cộng điểm thành viên.
- Warehouse Service nhận thông báo đóng gói.

Quy trình 3 bước:

1. Chọn Message Broker phù hợp giữa Kafka và RabbitMQ.
2. Thiết kế cơ chế chống mất dữ liệu và chống gửi email trùng bằng Redis.
3. Xây dựng Kafka Consumer Spring Boot có Retry và DLQ.

# 2. Bước 1 - Lựa chọn Message Broker

## Prompt

```text
Bạn là System Designer.

Hãy thiết kế hệ thống Event-Driven cho SpeedyCart.
Khi đơn hàng hoàn tất, hệ thống tạo OrderCompletedEvent và gửi đến các consumer:
- Email Service
- Reward Service
- Warehouse Service

Hãy đề xuất và so sánh hai giải pháp:
1. Apache Kafka
2. RabbitMQ

Yêu cầu:
- So sánh hiệu năng.
- So sánh khả năng mở rộng.
- So sánh độ tin cậy.
- So sánh cơ chế lưu trữ message.
- Đưa ra lựa chọn phù hợp cho hệ thống thương mại điện tử.
```

````

## AI Response

```text
Apache Kafka và RabbitMQ đều có thể sử dụng làm Message Broker.

Bảng so sánh:

| Tiêu chí | Apache Kafka | RabbitMQ |
|---|---|---|
| Hiệu năng | Rất cao, xử lý hàng triệu event/giây | Tốt, phù hợp message nhỏ |
| Scalability | Dễ mở rộng bằng cách thêm broker, partition | Mở rộng queue nhưng phức tạp hơn |
| Lưu trữ message | Lưu dạng log, giữ message theo thời gian | Message thường xóa sau khi consume |
| Consumer | Nhiều consumer đọc độc lập | Queue-based consumer |
| Độ tin cậy | Có replication, đảm bảo không mất event | Có ACK, durable queue |

Với SpeedyCart, Kafka phù hợp hơn vì:
- Lượng OrderCompletedEvent có thể tăng cao.
- Nhiều dịch vụ cần đọc cùng một event.
- Có khả năng replay event khi service gặp lỗi.
- Phù hợp kiến trúc microservice.

RabbitMQ phù hợp hơn với hệ thống cần routing message đơn giản và xử lý realtime nhỏ.
```

# 3. Bước 2 - Xử lý sự cố Email Service và Idempotency

## Prompt

```text
Bạn là kiến trúc sư hệ thống.

Giả sử Email Service bị sập nguồn trong 3 tiếng.

Hãy phân tích:
- Event OrderCompletedEvent trên Broker có bị mất không?
- Khi Email Service hoạt động lại, làm sao gửi đúng một email cho mỗi đơn hàng?
- Làm sao tránh gửi email trùng?

Hãy đề xuất giải pháp sử dụng Redis làm Idempotency Key Store.

Yêu cầu:
- Giải thích cách lưu eventId.
- Giải thích luồng xử lý consumer.
- Đảm bảo mỗi event chỉ được xử lý một lần.
```

## AI Response

```text
Nếu sử dụng Kafka, OrderCompletedEvent không bị mất khi Email Service dừng.

Kafka lưu event trong topic theo retention time.
Khi Email Service hoạt động lại, consumer có thể đọc lại message chưa xử lý.

Giải pháp chống gửi trùng:

1. Khi nhận event:
- Lấy eventId.
- Kiểm tra Redis.

Ví dụ:

email:processed:{eventId}

2. Nếu key tồn tại:
- Event đã gửi email.
- Bỏ qua.

3. Nếu key chưa tồn tại:
- Gửi email.
- Lưu eventId vào Redis.

Luồng:

Kafka Event
     |
     v
Kafka Consumer
     |
     v
Check Redis
     |
 +---+---+
 |       |
Có     Chưa có
 |       |
Skip   Send Email
         |
         v
     Save Redis Key


Redis giúp tạo Idempotency Key để đảm bảo cùng một event không gửi email nhiều lần.
```

# 4. Bước 3 - Kafka Consumer Spring Boot

## Prompt

```text
Bạn là Senior Developer Java Spring Boot.

Hãy viết Kafka Consumer xử lý OrderCompletedEvent.

Yêu cầu:
- Sử dụng @KafkaListener.
- Class OrderEventListener.
- Dùng RedisTemplate kiểm tra eventId.
- Nếu eventId tồn tại thì bỏ qua.
- Nếu chưa tồn tại thì gọi Email Service.
- Sau khi gửi thành công lưu eventId vào Redis.

Nếu Mail Server lỗi:
- Retry tự động.
- Sau 3 lần thất bại chuyển sang Dead Letter Queue.

Code cần:
- Spring Boot.
- @Slf4j logging.
- Exception handling.
```

## AI Response

```java
@Slf4j
@Service
public class OrderEventListener {

    private final RedisTemplate<String, String> redisTemplate;
    private final EmailService emailService;

    public OrderEventListener(
            RedisTemplate<String, String> redisTemplate,
            EmailService emailService) {
        this.redisTemplate = redisTemplate;
        this.emailService = emailService;
    }


    @KafkaListener(
        topics = "order-completed",
        groupId = "email-service"
    )
    public void handleOrderEvent(OrderCompletedEvent event) {

        String key = "email:processed:" + event.getEventId();

        if(Boolean.TRUE.equals(
            redisTemplate.hasKey(key))) {

            log.info(
              "Event {} already processed",
              event.getEventId());

            return;
        }


        try {

            emailService.sendEmail(event);

            redisTemplate.opsForValue()
                .set(key, "DONE");

            log.info(
              "Email sent successfully {}",
              event.getEventId());

        }
        catch(Exception e) {

            log.error(
              "Send email failed",
              e);

            throw new RuntimeException(e);
        }
    }
}
```

Cấu hình Retry:

```text
Retry xử lý message tối đa 3 lần.

Nếu thất bại:
Consumer gửi event sang Dead Letter Queue.

DLQ giúp:
- Lưu event lỗi.
- Không chặn các message khác.
- Có thể xử lý lại sau.
```

# Kết luận

Thiết kế sử dụng Kafka + Redis giúp SpeedyCart:

- Xử lý bất đồng bộ.
- Không mất event.
- Chống gửi email trùng.
- Dễ mở rộng thêm service.
- Đảm bảo tính ổn định khi xảy ra lỗi.

```

```
````
