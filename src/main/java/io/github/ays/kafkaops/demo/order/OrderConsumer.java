package io.github.ays.kafkaops.demo.order;

import io.github.ays.kafka.ops.KafkaOpsAwareConsumer;
import io.github.ays.kafka.ops.TopicConfig;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Service;

@Slf4j
@Service
public class OrderConsumer implements KafkaOpsAwareConsumer<OrderKey, OrderEvent> {

    @KafkaListener(topics = {"orders", "orders.demo-app.retry"}, groupId = "demo-orders")
    @Override
    public void consume(ConsumerRecord<OrderKey, OrderEvent> record) {
        var order = record.value();
        var key = record.key();
        if (order.getTotalAmount() < 0) {
            throw new IllegalArgumentException("Order " + order.getOrderId() + " has negative total: " + order.getTotalAmount());
        }
        log.info("Processed order {} [region={}] for customer {} — total: ${}",
                order.getOrderId(), key.getRegion(), order.getCustomerId(), order.getTotalAmount());
    }

    @Override
    public TopicConfig getTopic() {
        return TopicConfig.of("orders")
                .withDlt("orders.demo-app.dlt")
                .withRetry("orders.demo-app.retry");
    }

    // No codec overrides needed —
    // the library auto-resolves AvroMessageCodec for Avro types.
}
