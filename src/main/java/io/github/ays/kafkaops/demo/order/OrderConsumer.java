package io.github.ays.kafkaops.demo.order;

import io.github.ays.kafka.ops.AvroValueCodec;
import io.github.ays.kafka.ops.KafkaOpsAwareConsumer;
import io.github.ays.kafka.ops.TopicConfig;
import io.github.ays.kafka.ops.ValueCodec;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Service;

@Slf4j
@Service
public class OrderConsumer implements KafkaOpsAwareConsumer<String, OrderEvent> {

    @KafkaListener(topics = {"orders", "orders-retry"}, groupId = "demo-orders")
    @Override
    public void consume(ConsumerRecord<String, OrderEvent> record) {
        var order = record.value();
        log.info("Processed order {} for customer {} — total: ${}", order.getOrderId(), order.getCustomerId(), order.getTotalAmount());
    }

    @Override
    public TopicConfig getTopic() {
        return TopicConfig.of("orders")
                .withDlt("orders.DLT")
                .withRetry("orders-retry");
    }

    @Override
    public ValueCodec<OrderEvent> getValueCodec() {
        return new AvroValueCodec<>(OrderEvent.getClassSchema());
    }
}
