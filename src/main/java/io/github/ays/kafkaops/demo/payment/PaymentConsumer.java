package io.github.ays.kafkaops.demo.payment;

import io.github.ays.kafka.ops.ContainerConfig;
import io.github.ays.kafka.ops.KafkaOpsAwareConsumer;
import io.github.ays.kafka.ops.ProtoValueCodec;
import io.github.ays.kafka.ops.TopicConfig;
import io.github.ays.kafka.ops.ValueCodec;
import io.github.ays.kafkaops.demo.payment.PaymentEventProto.PaymentEvent;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Service;

@Slf4j
@Service
public class PaymentConsumer implements KafkaOpsAwareConsumer<String, PaymentEvent> {

    @KafkaListener(topics = {"payments", "payments-retry"}, groupId = "demo-payments",
            containerFactory = "protoContainerFactory")
    @Override
    public void consume(ConsumerRecord<String, PaymentEvent> record) {
        var payment = record.value();
        log.info("Processed payment {} for order {} — {} {}", payment.getPaymentId(), payment.getOrderId(),
                payment.getAmount(), payment.getCurrency());
    }

    @Override
    public TopicConfig getTopic() {
        return TopicConfig.of("payments")
                .withDlt("payments.DLT")
                .withRetry("payments-retry");
    }

    @Override
    public ContainerConfig getContainer() {
        return ContainerConfig.of("protoContainerFactory");
    }

    @Override
    public ValueCodec<PaymentEvent> getValueCodec() {
        return new ProtoValueCodec<>(PaymentEvent.getDefaultInstance());
    }
}
