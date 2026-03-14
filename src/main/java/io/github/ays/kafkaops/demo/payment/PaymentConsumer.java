package io.github.ays.kafkaops.demo.payment;

import io.github.ays.kafka.ops.ContainerConfig;
import io.github.ays.kafka.ops.KafkaOpsAwareConsumer;
import io.github.ays.kafka.ops.TopicConfig;
import io.github.ays.kafkaops.demo.payment.PaymentEventProto.PaymentEvent;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Service;

@Slf4j
@Service
public class PaymentConsumer implements KafkaOpsAwareConsumer<String, PaymentEvent> {

    @KafkaListener(topics = {"payments", "payments.demo-app.retry"}, groupId = "demo-payments",
            containerFactory = "protoContainerFactory")
    @Override
    public void consume(ConsumerRecord<String, PaymentEvent> record) {
        var payment = record.value();
        if ("UNSUPPORTED".equals(payment.getCurrency())) {
            throw new IllegalArgumentException("Payment " + payment.getPaymentId() + " has unsupported currency");
        }
        log.info("Processed payment {} for order {} — {} {}", payment.getPaymentId(), payment.getOrderId(),
                payment.getAmount(), payment.getCurrency());
    }

    @Override
    public TopicConfig getTopic() {
        return TopicConfig.of("payments")
                .withDlt("payments.demo-app.dlt")
                .withRetry("payments.demo-app.retry");
    }

    @Override
    public ContainerConfig getContainer() {
        return ContainerConfig.of("protoContainerFactory");
    }

    // No getValueCodec() override needed —
    // the library auto-resolves ProtoMessageCodec for Protobuf types.
}
