package io.github.ays.kafkaops.demo.shipment;

import io.github.ays.kafka.ops.ContainerConfig;
import io.github.ays.kafka.ops.KafkaOpsAwareConsumer;
import io.github.ays.kafka.ops.TopicConfig;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Service;

@Slf4j
@Service
public class ShipmentConsumer implements KafkaOpsAwareConsumer<ShipmentKey, ShipmentEvent> {

    @KafkaListener(topics = {"shipments", "shipments.demo-app.retry"}, groupId = "demo-shipments",
            containerFactory = "jsonContainerFactory")
    @Override
    public void consume(ConsumerRecord<ShipmentKey, ShipmentEvent> record) {
        var shipment = record.value();
        if ("UNKNOWN_CARRIER".equals(shipment.getCarrier())) {
            throw new IllegalArgumentException("Shipment " + shipment.getShipmentId() + " has unknown carrier");
        }
        log.info("Processed shipment {} for order {} — carrier: {}, tracking: {}",
                shipment.getShipmentId(), shipment.getOrderId(),
                shipment.getCarrier(), shipment.getTrackingNumber());
    }

    @Override
    public TopicConfig getTopic() {
        return TopicConfig.of("shipments")
                .withDlt("shipments.demo-app.dlt")
                .withRetry("shipments.demo-app.retry");
    }

    @Override
    public ContainerConfig getContainer() {
        return ContainerConfig.of("jsonContainerFactory");
    }

    // No getKeyCodec() or getValueCodec() override needed —
    // the library auto-resolves JsonMessageCodec for plain POJO types.
}
