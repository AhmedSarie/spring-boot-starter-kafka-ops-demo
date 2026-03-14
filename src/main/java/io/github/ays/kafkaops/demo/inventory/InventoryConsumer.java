package io.github.ays.kafkaops.demo.inventory;

import io.github.ays.kafka.ops.ContainerConfig;
import io.github.ays.kafka.ops.KafkaOpsAwareConsumer;
import io.github.ays.kafka.ops.TopicConfig;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Service;

@Slf4j
@Service
public class InventoryConsumer implements KafkaOpsAwareConsumer<String, InventoryEvent> {

    @KafkaListener(topics = "inventory", groupId = "demo-inventory",
            containerFactory = "stringKeyAvroContainerFactory")
    @Override
    public void consume(ConsumerRecord<String, InventoryEvent> record) {
        var event = record.value();
        log.info("Processed inventory {} — warehouse: {}, qty: {}, action: {}",
                event.getSku(), event.getWarehouse(), event.getQuantity(), event.getAction());
    }

    @Override
    public TopicConfig getTopic() {
        return TopicConfig.of("inventory");
    }

    @Override
    public ContainerConfig getContainer() {
        return ContainerConfig.of("stringKeyAvroContainerFactory");
    }

    // No DLT or retry configured — simplest consumer example.
    // No codec overrides needed — the library auto-resolves
    // StringMessageCodec for the key and AvroMessageCodec for the value.
}
