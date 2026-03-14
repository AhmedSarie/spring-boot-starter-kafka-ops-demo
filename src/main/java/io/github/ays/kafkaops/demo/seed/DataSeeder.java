package io.github.ays.kafkaops.demo.seed;

import io.github.ays.kafkaops.demo.inventory.InventoryEvent;
import io.github.ays.kafkaops.demo.order.OrderEvent;
import io.github.ays.kafkaops.demo.order.OrderItem;
import io.github.ays.kafkaops.demo.order.OrderKey;
import io.github.ays.kafkaops.demo.payment.PaymentEventProto.PaymentEvent;
import io.github.ays.kafkaops.demo.shipment.ShipmentEvent;
import io.github.ays.kafkaops.demo.shipment.ShipmentKey;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.header.Headers;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.boot.ApplicationArguments;
import org.springframework.boot.ApplicationRunner;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

@Slf4j
@Component
@ConditionalOnProperty(name = "demo.seed-data", havingValue = "true")
public class DataSeeder implements ApplicationRunner {

    private static final String ORDERS_TOPIC = "orders";
    private static final String PAYMENTS_TOPIC = "payments";
    private static final String SHIPMENTS_TOPIC = "shipments";
    private static final String INVENTORY_TOPIC = "inventory";

    private final KafkaTemplate<Object, Object> avroKafkaTemplate;
    private final KafkaTemplate<String, Object> protoKafkaTemplate;
    private final KafkaTemplate<Object, Object> jsonKafkaTemplate;
    private final KafkaTemplate<String, Object> stringKeyAvroKafkaTemplate;

    public DataSeeder(KafkaTemplate<Object, Object> avroKafkaTemplate,
                      @Qualifier("protoKafkaTemplate") KafkaTemplate<String, Object> protoKafkaTemplate,
                      @Qualifier("jsonKafkaTemplate") KafkaTemplate<Object, Object> jsonKafkaTemplate,
                      @Qualifier("stringKeyAvroKafkaTemplate") KafkaTemplate<String, Object> stringKeyAvroKafkaTemplate) {
        this.avroKafkaTemplate = avroKafkaTemplate;
        this.protoKafkaTemplate = protoKafkaTemplate;
        this.jsonKafkaTemplate = jsonKafkaTemplate;
        this.stringKeyAvroKafkaTemplate = stringKeyAvroKafkaTemplate;
    }

    @Override
    public void run(ApplicationArguments args) throws Exception {
        log.info("Seeding demo data...");
        TimeUnit.SECONDS.sleep(5);

        seedOrders();
        seedPayments();
        seedShipments();
        seedInventory();

        log.info("Demo data seeding complete. Open http://localhost:8080/kafka-ops/index.html");
    }

    private Headers buildHeaders(String source) {
        var headers = new RecordHeaders();
        headers.add("correlationId", UUID.randomUUID().toString().getBytes(StandardCharsets.UTF_8));
        headers.add("source", source.getBytes(StandardCharsets.UTF_8));
        return headers;
    }

    private void seedOrders() {
        String[] customers = {"C-1001", "C-1002", "C-1003", "C-1004", "C-1005"};
        String[] statuses = {"PLACED", "CONFIRMED", "SHIPPED"};
        String[] skus = {"SKU-LAPTOP", "SKU-PHONE", "SKU-TABLET", "SKU-HEADPHONES", "SKU-CHARGER"};
        String[] regions = {"US-EAST", "US-WEST", "EU-CENTRAL", "EU-WEST", "APAC"};
        double[] prices = {999.99, 699.99, 449.99, 149.99, 29.99};

        for (int i = 0; i < 12; i++) {
            var orderId = "ORD-" + UUID.randomUUID().toString().substring(0, 8).toUpperCase();
            var customerId = customers[i % customers.length];
            var sku = skus[i % skus.length];
            var price = prices[i % prices.length];
            var quantity = (i % 3) + 1;

            var key = OrderKey.newBuilder()
                    .setOrderId(orderId)
                    .setRegion(regions[i % regions.length])
                    .build();

            var order = OrderEvent.newBuilder()
                    .setOrderId(orderId)
                    .setCustomerId(customerId)
                    .setItems(List.of(OrderItem.newBuilder()
                            .setSku(sku)
                            .setQuantity(quantity)
                            .setPrice(price)
                            .build()))
                    .setTotalAmount(price * quantity)
                    .setStatus(statuses[i % statuses.length])
                    .setCreatedAt(Instant.now().toString())
                    .build();

            var record = new ProducerRecord<Object, Object>(ORDERS_TOPIC, null, key, order, buildHeaders("order-service"));
            avroKafkaTemplate.send(record);
            log.info("Published order {} [region={}] to {}", orderId, key.getRegion(), ORDERS_TOPIC);
        }

        // Bad orders (negative amount) — consumer will reject, error handler routes to DLT
        for (int i = 0; i < 3; i++) {
            var orderId = "ORD-FAIL-" + UUID.randomUUID().toString().substring(0, 4).toUpperCase();
            var key = OrderKey.newBuilder()
                    .setOrderId(orderId)
                    .setRegion("UNKNOWN")
                    .build();

            var order = OrderEvent.newBuilder()
                    .setOrderId(orderId)
                    .setCustomerId("C-BAD")
                    .setItems(List.of(OrderItem.newBuilder().setSku("SKU-INVALID").setQuantity(1).setPrice(-99.99).build()))
                    .setTotalAmount(-99.99)
                    .setStatus("FAILED")
                    .setCreatedAt(Instant.now().toString())
                    .build();

            var record = new ProducerRecord<Object, Object>(ORDERS_TOPIC, null, key, order, buildHeaders("order-service"));
            avroKafkaTemplate.send(record);
            log.info("Published bad order {} to {} (will be routed to DLT)", orderId, ORDERS_TOPIC);
        }
    }

    private void seedPayments() {
        String[] currencies = {"USD", "EUR", "GBP", "USD", "EUR"};
        PaymentEvent.PaymentMethod[] methods = {
                PaymentEvent.PaymentMethod.CREDIT_CARD,
                PaymentEvent.PaymentMethod.DEBIT,
                PaymentEvent.PaymentMethod.BANK_TRANSFER,
                PaymentEvent.PaymentMethod.CREDIT_CARD,
                PaymentEvent.PaymentMethod.DEBIT
        };

        for (int i = 0; i < 12; i++) {
            var paymentId = "PAY-" + UUID.randomUUID().toString().substring(0, 8).toUpperCase();
            var orderId = "ORD-" + UUID.randomUUID().toString().substring(0, 8).toUpperCase();
            var amount = 50.0 + (i * 25.0);

            var payment = PaymentEvent.newBuilder()
                    .setPaymentId(paymentId)
                    .setOrderId(orderId)
                    .setAmount(amount)
                    .setCurrency(currencies[i % currencies.length])
                    .setMethod(methods[i % methods.length])
                    .setStatus("COMPLETED")
                    .setProcessedAt(Instant.now().toString())
                    .build();

            var record = new ProducerRecord<>(PAYMENTS_TOPIC, null, paymentId, (Object) payment, buildHeaders("payment-service"));
            protoKafkaTemplate.send(record);
            log.info("Published payment {} to {}", paymentId, PAYMENTS_TOPIC);
        }

        // Bad payments (unsupported currency) — consumer will reject, error handler routes to DLT
        for (int i = 0; i < 3; i++) {
            var paymentId = "PAY-FAIL-" + UUID.randomUUID().toString().substring(0, 4).toUpperCase();
            var payment = PaymentEvent.newBuilder()
                    .setPaymentId(paymentId)
                    .setOrderId("ORD-UNKNOWN")
                    .setAmount(999.99)
                    .setCurrency("UNSUPPORTED")
                    .setMethod(PaymentEvent.PaymentMethod.UNKNOWN)
                    .setStatus("FAILED")
                    .setProcessedAt(Instant.now().toString())
                    .build();

            var record = new ProducerRecord<>(PAYMENTS_TOPIC, null, paymentId, (Object) payment, buildHeaders("payment-service"));
            protoKafkaTemplate.send(record);
            log.info("Published bad payment {} to {} (will be routed to DLT)", paymentId, PAYMENTS_TOPIC);
        }
    }

    private void seedShipments() {
        String[] carriers = {"FedEx", "UPS", "DHL", "USPS", "Amazon Logistics"};
        String[] warehouses = {"WH-EAST", "WH-WEST", "WH-CENTRAL"};
        String[] statuses = {"SHIPPED", "IN_TRANSIT", "DELIVERED"};

        for (int i = 0; i < 12; i++) {
            var shipmentId = "SHIP-" + UUID.randomUUID().toString().substring(0, 8).toUpperCase();
            var orderId = "ORD-" + UUID.randomUUID().toString().substring(0, 8).toUpperCase();
            var carrier = carriers[i % carriers.length];
            var tracking = carrier.substring(0, 2).toUpperCase() + "-" + (1000000 + i);

            var key = new ShipmentKey(shipmentId, warehouses[i % warehouses.length]);
            var shipment = new ShipmentEvent(shipmentId, orderId, carrier, tracking,
                    statuses[i % statuses.length], Instant.now().toString());

            var record = new ProducerRecord<Object, Object>(SHIPMENTS_TOPIC, null, key, shipment, buildHeaders("shipment-service"));
            jsonKafkaTemplate.send(record);
            log.info("Published shipment {} [warehouse={}] to {}", shipmentId, key.getWarehouse(), SHIPMENTS_TOPIC);
        }

        // Bad shipments (unknown carrier) — consumer will reject, error handler routes to DLT
        String[] failedOrderIds = {"ORD-50100", "ORD-50200", "ORD-50300"};
        String[] failedWarehouses = {"WH-EAST", "WH-WEST", "WH-CENTRAL"};
        for (int i = 0; i < 3; i++) {
            var shipmentId = "SHIP-FAIL-" + (i + 1);
            var key = new ShipmentKey(shipmentId, failedWarehouses[i]);
            var shipment = new ShipmentEvent(shipmentId, failedOrderIds[i], "UNKNOWN_CARRIER",
                    "NO-TRACKING", "FAILED", Instant.now().toString());

            var record = new ProducerRecord<Object, Object>(SHIPMENTS_TOPIC, null, key, shipment, buildHeaders("shipment-service"));
            jsonKafkaTemplate.send(record);
            log.info("Published bad shipment {} to {} (will be routed to DLT)", shipmentId, SHIPMENTS_TOPIC);
        }
    }

    private void seedInventory() {
        String[] skus = {"SKU-LAPTOP", "SKU-PHONE", "SKU-TABLET", "SKU-HEADPHONES", "SKU-CHARGER"};
        String[] warehouses = {"WH-EAST", "WH-WEST", "WH-CENTRAL"};
        String[] actions = {"RESTOCK", "PICK", "ADJUST", "RESTOCK", "PICK"};
        int[] quantities = {50, -2, 10, 100, -5};

        for (int i = 0; i < 10; i++) {
            var sku = skus[i % skus.length];
            var warehouse = warehouses[i % warehouses.length];

            var event = InventoryEvent.newBuilder()
                    .setSku(sku)
                    .setWarehouse(warehouse)
                    .setQuantity(quantities[i % quantities.length])
                    .setAction(actions[i % actions.length])
                    .setUpdatedAt(Instant.now().toString())
                    .build();

            var record = new ProducerRecord<>(INVENTORY_TOPIC, null, sku, (Object) event, buildHeaders("inventory-service"));
            stringKeyAvroKafkaTemplate.send(record);
            log.info("Published inventory {} [warehouse={}] to {}", sku, warehouse, INVENTORY_TOPIC);
        }
    }
}
