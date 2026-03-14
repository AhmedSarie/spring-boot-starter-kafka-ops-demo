package io.github.ays.kafkaops.demo.seed;

import io.github.ays.kafkaops.demo.order.OrderEvent;
import io.github.ays.kafkaops.demo.order.OrderItem;
import io.github.ays.kafkaops.demo.payment.PaymentEventProto.PaymentEvent;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.boot.ApplicationArguments;
import org.springframework.boot.ApplicationRunner;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

import java.time.Instant;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

@Slf4j
@Component
@ConditionalOnProperty(name = "demo.seed-data", havingValue = "true")
public class DataSeeder implements ApplicationRunner {

    private static final String ORDERS_TOPIC = "orders";
    private static final String ORDERS_DLT = "orders.DLT";
    private static final String PAYMENTS_TOPIC = "payments";
    private static final String PAYMENTS_DLT = "payments.DLT";

    private final KafkaTemplate<String, Object> avroKafkaTemplate;
    private final KafkaTemplate<String, Object> protoKafkaTemplate;

    public DataSeeder(KafkaTemplate<String, Object> avroKafkaTemplate,
                      @Qualifier("protoKafkaTemplate") KafkaTemplate<String, Object> protoKafkaTemplate) {
        this.avroKafkaTemplate = avroKafkaTemplate;
        this.protoKafkaTemplate = protoKafkaTemplate;
    }

    @Override
    public void run(ApplicationArguments args) throws Exception {
        log.info("Seeding demo data...");
        TimeUnit.SECONDS.sleep(5);

        seedOrders();
        seedPayments();

        log.info("Demo data seeding complete. Open http://localhost:8080/kafka-ops/index.html");
    }

    private void seedOrders() {
        String[] customers = {"C-1001", "C-1002", "C-1003", "C-1004", "C-1005"};
        String[] statuses = {"PLACED", "CONFIRMED", "SHIPPED"};
        String[] skus = {"SKU-LAPTOP", "SKU-PHONE", "SKU-TABLET", "SKU-HEADPHONES", "SKU-CHARGER"};
        double[] prices = {999.99, 699.99, 449.99, 149.99, 29.99};

        for (int i = 0; i < 12; i++) {
            var orderId = "ORD-" + UUID.randomUUID().toString().substring(0, 8).toUpperCase();
            var customerId = customers[i % customers.length];
            var sku = skus[i % skus.length];
            var price = prices[i % prices.length];
            var quantity = (i % 3) + 1;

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

            avroKafkaTemplate.send(ORDERS_TOPIC, orderId, order);
            log.info("Published order {} to {}", orderId, ORDERS_TOPIC);
        }

        // Seed DLT with "failed" orders (negative amounts)
        for (int i = 0; i < 3; i++) {
            var orderId = "ORD-FAIL-" + UUID.randomUUID().toString().substring(0, 4).toUpperCase();
            var order = OrderEvent.newBuilder()
                    .setOrderId(orderId)
                    .setCustomerId("C-BAD")
                    .setItems(List.of(OrderItem.newBuilder().setSku("SKU-INVALID").setQuantity(1).setPrice(-99.99).build()))
                    .setTotalAmount(-99.99)
                    .setStatus("FAILED")
                    .setCreatedAt(Instant.now().toString())
                    .build();

            avroKafkaTemplate.send(ORDERS_DLT, orderId, order);
            log.info("Published failed order {} to {}", orderId, ORDERS_DLT);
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

            protoKafkaTemplate.send(PAYMENTS_TOPIC, paymentId, payment);
            log.info("Published payment {} to {}", paymentId, PAYMENTS_TOPIC);
        }

        // Seed DLT with "failed" payments (unsupported currency)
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

            protoKafkaTemplate.send(PAYMENTS_DLT, paymentId, payment);
            log.info("Published failed payment {} to {}", paymentId, PAYMENTS_DLT);
        }
    }
}
