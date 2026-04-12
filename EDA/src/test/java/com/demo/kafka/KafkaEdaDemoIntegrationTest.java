package com.demo.kafka;

import com.demo.kafka.consumer.FulfillmentConsumer;
import com.demo.kafka.model.Event;
import com.demo.kafka.producer.OrderProducer;
import com.demo.kafka.producer.PaymentProducer;
import com.demo.kafka.producer.InventoryProducer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.ActiveProfiles;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;

@SpringBootTest
@ActiveProfiles("test")
@DirtiesContext
@EmbeddedKafka(
        partitions = 3,
        topics = {"orders", "payments", "inventory"},
        brokerProperties = {
                "listeners=PLAINTEXT://localhost:9093",
                "port=9093"
        }
)
class KafkaEdaDemoIntegrationTest {

    @Autowired private OrderProducer     orderProducer;
    @Autowired private PaymentProducer   paymentProducer;
    @Autowired private InventoryProducer inventoryProducer;

    private final CountDownLatch orderLatch     = new CountDownLatch(1);
    private final CountDownLatch paymentLatch   = new CountDownLatch(1);
    private final CountDownLatch inventoryLatch = new CountDownLatch(1);

    private Event receivedOrder;
    private Event receivedPayment;
    private Event receivedInventory;

    // ── Order flow ────────────────────────────────────────────────────────────

    @Test
    @Timeout(15)
    void orderPlaced_shouldReachFulfillmentConsumer() throws InterruptedException {
        orderProducer.placeOrder("cust-99", "prod-X", 3).join();

        boolean received = orderLatch.await(10, TimeUnit.SECONDS);

        assertThat(received).isTrue();
        assertThat(receivedOrder).isNotNull();
        assertThat(receivedOrder.getEventType()).isEqualTo("order.placed");
        assertThat(receivedOrder.getSource()).isEqualTo("order-service");
        assertThat(receivedOrder.getPayload()).containsKey("orderId");
        assertThat(receivedOrder.getPayload().get("customerId")).isEqualTo("cust-99");
        assertThat(receivedOrder.getPayload().get("quantity")).isEqualTo(3);
    }

    @Test
    @Timeout(15)
    void paymentProcessed_shouldReachFulfillmentConsumer() throws InterruptedException {
        paymentProducer.paymentProcessed("ord-abc", 49.99, "EUR").join();

        boolean received = paymentLatch.await(10, TimeUnit.SECONDS);

        assertThat(received).isTrue();
        assertThat(receivedPayment.getEventType()).isEqualTo("payment.processed");
        assertThat(receivedPayment.getPayload().get("amount")).isEqualTo(49.99);
    }

    @Test
    @Timeout(15)
    void stockLow_shouldReachWarehouseConsumer() throws InterruptedException {
        inventoryProducer.stockLow("prod-Z", 3, 10).join();

        boolean received = inventoryLatch.await(10, TimeUnit.SECONDS);

        assertThat(received).isTrue();
        assertThat(receivedInventory.getEventType()).isEqualTo("stock.low");
        assertThat(receivedInventory.getPayload().get("alert")).isEqualTo(true);
    }

    // ── Test listeners (separate group so they don't interfere with app consumers) ──

    @KafkaListener(topics = "orders", groupId = "test-group")
    void listenOrders(ConsumerRecord<String, Event> record) {
        receivedOrder = record.value();
        orderLatch.countDown();
    }

    @KafkaListener(topics = "payments", groupId = "test-group")
    void listenPayments(ConsumerRecord<String, Event> record) {
        receivedPayment = record.value();
        paymentLatch.countDown();
    }

    @KafkaListener(topics = "inventory", groupId = "test-group")
    void listenInventory(ConsumerRecord<String, Event> record) {
        receivedInventory = record.value();
        inventoryLatch.countDown();
    }
}
