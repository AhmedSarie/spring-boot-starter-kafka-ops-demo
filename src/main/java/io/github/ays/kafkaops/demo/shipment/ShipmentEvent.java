package io.github.ays.kafkaops.demo.shipment;

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

@Data
@NoArgsConstructor
@AllArgsConstructor
public class ShipmentEvent {

    private String shipmentId;
    private String orderId;
    private String carrier;
    private String trackingNumber;
    private String status;
    private String shippedAt;
}
