package io.github.ays.kafkaops.demo.shipment;

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

@Data
@NoArgsConstructor
@AllArgsConstructor
public class ShipmentKey {

    private String shipmentId;
    private String warehouse;
}
