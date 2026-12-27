package com.example.orders;

import jakarta.validation.Valid;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Positive;
import java.math.BigDecimal;
import java.util.Map;
import org.springframework.web.bind.annotation.*;

@RestController
@RequestMapping("/orders")
public class OrderController {
    public record NewOrder(@NotNull Long customerId, @NotNull @Positive BigDecimal amount) {}

    private final OrderService service;

    public OrderController(OrderService service) {
        this.service = service;
    }

    @PostMapping
    public Map<String, Object> create(@RequestHeader("Idempotency-Key") String key,
                                      @Valid @RequestBody NewOrder order) {
        return service.create(key, order.customerId(), order.amount());
    }

    @PostMapping("/{id}/pay")
    public Map<String, Object> pay(@PathVariable long id) {
        return service.pay(id);
    }

    @PostMapping("/{id}/cancel")
    public Map<String, Object> cancel(@PathVariable long id) {
        return service.cancel(id);
    }
}
