package com.example.orders;

import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.*;

import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.web.server.ResponseStatusException;

class OrderServiceTest {
    private final JdbcTemplate jdbc = mock(JdbcTemplate.class);
    private final OrderService service = new OrderService(jdbc);

    @Test
    void cannotPayACancelledOrder() {
        when(jdbc.queryForList(anyString(), eq(1L)))
                .thenReturn(List.of(Map.of("status", "CANCELLED")));

        assertThrows(ResponseStatusException.class, () -> service.pay(1L));
    }
}