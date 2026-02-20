package com.github.andi5.repro.kafka.filter;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertEquals;

import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.search.MeterNotFoundException;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.KafkaContainer;

@SpringBootTest
@Testcontainers
class KafkaFilterApplicationTests {

    @Container
    static final KafkaContainer kafka = new KafkaContainer("apache/kafka:4.1.1");

    @DynamicPropertySource
    static void overrideProperties(DynamicPropertyRegistry registry) {
        registry.add("spring.kafka.bootstrap-servers", kafka::getBootstrapServers);
    }

    @Autowired
    KafkaTemplate<String, String> kafkaTemplate;

    @Autowired
    MeterRegistry meterRegistry;

    @ParameterizedTest
    @ValueSource(strings = {"invoke", "discard"})
    void testMetrics(String data) throws InterruptedException {

        var countBefore = getCount();
        var activeTasksBefore = getActiveTasks();

        kafkaTemplate.send("your-topic-name", "key", data);

        Thread.sleep(2000);

        var count = getCount() - countBefore;
        var activeTasks = getActiveTasks() - activeTasksBefore;

        assertAll(
                () -> assertEquals(1, count, "listener timer count"),
                () -> assertEquals(0, activeTasks, "active listener tasks"));
    }

    private long getCount() {
        try {
            return meterRegistry.get("spring.kafka.listener")
                    .timer()
                    .count();
        } catch (MeterNotFoundException e) {
            return 0;
        }
    }

    private int getActiveTasks() {
        try {
            return meterRegistry.get("spring.kafka.listener.active")
                    .longTaskTimer()
                    .activeTasks();
        } catch (MeterNotFoundException e) {
            return 0;
        }
    }

}
