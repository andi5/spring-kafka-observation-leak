package com.github.andi5.repro.kafka.filter;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.listener.adapter.RecordFilterStrategy;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;

@SpringBootApplication
public class KafkaFilterApplication {

    static void main(String[] args) {
        SpringApplication.run(KafkaFilterApplication.class, args);
    }
}

@Component
class ListenTopic {

    @KafkaListener(id = "your-listener-id", idIsGroup = false, topics = "your-topic-name", filter = "recordFilter")
    void listen(ConsumerRecord<String, String> record, Acknowledgment acknowledgment) {

        System.out.println("Received message: " + record.value());

        acknowledgment.acknowledge();
    }
}

@Component
class RecordFilter implements RecordFilterStrategy<String, String> {
    public static final String FILTERED_MESSAGE = "discard";

    @Override
    public boolean filter(ConsumerRecord<String, String> consumerRecord) {
        return FILTERED_MESSAGE.equals(consumerRecord.value());
    }
}
