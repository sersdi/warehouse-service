package dev.ivanov.warehouse_service;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.common.serialization.Deserializer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.annotation.EnableKafka;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.support.serializer.ErrorHandlingDeserializer;
import org.springframework.kafka.support.serializer.JacksonJsonDeserializer;
import tools.jackson.databind.json.JsonMapper;

import java.util.HashMap;
import java.util.Map;

@EnableKafka        //Говорим спрингу что используются кафка лисенеры
@Configuration
public class KafkaConsumerConfig {

    @Bean
    public ConsumerFactory<String, Order> consumerFactory(JsonMapper jsonMapper) {
        Map<String, Object> properties = new HashMap<>();
        properties.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
        properties.put(ConsumerConfig.GROUP_ID_CONFIG, "warehouse-group");

        JacksonJsonDeserializer<Order> jacksonDeserializer =
                new JacksonJsonDeserializer<>(Order.class, jsonMapper)
                        .ignoreTypeHeaders();

        Deserializer<Order> delegate = (topic, data) -> {
            if (data == null || data.length == 0) {
                return null;
            }
            return jacksonDeserializer.deserialize(topic, data);
        };

        ErrorHandlingDeserializer<Order> valueDeserializer =
                new ErrorHandlingDeserializer<>(delegate);

        return new DefaultKafkaConsumerFactory<>(
                properties,
                new StringDeserializer(),
                valueDeserializer
        );
    }

    @Bean
    public ConcurrentKafkaListenerContainerFactory<String, Order> kafkaListenerContainerFactory(
            ConsumerFactory<String, Order> consumerFactory
    ) {
        var  containerFactory = new ConcurrentKafkaListenerContainerFactory<String, Order>();
        containerFactory.setConcurrency(3);
        containerFactory.setConsumerFactory(consumerFactory);
        return containerFactory;
    }


}
