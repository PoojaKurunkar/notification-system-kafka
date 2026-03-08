package com.mobicule;

import java.time.Duration;
import static java.util.concurrent.TimeUnit.SECONDS;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.containers.KafkaContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;

import com.mobicule.dto.Customer;
import com.mobicule.service.KafkaMsgPublisher;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import java.util.concurrent.atomic.AtomicReference;

@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@Testcontainers
class NotificationSystemSpringApplicationTests {

    @Container
    static KafkaContainer kafka = new KafkaContainer(
        DockerImageName.parse("confluentinc/cp-kafka:7.6.1")
    );

    @Autowired
    private KafkaMsgPublisher publisher;

    // Holds the received customer for assertion
    private final AtomicReference<Customer> receivedCustomer = new AtomicReference<>();

    @DynamicPropertySource
    public static void initKafkaProperty(DynamicPropertyRegistry registry) {
        registry.add("spring.kafka.bootstrap-servers", kafka::getBootstrapServers);
		System.out.println("11111111111111111");
}

    @Test
    void contextLoads() {
        // Just verifies Spring context starts correctly with Kafka container
    }

    @Test
    public void testSendObjectToTopic() {
        Customer customer = new Customer(2, "test-user", "test-email", "444445");
		System.out.println("222222222222");

        publisher.sendObjectToTopic(customer);
		System.out.println("3333333333333");

        // Wait until the listener receives the message, then assert
        await()
            .pollInterval(Duration.ofSeconds(3))
            .atMost(10, SECONDS)
            .untilAsserted(() -> {
                Customer received = receivedCustomer.get();
        		System.out.println("received" + received.getId());

        		
        		assertThat(received).isNotNull();
                assertThat(received.getName()).isEqualTo("test-user");
                assertThat(received.getEmail()).isEqualTo("test-email");
            });
    }

    // Inline listener to capture published messages during test
    @KafkaListener(topics = "mar07_1", groupId = "java-techie-group-new")
    public void listen(Customer customer) {
        receivedCustomer.set(customer);
    }
}