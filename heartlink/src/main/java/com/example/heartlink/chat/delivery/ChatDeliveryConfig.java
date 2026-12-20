package com.example.heartlink.chat.delivery;

import com.example.heartlink.chat.experimental.ChatExperimentProperties;
import jakarta.annotation.PostConstruct;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Configuration;

@Configuration
@EnableConfigurationProperties(ChatDeliveryProperties.class)
public class ChatDeliveryConfig {

    private final ChatDeliveryProperties deliveryProperties;
    private final ChatExperimentProperties experimentProperties;

    public ChatDeliveryConfig(ChatDeliveryProperties deliveryProperties,
                              ChatExperimentProperties experimentProperties) {
        this.deliveryProperties = deliveryProperties;
        this.experimentProperties = experimentProperties;
    }

    @PostConstruct
    void verifyNoConflictingSseMode() {
        validateNoConflictingSseConfiguration(deliveryProperties, experimentProperties);
    }

    static void validateNoConflictingSseConfiguration(ChatDeliveryProperties deliveryProperties,
                                                      ChatExperimentProperties experimentProperties) {
        if (deliveryProperties.sseEnabled()
                && experimentProperties != null
                && experimentProperties.mode() == ChatExperimentProperties.Mode.SSE) {
            throw new IllegalStateException(
                    "Conflicting SSE configuration: app.chat-delivery.sse-enabled=true cannot be combined "
                            + "with app.chat-experiment.mode=sse (would cause duplicate hint publication)");
        }
    }
}
