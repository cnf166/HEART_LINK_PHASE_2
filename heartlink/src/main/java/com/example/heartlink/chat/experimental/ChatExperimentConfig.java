package com.example.heartlink.chat.experimental;

import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Configuration;

@Configuration(proxyBeanMethods = false)
@EnableConfigurationProperties(ChatExperimentProperties.class)
public class ChatExperimentConfig {
}
