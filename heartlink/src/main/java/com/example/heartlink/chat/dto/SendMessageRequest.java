package com.example.heartlink.chat.dto;

import com.fasterxml.jackson.annotation.JsonProperty;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Size;
import java.util.UUID;

public record SendMessageRequest(@NotBlank @Size(max = 2000) String content,
                                 @NotNull @JsonProperty("idempotency_key") UUID idempotencyKey) {}
