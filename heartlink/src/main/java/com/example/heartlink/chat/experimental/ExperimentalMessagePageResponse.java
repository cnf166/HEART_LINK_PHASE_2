package com.example.heartlink.chat.experimental;

import com.example.heartlink.chat.dto.MessageResponse;
import com.fasterxml.jackson.annotation.JsonProperty;

import java.util.List;

/** Experimental message page supporting both backward (`before`) and forward (`after`) cursors. */
public record ExperimentalMessagePageResponse(
        List<MessageResponse> items,
        @JsonProperty("next_before") Long nextBefore,
        @JsonProperty("next_after") Long nextAfter) {
}
