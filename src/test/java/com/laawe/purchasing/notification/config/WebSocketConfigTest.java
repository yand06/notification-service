package com.laawe.purchasing.notification.config;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class WebSocketConfigTest {

    @Test
    void originPatternsAreTrimmedAndBlankEntriesDropped() {
        assertThat(WebSocketConfig.parseOriginPatterns(" http://localhost:3000 , ,http://127.0.0.1:3000 ", false))
                .containsExactly("http://localhost:3000", "http://127.0.0.1:3000");
    }

    @Test
    void emptyOriginConfigurationYieldsNoPatterns() {
        assertThat(WebSocketConfig.parseOriginPatterns(null, false)).isEmpty();
        assertThat(WebSocketConfig.parseOriginPatterns(" , ", false)).isEmpty();
    }

    @Test
    void bareWildcardOriginIsRejectedWithoutDevSetting() {
        assertThatThrownBy(() -> WebSocketConfig.parseOriginPatterns("http://localhost:3000,*", false))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("allow-any-origin");
    }

    @Test
    void bareWildcardOriginIsAcceptedWithDevSetting() {
        assertThat(WebSocketConfig.parseOriginPatterns(" * ", true)).containsExactly("*");
    }
}
