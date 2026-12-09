package io.jlsm.internal.model;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class RecordLimitsTest {

    @Test
    @DisplayName("Validates non-empty keys and combined 4063-byte limits for key/value and range bounds")
    void testRecordLimitsValidation() {
        assertThat(RecordLimits.MAX_KEY_VALUE_TOTAL_BYTES).isEqualTo(4063);

        assertThatCode(() -> RecordLimits.validateNonEmptyKey(new byte[]{1}, "key"))
                .doesNotThrowAnyException();
        assertThatThrownBy(() -> RecordLimits.validateNonEmptyKey(null, "key"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("null");
        assertThatThrownBy(() -> RecordLimits.validateNonEmptyKey(new byte[0], "key"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("empty");

        assertThatCode(() -> RecordLimits.validateKeyValueLength(2000, 2063))
                .doesNotThrowAnyException();
        assertThatThrownBy(() -> RecordLimits.validateKeyValueLength(2000, 2064))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("key and value");
        assertThatThrownBy(() -> RecordLimits.validateKeyValueLength(-1, 10))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> RecordLimits.validateKeyValueLength(10, -1))
                .isInstanceOf(IllegalArgumentException.class);

        assertThatCode(() -> RecordLimits.validateRangeBoundsLength(2000, 2063))
                .doesNotThrowAnyException();
        assertThatThrownBy(() -> RecordLimits.validateRangeBoundsLength(2000, 2064))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("range bounds");
        assertThatThrownBy(() -> RecordLimits.validateRangeBoundsLength(-1, 10))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> RecordLimits.validateRangeBoundsLength(10, -1))
                .isInstanceOf(IllegalArgumentException.class);
    }
}
