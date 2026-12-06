package org.apache.kafka.connect.converters.payloadcrypto.examples.streams;

import org.apache.kafka.connect.converters.payloadcrypto.examples.avro.Payment;
import org.apache.kafka.connect.converters.payloadcrypto.examples.avro.ProcessedPayment;
import org.junit.jupiter.api.Test;

import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;

import static org.assertj.core.api.Assertions.assertThat;

class PaymentProcessorTest {

    private final PaymentProcessor processor =
            new PaymentProcessor(Clock.fixed(Instant.ofEpochMilli(1234), ZoneOffset.UTC));

    private static Payment payment(long cents) {
        return Payment.newBuilder().setId("p1").setIban("CH93 0076 2011 6238 5295 7").setHolder("Max")
                .setAmountCents(cents).setCurrency("CHF").build();
    }

    @Test
    void smallPaymentIsApprovedWithFeeAndMaskedIban() {
        ProcessedPayment r = processor.process(payment(2_000));
        assertThat(r.getStatus()).isEqualTo("APPROVED");
        assertThat(r.getFeeCents()).isEqualTo(20);
        assertThat(r.getIbanLast4()).isEqualTo("2957");
        assertThat(r.getProcessedAt()).isEqualTo(1234);
    }

    @Test
    void largePaymentGoesToReview() {
        assertThat(processor.process(payment(5_001)).getStatus()).isEqualTo("REVIEW");
    }
}
