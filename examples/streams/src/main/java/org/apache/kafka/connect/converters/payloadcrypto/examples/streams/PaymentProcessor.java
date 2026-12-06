package org.apache.kafka.connect.converters.payloadcrypto.examples.streams;

import org.apache.kafka.connect.converters.payloadcrypto.examples.avro.Payment;
import org.apache.kafka.connect.converters.payloadcrypto.examples.avro.ProcessedPayment;

import java.time.Clock;

/** The business step: adds a 1% fee and a status, and reduces the IBAN to its last four characters. */
public final class PaymentProcessor {

    static final long REVIEW_THRESHOLD_CENTS = 5_000;

    private final Clock clock;

    public PaymentProcessor(Clock clock) {
        this.clock = clock;
    }

    public ProcessedPayment process(Payment p) {
        String iban = p.getIban().replace(" ", "");
        return ProcessedPayment.newBuilder()
                .setId(p.getId())
                .setHolder(p.getHolder())
                .setIbanLast4(iban.substring(Math.max(0, iban.length() - 4)))
                .setAmountCents(p.getAmountCents())
                .setCurrency(p.getCurrency())
                .setFeeCents(p.getAmountCents() / 100)
                .setStatus(p.getAmountCents() > REVIEW_THRESHOLD_CENTS ? "REVIEW" : "APPROVED")
                .setProcessedAt(clock.millis())
                .build();
    }
}
