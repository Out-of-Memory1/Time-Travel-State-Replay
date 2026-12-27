package com.timetravel.replay.serialization;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import net.jqwik.api.Arbitraries;
import net.jqwik.api.Arbitrary;
import net.jqwik.api.ForAll;
import net.jqwik.api.Property;
import net.jqwik.api.Provide;

import java.math.BigDecimal;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * jqwik property tests verifying canonical serialization determinism and
 * round-trip fidelity for {@link CanonicalObjectMapper}.
 */
class CanonicalObjectMapperPropertyTest {

    private static final ObjectMapper MAPPER = CanonicalObjectMapper.get();

    @Property
    void mapKeyInsertionOrderDoesNotAffectCanonicalJson(@ForAll("stringMaps") Map<String, String> source)
            throws JsonProcessingException {
        List<Map.Entry<String, String>> entries = new ArrayList<>(source.entrySet());
        Map<String, String> forward = new LinkedHashMap<>();
        for (Map.Entry<String, String> entry : entries) {
            forward.put(entry.getKey(), entry.getValue());
        }

        Collections.reverse(entries);
        Map<String, String> reversed = new LinkedHashMap<>();
        for (Map.Entry<String, String> entry : entries) {
            reversed.put(entry.getKey(), entry.getValue());
        }

        assertEquals(MAPPER.writeValueAsString(forward), MAPPER.writeValueAsString(reversed));
    }

    @Property
    void roundTripIsLosslessAndDeterministic(
            @ForAll("safeStrings") String name,
            @ForAll("bigDecimals") BigDecimal amount,
            @ForAll("microInstants") Instant occurredAt,
            @ForAll("stringMaps") Map<String, String> attributes
    ) throws JsonProcessingException {
        CanonicalRecord original = new CanonicalRecord(name, amount, occurredAt, attributes);

        String firstJson = MAPPER.writeValueAsString(original);
        CanonicalRecord decoded = MAPPER.readValue(firstJson, CanonicalRecord.class);
        String secondJson = MAPPER.writeValueAsString(decoded);

        assertEquals(original, decoded);
        assertEquals(firstJson, secondJson);
    }

    @Provide
    Arbitrary<String> safeStrings() {
        return Arbitraries.strings().alpha().numeric().ofMaxLength(24);
    }

    @Provide
    Arbitrary<Map<String, String>> stringMaps() {
        return Arbitraries.maps(
                Arbitraries.strings().alpha().ofMinLength(1).ofMaxLength(12),
                safeStrings()
        ).ofMaxSize(10);
    }

    @Provide
    Arbitrary<BigDecimal> bigDecimals() {
        return Arbitraries.bigDecimals()
                .between(new BigDecimal("-1000000.0000"), new BigDecimal("1000000.0000"))
                .ofScale(4);
    }

    @Provide
    Arbitrary<Instant> microInstants() {
        long minEpochSecond = Instant.parse("2020-01-01T00:00:00Z").getEpochSecond();
        long maxEpochSecond = Instant.parse("2035-01-01T00:00:00Z").getEpochSecond();
        return Arbitraries.longs()
                .between(minEpochSecond, maxEpochSecond)
                .map(sec -> Instant.ofEpochSecond(sec).truncatedTo(ChronoUnit.MICROS));
    }

    record CanonicalRecord(
            String name,
            BigDecimal amount,
            Instant occurredAt,
            Map<String, String> attributes
    ) {
    }
}
