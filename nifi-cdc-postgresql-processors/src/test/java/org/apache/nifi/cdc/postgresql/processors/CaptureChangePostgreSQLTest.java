package org.apache.nifi.cdc.postgresql.processors;

import org.apache.nifi.util.TestRunner;
import org.apache.nifi.util.TestRunners;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

class CaptureChangePostgreSQLTest {
    private TestRunner testRunner;

    @BeforeEach
    void setUp() {
        testRunner = TestRunners.newTestRunner(CaptureChangePostgreSQL.class);
    }

    @Test
    void testProcessorRegistration() {
        assertNotNull(testRunner.getProcessor());
    }

    @Test
    void testRelationships() {
        assertEquals(1, testRunner.getProcessor().getRelationships().size());
    }
}
