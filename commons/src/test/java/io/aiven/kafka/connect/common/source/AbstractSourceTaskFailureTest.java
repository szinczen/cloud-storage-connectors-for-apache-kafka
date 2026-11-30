/*
 * Copyright 2026 Aiven Oy
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package io.aiven.kafka.connect.common.source;

import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.io.IOException;
import java.time.Duration;
import java.util.Iterator;
import java.util.Map;
import java.util.NoSuchElementException;

import org.apache.kafka.connect.errors.ConnectException;
import org.apache.kafka.connect.source.SourceRecord;

import io.aiven.kafka.connect.common.config.SourceCommonConfig;

import org.junit.jupiter.api.Test;
import org.slf4j.LoggerFactory;

class AbstractSourceTaskFailureTest {

    @Test
    @SuppressWarnings("PMD.JUnitTestsShouldIncludeAssert") // asserted inside await()
    void pollReportsWhyThePollingThreadDied() {
        final ConnectException failure = new ConnectException("Parquet read error: could not read 'a.parquet': broken",
                new IOException("broken"));
        final AbstractSourceTask task = new AbstractSourceTask(LoggerFactory.getLogger(getClass())) {
            @Override
            protected Iterator<SourceRecord> getIterator(final BackoffConfig config) {
                return new Iterator<>() {
                    @Override
                    public boolean hasNext() {
                        throw failure;
                    }

                    @Override
                    public SourceRecord next() {
                        throw new NoSuchElementException();
                    }
                };
            }

            @Override
            protected SourceCommonConfig configure(final Map<String, String> props) {
                final SourceCommonConfig config = mock(SourceCommonConfig.class);
                when(config.getMaxPollRecords()).thenReturn(10);
                return config;
            }

            @Override
            protected void closeResources() {
                // nothing to close
            }

            @Override
            public String version() {
                return "test";
            }
        };
        task.start(Map.of());
        try {
            await().atMost(Duration.ofSeconds(20))
                    .untilAsserted(() -> assertThatThrownBy(task::poll).isInstanceOf(ConnectException.class)
                            .hasMessageContaining("has died: Parquet read error: could not read 'a.parquet': broken")
                            .hasCause(failure));
        } finally {
            task.stop();
        }
    }
}
