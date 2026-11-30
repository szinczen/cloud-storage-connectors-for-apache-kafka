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

package io.aiven.kafka.connect.common.source.input;

import java.io.UncheckedIOException;
import java.util.Optional;

import org.apache.kafka.connect.errors.ConnectException;
import org.apache.kafka.connect.runtime.errors.ToleranceType;

import org.slf4j.Logger;

/**
 * Thrown when a Parquet file cannot be downloaded, opened or read. The message names the file and the cause, so that
 * both are visible in the task status.
 */
public final class ParquetReadException extends ConnectException {

    private static final long serialVersionUID = 1L; // NOPMD FieldNamingConventions

    private ParquetReadException(final String message, final Throwable cause) {
        super(message, cause);
    }

    /**
     * Decides what to do with an error. With {@code errors.tolerance=none}, the default, the exception to throw is
     * returned, so that the task fails. With {@code errors.tolerance=all} the error is only logged and the rest of the
     * file is skipped.
     */
    static Optional<ParquetReadException> unlessTolerated(final Logger logger, final String fileName,
            final ToleranceType tolerance, final Exception error) {
        if (error instanceof ParquetReadException) {
            return Optional.of((ParquetReadException) error); // already reported while opening the file
        }
        final ParquetReadException failure = describe(fileName, error);
        if (ToleranceType.ALL.equals(tolerance)) {
            logger.error("{}. errors.tolerance is 'all', the rest of this file is skipped.", failure.getMessage(),
                    failure.getCause());
            return Optional.empty();
        }
        return Optional.of(failure);
    }

    private static ParquetReadException describe(final String fileName, final Exception error) {
        final Throwable cause = error instanceof UncheckedIOException ? error.getCause() : error;
        final StringBuilder message = new StringBuilder(160).append("Parquet read error: could not read '")
                .append(fileName)
                .append("': ")
                .append(summary(cause));
        Throwable root = cause;
        while (root.getCause() != null && !root.getCause().equals(root)) {
            root = root.getCause();
        }
        if (!root.equals(cause)) {
            message.append(" (root cause: ").append(summary(root)).append(')');
        }
        return new ParquetReadException(message.toString(), cause);
    }

    private static String summary(final Throwable error) {
        return error.getClass().getSimpleName() + ": " + error.getMessage();
    }
}
