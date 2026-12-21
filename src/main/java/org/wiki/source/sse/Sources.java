package org.wiki.source.sse;

import io.spring.streamsource.AbstractSource;
import io.spring.streamsource.Source;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.util.Iterator;
import java.util.stream.Stream;

/**
 * Adapters. For anything else, extend AbstractSource: return null at end, release in handleClose.
 */
public final class Sources {

    private Sources() {
    }

    /**
     * Lists, JDBC/JPA streams, Files.lines, ... Closes the Stream when done.
     */
    public static <T> Source<T> of(Stream<T> stream) {
        Iterator<T> it = stream.iterator();
        return new AbstractSource<T>() {

            @Override
            protected T receiveItem() {
                return it.hasNext() ? it.next() : null;
            }

            @Override
            protected void handleClose(Throwable failure) {
                stream.close();
            }
        };
    }

    /**
     * Line-based upstreams (HTTP response body, LLM API, process output).
     */
    public static Source<String> lines(InputStream in) {
        var reader = new BufferedReader(new InputStreamReader(in, StandardCharsets.UTF_8));
        return of(reader.lines().onClose(() -> {
            try {
                reader.close();
            } catch (IOException ex) {
                throw new UncheckedIOException(ex);
            }
        }));
    }
}
