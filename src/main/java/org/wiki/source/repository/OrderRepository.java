package org.wiki.source.repository;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.core.io.Resource;
import org.springframework.stereotype.Repository;
import org.wiki.source.model.Order;
import tools.jackson.databind.MappingIterator;
import tools.jackson.databind.json.JsonMapper;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.Spliterator;
import java.util.Spliterators;
import java.util.stream.Stream;
import java.util.stream.StreamSupport;

@Repository
public class OrderRepository {

    private final Resource file;
    private final JsonMapper jsonMapper;

    OrderRepository(@Value("${orders.file:classpath:data/orders.json}") Resource file, JsonMapper jsonMapper) {
        this.file = file;
        this.jsonMapper = jsonMapper;
    }

    /**
     * Lazy: parses one record at a time, never the whole file. The caller must close it.
     */
    public Stream<Order> read() {
        try {
            MappingIterator<Order> rows = jsonMapper.readerFor(Order.class).readValues(file.getInputStream());
            return StreamSupport
                    .stream(Spliterators.spliteratorUnknownSize(rows, Spliterator.ORDERED), false)
                    .onClose(rows::close);
        } catch (IOException ex) {
            throw new UncheckedIOException(ex);
        }
    }
}
