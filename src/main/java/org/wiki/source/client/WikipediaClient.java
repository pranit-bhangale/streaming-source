package org.wiki.source.client;

import io.spring.streamsource.AbstractSource;
import io.spring.streamsource.Source;
import org.springframework.http.MediaType;
import org.springframework.http.client.JdkClientHttpRequestFactory;
import org.springframework.stereotype.Component;
import org.springframework.web.client.RestClient;
import org.wiki.source.model.Edit;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.net.http.HttpClient;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Objects;

@Component
public class WikipediaClient {

    private final RestClient client;
    private final JsonMapper jsonMapper;

    WikipediaClient(RestClient.Builder builder, JsonMapper jsonMapper) {
        var http = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(10)).build();
        this.client = builder
                // JDK client: a blocked read responds to interrupt. No read timeout on a live stream.
                .requestFactory(new JdkClientHttpRequestFactory(http))
                .baseUrl("https://stream.wikimedia.org/v2/stream")
                .defaultHeader("User-Agent", "stream-source-live-edits-demo/0.1")
                .build();
        this.jsonMapper = jsonMapper;
    }

    /**
     * Runs on the engine's producer thread, so no SourceTask or extra queue is needed.
     */
    public Source<Edit> edits(String wiki) {
        InputStream body = client.get()
                .uri("/recentchange")
                .accept(MediaType.APPLICATION_JSON) // one JSON object per line
                .retrieve()
                .body(InputStream.class);
        Objects.requireNonNull(body, "Wikipedia sent an empty response");
        var reader = new BufferedReader(new InputStreamReader(body, StandardCharsets.UTF_8));

        return new AbstractSource<Edit>() {
            @Override
            protected Edit receiveItem() throws IOException {
                String line;
                while ((line = reader.readLine()) != null) {
                    if (line.isBlank()) continue;
                    JsonNode node = jsonMapper.readTree(line);
                    String type = node.path("type").asString("");
                    if (wiki.equals(node.path("wiki").asString(""))
                            && (type.equals("edit") || type.equals("new"))
                            && !"canary".equals(node.path("meta").path("domain").asString(""))) {
                        return Edit.from(node);
                    }
                }
                return null; // upstream closed
            }

            @Override
            protected void handleClose(Throwable failure) throws IOException {
                reader.close(); // closes the stream only; never drains the endless response
            }
        };
    }
}