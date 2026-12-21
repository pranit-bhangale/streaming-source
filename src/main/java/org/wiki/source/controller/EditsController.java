package org.wiki.source.controller;

import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ResponseStatusException;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;
import org.wiki.source.client.WikipediaClient;
import org.wiki.source.logging.StreamLog;
import org.wiki.source.stream.SseStreamer;

import java.util.Set;

@RestController
class EditsController {

    private static final Set<String> WIKIS = Set.of(
            "enwiki", "dewiki", "frwiki", "eswiki",
            "jawiki", "wikidatawiki", "commonswiki"
    );

    private final SseStreamer sse;
    private final WikipediaClient wikipedia;

    EditsController(SseStreamer sse, WikipediaClient wikipedia) {
        this.sse = sse;
        this.wikipedia = wikipedia;
    }

    @StreamLog("edits")
    @GetMapping("/edits")
    ResponseEntity<SseEmitter> edits(@RequestParam(defaultValue = "enwiki") String wiki) {
        if (!WIKIS.contains(wiki)) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "Unknown wiki");
        }
        return sse.stream(
                () -> wikipedia.edits(wiki),
                edit -> SseEmitter.event().name("wiki-edit").data(edit, MediaType.APPLICATION_JSON));
    }
}