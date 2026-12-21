package org.wiki.source.model;

import tools.jackson.databind.JsonNode;

public record Edit(String title, String user, String type, boolean bot, String url, int sizeChange) {

    public static Edit from(JsonNode node) {
        JsonNode length = node.path("length");
        return new Edit(
                node.path("title").asString(""),
                node.path("user").asString(""),
                node.path("type").asString(""),
                node.path("bot").asBoolean(false),
                node.path("title_url").asString(node.path("notify_url").asString("")),
                length.path("new").asInt(0) - length.path("old").asInt(0));
    }
}