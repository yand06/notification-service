package com.laawe.purchasing.notification;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.core.io.ClassPathResource;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.web.servlet.MockMvc;

import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.SortedSet;
import java.util.TreeSet;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@SpringBootTest
@AutoConfigureMockMvc
@ActiveProfiles("test")
class OpenApiGoldenTest {

    private static final String GOLDEN_RESOURCE = "openapi/notification-service-openapi.json";
    private static final Path GOLDEN_FILE = Path.of("src/test/resources", GOLDEN_RESOURCE);
    private static final List<String> TEST_ONLY_PATH_PREFIXES = List.of("/api/v1/notification/protected");

    @Autowired
    private MockMvc mockMvc;

    private final ObjectMapper objectMapper = new ObjectMapper();

    @Test
    void openApiDocumentMatchesGoldenSnapshot() throws Exception {
        String body = mockMvc.perform(get("/v3/api-docs"))
                .andExpect(status().isOk())
                .andReturn().getResponse().getContentAsString(StandardCharsets.UTF_8);

        JsonNode live = stripTestOnlyPaths(objectMapper.readTree(body));
        JsonNode golden = updateGoldenIfRequested(live);

        assertEquals(
                golden.path("info").path("title").asText(),
                live.path("info").path("title").asText(),
                "OpenAPI info.title drifted from golden snapshot"
        );
        assertEquals(
                pathSet(golden),
                pathSet(live),
                "OpenAPI paths drifted from golden snapshot"
        );
    }

    private JsonNode stripTestOnlyPaths(JsonNode document) {
        JsonNode paths = document.path("paths");
        if (paths instanceof ObjectNode pathNodes) {
            SortedSet<String> names = new TreeSet<>();
            pathNodes.fieldNames().forEachRemaining(names::add);
            names.stream()
                    .filter(path -> TEST_ONLY_PATH_PREFIXES.stream().anyMatch(path::startsWith))
                    .toList()
                    .forEach(pathNodes::remove);
        }
        return document;
    }

    private JsonNode updateGoldenIfRequested(JsonNode live) throws Exception {
        if (Boolean.getBoolean("openapi.golden.update")
                || "true".equalsIgnoreCase(System.getenv("OPENAPI_GOLDEN_UPDATE"))) {
            Files.createDirectories(GOLDEN_FILE.getParent());
            Files.writeString(
                    GOLDEN_FILE,
                    objectMapper.writerWithDefaultPrettyPrinter().writeValueAsString(live) + System.lineSeparator(),
                    StandardCharsets.UTF_8
            );
            return live;
        }
        try (InputStream in = new ClassPathResource(GOLDEN_RESOURCE).getInputStream()) {
            return objectMapper.readTree(in);
        }
    }

    private SortedSet<String> pathSet(JsonNode document) {
        SortedSet<String> paths = new TreeSet<>();
        document.path("paths").fieldNames().forEachRemaining(paths::add);
        return paths;
    }
}
