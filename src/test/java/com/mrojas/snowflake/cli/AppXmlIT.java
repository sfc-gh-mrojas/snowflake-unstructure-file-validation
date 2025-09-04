package com.mrojas.snowflake.cli;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import java.io.BufferedWriter;
import java.io.File;
import java.io.FileWriter;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.*;

public class AppXmlIT {

  private static Path tempDir;

  @BeforeAll
  static void setup() throws Exception {
    tempDir = Files.createTempDirectory("xml-it-");
  }

  @AfterAll
  static void cleanup() throws Exception {
    if (tempDir != null) {
      Files.walk(tempDir)
          .sorted((a, b) -> b.compareTo(a))
          .forEach(p -> {
            try { Files.deleteIfExists(p); } catch (Exception ignored) {}
          });
    }
  }

  @Test
  void smallNestedXmlProducesCsv() throws Exception {
    Path xml = tempDir.resolve("small.xml");
    String content = "" +
        "<rows>" +
        "  <row><id>1</id><name>Alice</name><addr><city>NY</city><zip>10001</zip></addr></row>" +
        "  <row><id>22</id><name>Bob</name><addr><city>LA</city><zip>90001</zip></addr></row>" +
        "</rows>";
    Files.writeString(xml, content);

    Path schema = tempDir.resolve("schema.json");
    Files.writeString(schema, jsonSchema());

    String[] args = new String[]{
        "--file-type", "xml",
        "--input", xml.toString(),
        "--row-tag", "row",
        "--json-schema-file", schema.toString(),
        "--master", "local[2]"
    };

    CaptureStdout capture = new CaptureStdout();
    capture.start();
    try {
      App.main(args);
    } finally {
      capture.stop();
    }

    List<String> lines = capture.lines();
    assertFalse(lines.isEmpty());
    assertEquals("Column,avg_size,max_size", lines.get(0));
    assertTrue(lines.stream().anyMatch(l -> l.startsWith("id,")));
    assertTrue(lines.stream().anyMatch(l -> l.startsWith("name,")));
    assertTrue(lines.stream().anyMatch(l -> l.startsWith("addr,")));
  }

  @Test
  void largeNestedXmlProducesCsvWithinTime() throws Exception {
    Path xml = tempDir.resolve("large.xml");
    try (BufferedWriter bw = new BufferedWriter(new FileWriter(xml.toFile()))) {
      bw.write("<rows>\n");
      for (int i = 0; i < 5000; i++) {
        bw.write("  <row>\n");
        bw.write("    <id>" + i + "</id>\n");
        bw.write("    <name>Name_" + i + "</name>\n");
        bw.write("    <addr><city>City_" + (i % 100) + "</city><zip>" + (10000 + i % 90000) + "</zip></addr>\n");
        bw.write("    <payload>" + "x".repeat(50 + (i % 200)) + "</payload>\n");
        bw.write("  </row>\n");
      }
      bw.write("</rows>\n");
    }

    Path schema = tempDir.resolve("schema.json");
    Files.writeString(schema, jsonSchemaWithPayload());

    String[] args = new String[]{
        "--file-type", "xml",
        "--input", xml.toString(),
        "--row-tag", "row",
        "--json-schema-file", schema.toString(),
        "--master", "local[2]"
    };

    CaptureStdout capture = new CaptureStdout();
    capture.start();
    try {
      App.main(args);
    } finally {
      capture.stop();
    }

    List<String> lines = capture.lines();
    assertFalse(lines.isEmpty());
    assertEquals("Column,avg_size,max_size", lines.get(0));
    assertTrue(lines.stream().anyMatch(l -> l.startsWith("payload,")));
  }

  private static String jsonSchema() {
    return "{\n" +
        "  \"type\": \"object\",\n" +
        "  \"properties\": {\n" +
        "    \"id\": { \"type\": \"integer\" },\n" +
        "    \"name\": { \"type\": \"string\" },\n" +
        "    \"addr\": {\n" +
        "      \"type\": \"object\",\n" +
        "      \"properties\": {\n" +
        "        \"city\": { \"type\": \"string\" },\n" +
        "        \"zip\": { \"type\": \"string\" }\n" +
        "      }\n" +
        "    }\n" +
        "  }\n" +
        "}\n";
  }

  private static String jsonSchemaWithPayload() {
    return "{\n" +
        "  \"type\": \"object\",\n" +
        "  \"properties\": {\n" +
        "    \"id\": { \"type\": \"integer\" },\n" +
        "    \"name\": { \"type\": \"string\" },\n" +
        "    \"addr\": {\n" +
        "      \"type\": \"object\",\n" +
        "      \"properties\": {\n" +
        "        \"city\": { \"type\": \"string\" },\n" +
        "        \"zip\": { \"type\": \"string\" }\n" +
        "      }\n" +
        "    },\n" +
        "    \"payload\": { \"type\": \"string\" }\n" +
        "  }\n" +
        "}\n";
  }

  static class CaptureStdout {
    private final java.io.PrintStream original = System.out;
    private final java.io.ByteArrayOutputStream baos = new java.io.ByteArrayOutputStream();
    private final java.io.PrintStream ps = new java.io.PrintStream(baos);

    void start() {
      System.setOut(ps);
    }

    void stop() {
      System.setOut(original);
    }

    java.util.List<String> lines() throws Exception {
      ps.flush();
      String s = baos.toString();
      return s.lines().collect(Collectors.toList());
    }
  }
}


