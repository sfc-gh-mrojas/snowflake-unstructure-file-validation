package com.mrojas.snowflake.cli;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.mrojas.snowflake.schema.JsonSchemaToStructType;
import org.apache.commons.cli.*;
import org.apache.spark.sql.*;
import org.apache.spark.sql.types.*;

import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.*;
import java.util.stream.Collectors;

import static org.apache.spark.sql.functions.*;
import com.databricks.spark.xml.*;

public class App {

  public static void main(String[] args) {
    Options options = buildOptions();
    CommandLine cmd;
    try {
      cmd = new DefaultParser().parse(options, args);
    } catch (ParseException e) {
      new HelpFormatter().printHelp("unstructured-validator", options, true);
      System.err.println("Error parsing arguments: " + e.getMessage());
      System.exit(1);
      return;
    }

    String fileType = cmd.getOptionValue("file-type").toLowerCase(Locale.ROOT);
    String inputPath = cmd.getOptionValue("input");
    String master = cmd.getOptionValue("master", "local[*]");

    // Load JSON Schema string from file or inline
    String jsonSchemaStr;
    if (cmd.hasOption("json-schema-file")) {
      jsonSchemaStr = readFileToString(cmd.getOptionValue("json-schema-file"));
    } else if (cmd.hasOption("json-schema")) {
      jsonSchemaStr = cmd.getOptionValue("json-schema");
      // If the provided string points to an existing file, read from it
      if (new File(jsonSchemaStr).exists()) {
        jsonSchemaStr = readFileToString(jsonSchemaStr);
      }
    } else {
      System.err.println("One of --json-schema or --json-schema-file is required.");
      new HelpFormatter().printHelp("unstructured-validator", options, true);
      System.exit(1);
      return;
    }

    StructType sparkSchema;
    try {
      ObjectMapper mapper = new ObjectMapper();
      JsonNode root = mapper.readTree(jsonSchemaStr);
      sparkSchema = JsonSchemaToStructType.fromJsonSchema(root);
    } catch (Exception e) {
      System.err.println("Failed to parse JSON Schema: " + e.getMessage());
      e.printStackTrace();
      System.exit(2);
      return;
    }

    SparkSession spark = SparkSession.builder()
        .appName("UnstructuredValidator")
        .master(master)
        .getOrCreate();

    Dataset<Row> df;
    try {
      if (fileType.equals("xml")) {
        String rowTag = cmd.getOptionValue("row-tag");
        if (rowTag == null || rowTag.isEmpty()) {
          System.err.println("For XML, --row-tag is required to identify the repeating element.");
          System.exit(3);
          return;
        }
        DataFrameReader reader = spark.read().format("xml")
            .option("mode", "FAILFAST")
            .option("rowTag", rowTag)
            .schema(sparkSchema);
        if (cmd.hasOption("root-tag")) {
          reader = reader.option("rootTag", cmd.getOptionValue("root-tag"));
        }
        df = reader.load(inputPath);
      } else if (fileType.equals("json")) {
        df = spark.read()
            .format("json")
            .option("mode", "FAILFAST")
            .schema(sparkSchema)
            .load(inputPath);
      } else {
        System.err.println("Unsupported --file-type: " + fileType + ". Use 'xml' or 'json'.");
        System.exit(4);
        return;
      }
    } catch (Exception e) {
      System.err.println("Failed to read input with Spark: " + e.getMessage());
      e.printStackTrace();
      System.exit(5);
      return;
    }

    // Compute average and max size (character length) of each top-level column
    List<Column> aggregations = buildAggregations(df.schema());
    Row metricsRow;
    if (aggregations.isEmpty()) {
      metricsRow = spark.createDataFrame(Collections.singletonList(RowFactory.create()), new StructType()).first();
    } else {
      Column firstAgg = aggregations.get(0);
      Column[] restAggs = aggregations.subList(1, aggregations.size()).toArray(new Column[0]);
      metricsRow = df.agg(firstAgg, restAggs).collectAsList().get(0);
    }

    List<String> fieldNames = Arrays.stream(df.schema().fields())
        .map(StructField::name)
        .collect(Collectors.toList());

    System.out.println("Column,avg_size,max_size");
    final long SNOWFLAKE_128_MB = 128L * 1024 * 1024;
    boolean allWithinSnowflakeLimit = true;
    for (String name : fieldNames) {
      String avgKey = "avg_" + name;
      String maxKey = "max_" + name;
      Object avgVal = metricsRow.getAs(avgKey);
      Object maxVal = metricsRow.getAs(maxKey);
      long avgNum = valueToNumber(avgVal);
      long maxNum = valueToNumber(maxVal);
      System.out.println(name + "," + avgNum + "," + maxNum);
      if (maxNum >= SNOWFLAKE_128_MB) {
        allWithinSnowflakeLimit = false;
      }
    }
    if (allWithinSnowflakeLimit) {
      System.out.println("all columns are compatible with snowflake size limits");
    }

    spark.stop();
  }

  private static Options buildOptions() {
    Options options = new Options();
    options.addOption(Option.builder()
        .longOpt("file-type")
        .hasArg(true)
        .required(true)
        .desc("Input file type: xml or json")
        .build());
    options.addOption(Option.builder()
        .longOpt("input")
        .hasArg(true)
        .required(true)
        .desc("Input path (file or directory)")
        .build());
    options.addOption(Option.builder()
        .longOpt("row-tag")
        .hasArg(true)
        .required(false)
        .desc("For XML: element name that repeats (rowTag)")
        .build());
    options.addOption(Option.builder()
        .longOpt("root-tag")
        .hasArg(true)
        .required(false)
        .desc("For XML: rootTag (rarely needed for reading)")
        .build());
    options.addOption(Option.builder()
        .longOpt("json-schema")
        .hasArg(true)
        .required(false)
        .desc("JSON Schema as a string (or path to a file)")
        .build());
    options.addOption(Option.builder()
        .longOpt("json-schema-file")
        .hasArg(true)
        .required(false)
        .desc("Path to a JSON Schema file")
        .build());
    options.addOption(Option.builder()
        .longOpt("master")
        .hasArg(true)
        .required(false)
        .desc("Spark master (default: local[*])")
        .build());
    return options;
  }

  private static String readFileToString(String path) {
    try {
      return Files.readString(Path.of(path));
    } catch (IOException e) {
      throw new RuntimeException("Failed to read schema file: " + path, e);
    }
  }

  private static List<Column> buildAggregations(StructType schema) {
    List<Column> aggs = new ArrayList<>();
    for (StructField field : schema.fields()) {
      String name = field.name();
      Column c = columnForLength(field);
      aggs.add(avg(c).alias("avg_" + name));
      aggs.add(max(c).alias("max_" + name));
    }
    return aggs;
  }

  private static Column columnForLength(StructField field) {
    String name = field.name();
    DataType dt = field.dataType();
    Column base;
    if (dt instanceof StructType || dt instanceof ArrayType || dt instanceof MapType) {
      base = to_json(col(name));
    } else if (dt instanceof BinaryType) {
      base = length(col(name)); // counts bytes
      return base;
    } else {
      base = col(name).cast("string");
    }
    return length(base);
  }

  private static long valueToNumber(Object v) {
    if (v == null) return 0L;
    if (v instanceof Number) return ((Number) v).longValue();
    try {
      return Long.parseLong(v.toString());
    } catch (Exception e) {
      return 0L;
    }
  }
}


