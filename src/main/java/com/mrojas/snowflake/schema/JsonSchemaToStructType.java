package com.mrojas.snowflake.schema;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ArrayNode;
import org.apache.spark.sql.types.*;

import java.util.*;

public class JsonSchemaToStructType {

  public static StructType fromJsonSchema(JsonNode root) {
    // Many JSON Schemas declare a root object
    DataType dt = convertType(root);
    if (dt instanceof StructType) {
      return (StructType) dt;
    }
    // If root is not an object, wrap into a single-column struct named "value"
    return new StructType(new StructField[]{new StructField("value", dt, true, Metadata.empty())});
  }

  private static DataType convertType(JsonNode node) {
    // Handle cases where "type" is an array (e.g., ["null", "object"]) to infer nullability
    boolean nullable = allowsNull(node);
    String type = primaryType(node);

    if ("object".equals(type)) {
      return convertObject(node);
    } else if ("array".equals(type)) {
      JsonNode items = node.get("items");
      if (items == null || items.isNull()) {
        return new ArrayType(DataTypes.StringType, true);
      }
      DataType elementType = convertType(items);
      return new ArrayType(elementType, true);
    } else if ("string".equals(type)) {
      String format = text(node.get("format"));
      if ("date-time".equalsIgnoreCase(format)) return DataTypes.TimestampType;
      if ("date".equalsIgnoreCase(format)) return DataTypes.DateType;
      return DataTypes.StringType;
    } else if ("integer".equals(type)) {
      return DataTypes.LongType;
    } else if ("number".equals(type)) {
      return DataTypes.DoubleType;
    } else if ("boolean".equals(type)) {
      return DataTypes.BooleanType;
    }

    // Fallbacks: enums, unknown types -> string
    return DataTypes.StringType;
  }

  private static StructType convertObject(JsonNode node) {
    List<StructField> fields = new ArrayList<>();
    Set<String> required = new HashSet<>();
    JsonNode reqNode = node.get("required");
    if (reqNode != null && reqNode.isArray()) {
      for (JsonNode rn : reqNode) {
        required.add(rn.asText());
      }
    }

    JsonNode props = node.get("properties");
    if (props != null && props.isObject()) {
      Iterator<String> names = props.fieldNames();
      while (names.hasNext()) {
        String name = names.next();
        JsonNode child = props.get(name);
        DataType childType = convertType(child);
        boolean nullable = !required.contains(name) || allowsNull(child);
        fields.add(new StructField(name, childType, nullable, Metadata.empty()));
      }
    }
    return new StructType(fields.toArray(new StructField[0]));
  }

  private static boolean allowsNull(JsonNode node) {
    JsonNode typeNode = node.get("type");
    if (typeNode == null) return true; // No explicit type -> treat as nullable
    if (typeNode.isArray()) {
      ArrayNode arr = (ArrayNode) typeNode;
      for (JsonNode t : arr) {
        if ("null".equals(text(t))) return true;
      }
      return false;
    }
    return false; // single type -> does not explicitly allow null
  }

  private static String primaryType(JsonNode node) {
    JsonNode typeNode = node.get("type");
    if (typeNode == null) return "object"; // assume object by default
    if (typeNode.isArray()) {
      for (JsonNode t : typeNode) {
        String tv = text(t);
        if (!"null".equals(tv)) return tv;
      }
      return "object";
    }
    return text(typeNode);
  }

  private static String text(JsonNode node) {
    return node == null || node.isNull() ? null : node.asText();
  }
}


