# Unstructured Validator (XML/JSON) with Spark

Command-line tool to read XML or JSON using a JSON Schema and compute average and maximum character length per column. Built on Apache Spark and spark-xml.

## Build

Requires Java 11+ and Maven.

```bash
mvn -q -DskipTests package
```

This produces:
- Thin JAR: `target/unstructured-validator-0.1.0-SNAPSHOT.jar`
- Fat JAR: `target/unstructured-validator-0.1.0-SNAPSHOT-all.jar` (includes Spark and deps)

## Run

You can run either from VS Code using the provided launch configs, or from the terminal.

### Run from VS Code

- Select `TestXML` to run with the sample XML:
  - Args: `--file-type xml --input books.xml --row-tag book --json-schema-file schema.json --master local[*]`
  - Optional: add `--root-tag <RootElement>` if your XML has a wrapping root (e.g., `catalog`).

- Select `TestJSON` to run with the sample JSON:
  - Args: `--file-type json --input books.json --json-schema-file schema.json --master local[*]`
  - The sample `books.json` is newline-delimited (one JSON object per line).

### Run locally with java -jar (recommended)

XML input:
```bash
java -Xmx2g -jar target/unstructured-validator-0.1.0-SNAPSHOT-all.jar \
  --file-type xml \
  --input books.xml \
  --row-tag book \
  --json-schema-file schema.json \
  --root-tag catalog   # optional; omit if not applicable
```

JSON input (newline-delimited JSON recommended):
```bash
java -Xmx2g -jar target/unstructured-validator-0.1.0-SNAPSHOT-all.jar \
  --file-type json \
  --input books.json \
  --json-schema-file schema.json
```

### Run from terminal (spark-submit)

XML input:
```bash
spark-submit \
  --class com.mrojas.snowflake.cli.App \
  --master "local[*]" \
  target/unstructured-validator-0.1.0-SNAPSHOT.jar \
  --file-type xml \
  --input books.xml \
  --row-tag book \
  --json-schema-file schema.json \
  --root-tag catalog   
```

JSON input (newline-delimited JSON recommended):
```bash
spark-submit \
  --class com.mrojas.snowflake.cli.App \
  --master local[*] \
  target/unstructured-validator-0.1.0-SNAPSHOT.jar \
  --file-type json \
  --input books.json \
  --json-schema-file schema.json
```

You can also pass the schema inline with `--json-schema '{...}'`.

## Output

CSV to stdout with columns: `Column,avg_size,max_size`

Example:

```
Column,avg_size,max_size
id,12,64
name,18,120
payload,240,4096
```

If every column's `max_size` is under 128MB, the tool also prints:

```
all columns are compatible with snowflake size limits
```

## Notes
- `--row-tag` is required for XML to identify the repeating element.
- `--root-tag` is optional; only set it when your XML has a wrapping root you want the reader to use.
- JSON input should be newline-delimited (one JSON object per line) for best compatibility.
- JSON Schema support is pragmatic: objects, arrays, strings (with `date`/`date-time` formats), numbers, integers, booleans, required fields. Complex constructs like `$ref`, `oneOf`, etc., are not implemented.


