# System Architecture & Engineering Standards

- **Bronze (`bronze_*`):** Ingests source CSV/Excel files 1:1 with zero value mutations. Uses Delta Column Mapping (`delta.columnMapping.mode = "name"`) for headers with spaces/parentheses and `pandas.read_excel(..., dtype=str)` for `.xlsx` files.
- **Silver (`silver_*`):** Reads strictly from Bronze Delta tables. Standardizes headers to lowercase `snake_case`, parses Indian comma-formatted numbers, converts `NA`/`N/A`/`-` to `NULL`, deduplicates, and validates PK/FK integrity.
- **Gold (`gold_*`):** Produces denormalized analytical Delta tables for BI dashboards and KPI queries.
