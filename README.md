# Database Query Performance Benchmark — MongoDB vs Neo4j vs MariaDB/MySQL

A Python benchmarking tool that loads the same company dataset into a **document**, a **graph** and a **relational** database, then measures how query run time changes with data volume and query complexity.

![Python](https://img.shields.io/badge/Python-3776AB?logo=python&logoColor=white)
![MongoDB](https://img.shields.io/badge/MongoDB-47A248?logo=mongodb&logoColor=white)
![Neo4j](https://img.shields.io/badge/Neo4j-4581C3?logo=neo4j&logoColor=white)
![MariaDB](https://img.shields.io/badge/MariaDB%2FMySQL-003545?logo=mariadb&logoColor=white)

---

## Objective

Choosing a database depends on how the data is queried. This project compares **MongoDB (NoSQL document)**, **Neo4j (graph)** and **MariaDB/MySQL (relational SQL)** on identical data and identical questions, to show where each model is faster as load and join complexity grow.

## Data model

Company-registry records (`siren` company ID, name, address, town, country, registration date, contact person, APE activity code, legal status), exported at **4 load levels: 250, 500, 750 and 1,000 records**.

| Database | Modelling |
|---|---|
| MongoDB | 4 collections: `company`, `person`, `code_ape`, `legal_status`, linked by `siren` |
| Neo4j | Nodes `company`, `person`, `apes`, `status` with relationships to `company`; uniqueness constraints; bulk import with `LOAD CSV` + `PERIODIC COMMIT` |
| MariaDB/MySQL | 4 normalised tables with primary and foreign keys |

## Benchmark queries (increasing complexity)

1. **Full scan** – return all persons
2. **Filter** – companies located in Italy
3. **One-hop join** – companies with legal status "Accounting" (name, ID, postal code)
4. **Two-hop join + range filter** – people and company addresses for APE codes between 70000 and 79999

Each query runs **31 times per load level**. Timings come from each engine's own profiler:

- MongoDB: `explain()` → `executionStats.executionTimeMillis`
- Neo4j: `result_available_after`
- MariaDB: `SET profiling = 1` / `SHOW PROFILES`

After each run the data is dropped and re-imported at the next load level, so every test starts from the same state.

## How to run

```bash
pip install pandas pymongo neo4j mysql-connector-python
```

1. Start MongoDB (`localhost:27017`), Neo4j (`neo4j://localhost:7687`) and MariaDB/MySQL (`localhost:3306`).
2. Put `ExportCSV250.csv` … `ExportCSV1000.csv` in `data/` (and in Neo4j's `import/` folder for `LOAD CSV`).
3. Update the database credentials in the script, then run:

```bash
python project_of_database.py
```

The script prints the timing matrices for every database, query and load level. The MariaDB/MySQL benchmark and the CSV export are in the script inside comment blocks; uncomment them to include them in a run.

## Tech stack

Python · MongoDB (PyMongo) · Neo4j (Cypher, Python driver) · MariaDB/MySQL (SQL, mysql-connector) · pandas

## Skills demonstrated

`Database design (document, graph, relational)` · `NoSQL & SQL query writing` · `Cypher` · `Query profiling` · `Performance benchmarking` · `Data loading / ETL` · `Python automation`

## Next steps

- Add indexes on `siren`/`code_ape` and compare indexed vs non-indexed performance.
- Use parameterised SQL queries and environment variables for credentials.
- Plot the results (run time vs load) and scale to larger datasets.

## Author

**Bhavesh Baviskar** · [GitHub](https://github.com/BhaveshBaviskar21)
