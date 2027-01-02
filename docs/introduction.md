<!--
Copyright 2025 The PyAthena authors

Licensed under the MIT License.
See LICENSE or https://opensource.org/licenses/MIT.

SPDX-License-Identifier: MIT
-->

(introduction)=

# Introduction

(requirements)=

## Requirements

- Python

  - CPython 3.11, 3.12, 3.13, 3.14, 3.15

(installation)=

## Installation

```bash
$ pip install PyAthena
```

Extra packages:

| Package       | Install command                         | Version      |
|---------------|-----------------------------------------|--------------|
| SQLAlchemy    | `pip install PyAthena[SQLAlchemy]`      | >=2.0.52     |
| AioSQLAlchemy | `pip install PyAthena[AioSQLAlchemy]`   | >=2.0.52     |
| pandas        | `pip install PyAthena[Pandas]`          | >=3.0.0      |
| Arrow         | `pip install PyAthena[Arrow]`           | >=22.0.0     |
| Polars        | `pip install PyAthena[Polars]`          | >=1.39.0     |
| PySpark       | `pip install PyAthena[Spark]`           | >=3.5.6,<3.6 |

(features)=

## Features

PyAthena provides comprehensive support for Amazon Athena's data types and features:

**Core Features:**

- **DB API 2.0 Compliance**: Full PEP 249 compatibility for database operations
- **SQLAlchemy Integration**: Native dialect support with table reflection and ORM capabilities
- **Multiple Cursor Types**: Standard, pandas, Arrow, Polars, S3FS and Spark cursor implementations
- **Async Support**: Asynchronous query execution for non-blocking operations
- **Athena Engines**: Queries on Athena engine version 3 and on {ref}`Athena DuckDB <duckdb>`, with the engine of each query taken from `engine_version` or the workgroup

**Data Type Support:**

- **STRUCT/ROW Types**: {ref}`Complete support <sqlalchemy>` for complex nested data structures
- **ARRAY Types**: {ref}`Complete support <sqlalchemy>` for ordered collections with automatic Python list conversion
- **MAP Types**: {ref}`Complete support <sqlalchemy>` for key-value dictionary-like data structures
- **JSON Integration**: Seamless JSON data parsing and conversion
- **Performance Optimized**: Smart format detection for efficient data processing

**Additional Features:**

- **Connection Management**: Flexible connection configuration (credentials, role assumption, workgroups)
- **Result Caching**: Athena query result reuse capabilities
- **Error Handling**: Comprehensive exception handling and recovery
- **S3 Integration**: Direct S3 data access and staging support

(license)=

## License

[MIT license](https://github.com/pyathena-dev/PyAthena/blob/master/LICENSE)

PyAthena's early development was informed by [PyHive](https://github.com/dropbox/PyHive), including its DB-API tests and implementation patterns.
PyAthena has since evolved with substantial Athena-specific functionality and additional backends.
See [NOTICE](https://github.com/pyathena-dev/PyAthena/blob/master/NOTICE) for acknowledgements.
