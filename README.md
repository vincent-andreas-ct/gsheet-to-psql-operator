# gsheet-to-psql-operator
Custom Airflow Operator to transfer data from Google Spreadsheet to PostgreSQL. This custom operator
<br>would read data from a spreadsheet document, convert it to pandas.DataFrame, and sends it to target
<br>PostgreSQL table.


## Features
1. Hidden column removal (by reading document metadata).
2. Empty column removal (if all rows within a column is empty).
3. Column name formatting to proper `snake-case`.
4. Datetime column conversion.
5. Table truncation before data transfer.
6. Optional argument for `pandas.DataFrame` transformation, if provided from user.
7. Duplicate column deduplication.
8. Atomic truncate (optional) and load.
9. Header offset support, allows reading spreadsheet data whose headers don't start on row 1.
10. Airflow Jinja templating for args: `[api_key, sheet, schema, table, psql_conn, google_conn]`


## Requirements
| | Version |
| --- | --- |
| Python | 3.12 |
| `apache-airflow` | 2.10.5 |
| `pandas` | 2.1.4 |
| `SQLAlchemy` | 1.4.54 |
| `apache-airflow-providers-postgres` | 6.0.0 |
| `gspread` | 6.2.1 |
| `apache-airflow-providers-google` | 12.0.0 |

## Prerequisites for Airflow Connections
* `google_conn` 
<br>Connection type: `google_cloud_platform`
<br>Provide the service account JSON in the argument `Keyfile JSON` or `Keyfile Path`
<br>User must include scopes in the connection (e.g., https://www.googleapis.com/auth/spreadsheets.readonly)

* `psql_conn`
<br>Connection type: `postgres`
<br>Must be able to connect when passed to `PostgresHook`


## Parameters Reference (`GSheetToPostgreSQL`)
| Parameter | Type | Default | Templatable | Description |
| --- | --- | --- | --- | --- |
| `api_key` | `str` | Required | Yes | Spreadsheet ID from the Google Sheets URL (`/d/<API_KEY>/edit`) |
| `sheet` | `str` | Required | Yes | Target worksheet (tab) name inside the spreadsheet |
| `schema` | `str` | Required | Yes | Target PostgreSQL schema name |
| `table` | `str` | Required | Yes | Target PostgreSQL table name |
| `psql_conn` | `str` | Required | Yes | Airflow `postgres` connection ID |
| `google_conn` | `str` | Required | Yes | Airflow `google_cloud_platform` connection ID |
| `skiprows` | `int` | `0` | No | Number of leading rows to skip before the header row |
| `exec_func` | `Callable \| None` | `None` | No | Optional user-defined function accepting and returning a `pandas.DataFrame` |
| `truncate` | `bool` | `True` | No | Truncate the target PostgreSQL table before inserting rows (skipped if table does not exist) |
| `sanitize_cols` | `bool` | `True` | No | Format column names to `snake_case` using `sanitize_column_names` |
| `datetime_cols` | `list[str] \| None` | `None` | No | List of column names to convert to datetime dtype |
| `parse_datetime_with` | `Callable \| None` | `None` | No | Optional parser passed to `pandas.Series.apply` for `datetime_cols`; defaults to `pd.to_datetime(..., errors="coerce")` |
| `drop_hidden_cols` | `bool` | `False` | No | Drop columns hidden in the worksheet before loading |
| `drop_empty_cols` | `bool` | `False` | No | Drop columns where all rows are empty/null |
| `*args`, `**kwargs` | `Any` | — | No | Additional positional and keyword arguments forwarded to `BaseOperator` (e.g., `task_id`) |
