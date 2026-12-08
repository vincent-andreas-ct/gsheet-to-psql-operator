import logging
from collections.abc import Callable

import gspread
import pandas as pd
from airflow.models.baseoperator import BaseOperator
from airflow.providers.google.common.hooks.base_google import GoogleBaseHook
from airflow.providers.postgres.hooks.postgres import PostgresHook
from sqlalchemy import text
from sqlalchemy.exc import ProgrammingError

from .tools import sanitize_column_names

logger = logging.getLogger(__name__)


def fetch_hidden_cols(worksheet_id: int, workbook: gspread.Spreadsheet) -> list[int]:
    """Get the index of hidden columns from a worksheet using workbook metadata

    Args:
        worksheet_id (int): Worksheet id to match
        workbook (gspread.Spreadsheet): Workbook service to fetch its metadata

    Returns:
        list[int]: Index of hidden columns
    """
    worksheet_md = []
    workbook_metadata = workbook.fetch_sheet_metadata(
        params={
            "fields": "sheets(properties(sheetId),data(columnMetadata(hiddenByUser)))"
        }
    ).get("sheets", [])
    for md in workbook_metadata:
        if md["properties"]["sheetId"] == worksheet_id:
            worksheet_md = md["data"][0].get("columnMetadata", [])
            break

    return [i for i, c in enumerate(worksheet_md) if c.get("hiddenByUser")]


def parse_datetime_cols(
    df: pd.DataFrame, dt_cols: list[str], dt_func: Callable
) -> pd.DataFrame:
    """Convert all of the provided datetime columns `dt_cols` to proper pandas datetime type.

    Args:
        df (pd.DataFrame): DataFrame to transform.
        dt_cols (list[str]): List of columns to treat as a datetime type.
        dt_func (Callable): A user-defined function, will be passed directly using `pd.Series.apply` method.

    Returns:
        pd.DataFrame: Transformed pandas.DataFrame
    """

    def default_parse(s):
        return pd.to_datetime(s, errors="coerce")

    try:
        for c in dt_cols:
            df.loc[:, c] = df.loc[:, c].apply(func=dt_func or default_parse)

        dt_cols_dtypes = df[dt_cols].dtypes
        for c in dt_cols_dtypes[dt_cols_dtypes == "object"].index:
            df.loc[:, c] = pd.to_datetime(df.loc[:, c])

        return df
    except KeyError:
        logger.error(f"Unknown column={c}! Available columns={df.columns.tolist()!s}")
        raise
    except TypeError:
        logger.error(f"Provided datetime function is not callable: {type(dt_func)!s}")
        raise


class GSheetToPostgreSQL(BaseOperator):
    """Transfer data from a Google Spreadsheet worksheet into a PostgreSQL table.

    Fetches all values from the target Google Sheet using credentials stored in
    an Airflow Google Cloud connection, applies optional cleaning and DataFrame
    transformations, and appends the resulting rows into PostgreSQL within a
    single transaction (optionally truncating the destination table first).

    Attributes:
        template_fields (tuple[str, ...]): Airflow Jinja-templated fields
            (``api_key``, ``sheet``, ``schema``, ``table``, ``psql_conn``,
            ``google_conn``).

    Args:
        api_key (str): Spreadsheet ID of the target Google Sheet. Can be found
            directly in the URL:
            ``https://docs.google.com/spreadsheets/d/<API_KEY>/edit?gid=0#gid=0``.
        sheet (str): Worksheet (tab) name inside the spreadsheet.
        schema (str): Target PostgreSQL schema name.
        table (str): Target PostgreSQL table name.
        psql_conn (str): Airflow connection ID for the target PostgreSQL
            database.
        google_conn (str): Airflow connection ID for Google authentication
            used by ``GoogleBaseHook`` (must include Google Sheets access
            scopes).
        *args: Additional positional arguments passed to ``BaseOperator``.
        skiprows (int, optional): Number of leading rows to skip before the
            header row. Defaults to ``0``.
        exec_func (Callable | None, optional): Optional user-defined callable
            that accepts and returns a ``pandas.DataFrame`` for custom
            transformations prior to loading. Defaults to ``None``.
        truncate (bool, optional): Whether to execute ``TRUNCATE TABLE`` on the
            target table before inserting rows. If the table does not exist,
            truncation is skipped with a warning. Defaults to ``True``.
        sanitize_cols (bool, optional): Whether to format column names to
            snake_case via ``sanitize_column_names``. Defaults to ``True``.
        datetime_cols (list[str] | None, optional): List of column names to
            convert to datetime dtype. Defaults to ``None``.
        parse_datetime_with (Callable | None, optional): Optional callable
            passed to ``pandas.Series.apply`` for columns in ``datetime_cols``.
            If ``None``, falls back to ``pandas.to_datetime(..., errors="coerce")``.
            Defaults to ``None``.
        drop_hidden_cols (bool, optional): Whether to drop columns hidden by the
            user in the worksheet before loading. Defaults to ``False``.
        drop_empty_cols (bool, optional): Whether to drop columns where all
            rows are empty/null. Defaults to ``False``.
        **kwargs: Additional keyword arguments passed to ``BaseOperator``
            (such as ``task_id``).
    """

    template_fields = (
        "api_key",
        "sheet",
        "schema",
        "table",
        "psql_conn",
        "google_conn",
    )

    def __init__(
        self,
        api_key: str,
        sheet: str,
        schema: str,
        table: str,
        psql_conn: str,
        google_conn: str,
        *args,
        skiprows: int = 0,
        exec_func: Callable | None = None,
        truncate: bool = True,
        sanitize_cols: bool = True,
        datetime_cols: list[str] | None = None,
        parse_datetime_with: Callable | None = None,
        drop_hidden_cols: bool = False,
        drop_empty_cols: bool = False,
        **kwargs,
    ):
        super().__init__(*args, **kwargs)
        self.api_key = api_key
        self.sheet = sheet
        self.schema = schema
        self.table = table
        self.psql_conn = psql_conn
        self.google_conn = google_conn
        self.skiprows = skiprows
        self.exec_func = exec_func
        self.truncate = truncate
        self.sanitize_cols = sanitize_cols
        self.datetime_cols = datetime_cols
        self.parse_datetime_with = parse_datetime_with
        self.drop_hidden_cols = drop_hidden_cols
        self.drop_empty_cols = drop_empty_cols

    def execute(self, context):
        # Define spreadsheet service with gspread
        gcp_credentials = GoogleBaseHook(self.google_conn).get_credentials()
        gsheet_service = gspread.authorize(credentials=gcp_credentials)

        # Fetch workbook and worksheet
        workbook = gsheet_service.open_by_key(key=self.api_key)
        try:
            worksheet = workbook.worksheet(title=self.sheet)
        except gspread.WorksheetNotFound:
            available_ws = [
                ws.title for ws in workbook.worksheets(exclude_hidden=False)
            ]
            self.log.error(f"No worksheet named: {self.sheet}")
            self.log.error(f"Available worksheet to select: {available_ws!s}")
            raise

        # Fetch all data from worksheet
        raw_data = worksheet.get_all_values()
        df = pd.DataFrame(
            data=raw_data[(self.skiprows + 1) :], columns=raw_data[self.skiprows]
        )
        df.columns = df.columns.astype(pd.StringDtype())

        # Drop hidden columns if any
        if self.drop_hidden_cols:
            hidden_cols_idx = fetch_hidden_cols(
                worksheet_id=worksheet.id, workbook=workbook
            )
            if hidden_cols_idx:
                df_idx_set = set(range(df.shape[1]))
                keep_idx = df_idx_set.difference(hidden_cols_idx)

                dropped_cols = df.columns[df_idx_set.intersection(hidden_cols_idx)]
                self.log.warning(f"Removing columns: {dropped_cols.tolist()!s}")
                df = df.iloc[:, keep_idx].copy()

        # Convert column names to snake-case
        if self.sanitize_cols:
            self.log.warning(f"Renaming column, Initial: {df.columns.tolist()!s}")
            df.columns = sanitize_column_names(df.columns)
            self.log.warning(f"Final: {df.columns.tolist()!s}")

        # Handle duplicate columns
        if not df.columns.is_unique:
            seen_cols = set()
            new_cols = []
            dup_cols = []
            for c in df.columns:
                if c not in seen_cols:
                    seen_cols.add(c)
                    new_cols.append(c)

                else:
                    dup_cols.append(c)
                    suffx = 2
                    new_col_suffx = f"{c}_{suffx}"
                    while new_col_suffx in seen_cols:
                        suffx += 1
                        new_col_suffx = f"{c}_{suffx}"

                    seen_cols.add(new_col_suffx)
                    new_cols.append(new_col_suffx)

            self.log.warning(f"Duplicate columns found! {dup_cols}")
            df.columns = new_cols

        # Handle string which has zero length
        dtypes = df.dtypes
        for c in dtypes[dtypes == "object"].index:
            filter_idx = df.loc[:, c].astype(pd.StringDtype()).str.len() == 0
            df.loc[filter_idx, c] = None

        # Drop empty columns
        if self.drop_empty_cols:
            sum_cols = df.isna().sum()
            na_cols = sum_cols[sum_cols == df.shape[0]].index
            df = df.drop(labels=na_cols, axis=1)

        # Handle datetime columns
        if self.datetime_cols:
            df = parse_datetime_cols(
                df=df, dt_cols=self.datetime_cols, dt_func=self.parse_datetime_with
            )

        # Execute user-defined function (if any)
        if self.exec_func is None:
            self.log.info("No transformation function, skipping...")
        elif not callable(self.exec_func):
            raise TypeError(
                f"Provided exec_func={type(self.exec_func)!s} not callable!"
            )
        else:
            df = self.exec_func(df)

        try:
            send_sql_func = df.to_sql
        except AttributeError as exc:
            raise TypeError(
                f"Return value from [exec_func] not a pandas.DataFrame! Received: {type(df)!s}"
            ) from exc

        # Send spreadsheet data to target postgresql table
        eng_trg = PostgresHook(postgres_conn_id=self.psql_conn)
        if not eng_trg.conn_type == "postgres":
            raise ValueError(
                f"Target connection={self.psql_conn} is not a postgresql connection! Received: {eng_trg.conn_type!s}"
            )

        eng_trg = eng_trg.get_sqlalchemy_engine()
        proper_tbl, proper_schema = (
            eng_trg.dialect.identifier_preparer.quote(self.table),
            eng_trg.dialect.identifier_preparer.quote(self.schema),
        )
        with eng_trg.begin() as conn_trg:
            if self.truncate:
                try:
                    with conn_trg.begin_nested():
                        conn_trg.execute(
                            text(f"TRUNCATE TABLE {proper_schema}.{proper_tbl}")
                        )
                except ProgrammingError:
                    self.log.warning(
                        f"Table={self.table} does not exists, skipping truncate!"
                    )

            send_sql_func(
                name=self.table,
                con=conn_trg,
                schema=self.schema,
                if_exists="append",
                index=False,
                chunksize=5000,
                method="multi",
            )
