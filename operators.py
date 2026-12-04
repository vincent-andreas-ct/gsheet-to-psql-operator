import logging
from collections.abc import Callable

import gspread
import pandas as pd
from airflow.models import Variable
from airflow.models.baseoperator import BaseOperator
from airflow.providers.common.sql.hooks.sql import DbApiHook
from oauth2client.service_account import ServiceAccountCredentials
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
    )
    for md in workbook_metadata:
        if md["properties"]["sheetId"] == worksheet_id:
            worksheet_md = md["data"][0].get("columnMetadata")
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
    dtypes = df.dtypes
    object_cols = dtypes[dtypes == "object"].index.tolist()
    try:
        for c in dt_cols:
            df.loc[:, c] = df.loc[:, c].apply(func=dt_func)

        dt_cols_dtypes = df[dt_cols].dtypes
        for c in dt_cols_dtypes[dt_cols_dtypes == "object"].index:
            df.loc[:, c] = pd.to_datetime(df.loc[:, c])

        return df
    except KeyError:
        logger.error(f"Unknown column={c}! Available columns={object_cols!s}")
        raise
    except TypeError:
        logger.error(f"Provided datetime function is not callable: {type(dt_func)!s}")
        raise


class GSheetToPostgreSQL(BaseOperator):
    """Transfer spreadsheet data to a postgresql database

    Args:
        api_key (str): API key of the target spreadsheet.
            Can be found directly from the URL, for example:
            https://docs.google.com/spreadsheets/d/<API_KEY>/edit?gid=0#gid=0

        sheet (str): Sheet name of the spreadsheet.
        schema (str): Target postgresql schema.
        table (str): Target postgresql table.
        conn (str): postgresql connection name, must be registered in Airflow.
        skiprows (int, optional): Number of rows to skip, if headers not start at row 1. Defaults to 0.
        exec_func (Callable | None, optional): A user-defined function, accepts and returns a pandas.DataFrame. Defaults to None.
        truncate (bool, optional): Truncate the target postgresql table before inserting. Defaults to True.
        sanitize_cols (bool, optional): Format the column names of spreadsheet data to snake-case. Defaults to True.
        datetime_cols (list[str] | None, optional): List of columns to treat as datetime. Defaults to None.
        parse_datetime_with (Callable | None, optional): A user-defined function, can be ufunc (a NumPy function that applies to the entire pandas.Series)
            or a Python function that only works on single values. Can't be empty if `datetime_cols` provided. Defaults to None.
        drop_hidden_cols (bool, optional): Drop hidden columns before storing to target postgresql table. Defaults to False.
        drop_empty_cols (bool, optional): Drop every column which empty on the entire rows. Defaults to False.
    """

    def __init__(
        self,
        api_key: str,
        sheet: str,
        schema: str,
        table: str,
        conn: str,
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
        self.conn = conn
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
        gsheet_service = gspread.authorize(
            credentials=ServiceAccountCredentials.from_json_keyfile_dict(
                keyfile_dict=Variable.get(
                    "gsheet_credentials_api_key", deserialize_json=True
                ),
                scopes=Variable.get("gsheet_scopes", deserialize_json=True),
            )
        )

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
            hidden_cols = df.columns[hidden_cols_idx]
            if hidden_cols_idx:
                self.log.warning(f"Removing columns: {hidden_cols.tolist()!s}")
                df = df.drop(labels=hidden_cols, axis=1)

        # Convert column names to snake-case
        if self.sanitize_cols:
            self.log.warning(f"Renaming column, Initial: {df.columns.tolist()!s}")
            df.columns = sanitize_column_names(df.columns)
            self.log.warning(f"Final: {df.columns.tolist()!s}")

        # Handle duplicate columns
        if not df.columns.is_unique:
            cols_df = pd.DataFrame({"column_name": df.columns.tolist()})
            cols_df["count"] = cols_df.groupby(by=["column_name"]).cumcount() + 1
            duplicate_cols = (
                cols_df.loc[cols_df["count"] > 1, "column_name"].unique().tolist()
            )
            self.log.warning(f"Duplicate columns found! {duplicate_cols!s}")
            cols_df["new_column_name"] = (
                cols_df["column_name"] + "_" + cols_df["count"].astype(pd.StringDtype())
            )
            df.columns = cols_df["new_column_name"]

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
        try:
            df = self.exec_func(df)
        except TypeError:
            if type(self.exec_func) is type(None):
                self.log.info("No transformation function, skipping...")

            else:
                self.log.error(
                    f"Provided exec_func={type(self.exec_func)!s} not callable!"
                )
                raise

        try:
            send_sql_func = df.to_sql
        except AttributeError as exc:
            raise TypeError(
                f"Return value from [exec_func] not a pandas.DataFrame! Received: {type(df)!s}"
            ) from exc

        # Send spreadsheet data to target postgresql table
        eng_trg = DbApiHook.get_connection(conn_id=self.conn).get_hook()
        if not eng_trg.conn_type == "postgres":
            raise ValueError(
                f"Target connection={self.conn} is not a postgresql connection! Received: {eng_trg.conn_type!s}"
            )

        eng_trg = eng_trg.get_sqlalchemy_engine()
        with eng_trg.connect() as conn_trg:
            if self.truncate:
                try:
                    with conn_trg.begin():
                        conn_trg.execute(
                            text(f'TRUNCATE TABLE "{self.schema}"."{self.table}"')
                        )
                except ProgrammingError:
                    self.log.warning(
                        f"Table={self.table} does not exists, skipping truncate!"
                    )

            with conn_trg.begin():
                send_sql_func(
                    name=self.table,
                    con=conn_trg,
                    schema=self.schema,
                    if_exists="append",
                    index=False,
                    chunksize=5000,
                    method="multi",
                )
