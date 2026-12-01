# gsheet-to-psql-operator
Custom Airflow Operator to transfer data from Google Spreadsheet to PostgreSQL. This custom operator
<br>would read data from a spreadsheet document, convert it to pandas.DataFrame, and sends it to target
<br>PostgreSQL table.


### Features
1. Hidden column removal (by reading document metadata).
2. Empty column removal (if all rows within a column is empty).
3. Column name formatting to proper `snake-case`.
4. Datetime column conversion.
5. Table truncation before data transfer.
6. Optional `pandas.DataFrame` transformation, if provided from user.

### Requirements
**Python 3.12**
<br>`apache-airflow==2.10.5`
<br>`pandas==2.1.4`
<br>`SQLAlchemy==1.4.54`
<br>`apache-airflow-providers-postgres==6.0.0`
<br>`gspread==6.2.1`
<br>`oauth2client==4.1.3`