"""
Snowflake connection configuration.
Keep this file out of version control (add to .gitignore).
"""

SNOWFLAKE_CONN_PARAMS = {
    "user": "ARIQNFL17",
    "password": "pCQi3iFZk3RDzQ4",
    "account": "PIQDTKF-GS84424",
    "warehouse": "COMPUTE_WH",
    "database": "ONLINEPAJAK_DB",
    "schema": "RAW_DATA",
    "role": "ACCOUNTADMIN",
}

# Source data files + incremental strategy per table
# watermark_column: the timestamp column used to detect new rows
DATA_SOURCES = {
    "RAW_STUDENTS": {
        "path": "students.csv",
        "type": "csv",
        "date_columns": ["UPDATED_AT"],
        "watermark_column": "UPDATED_AT",   # supports slowly-changing data
    },
    "RAW_ATTENDANCE": {
        "path": "attendance.csv",
        "type": "csv",
        "date_columns": ["ATTENDANCE_DATE", "CREATED_AT"],
        "watermark_column": "CREATED_AT",
    },
    "RAW_ASSESSMENTS": {
        "path": "assessments.json",
        "type": "json",
        "date_columns": ["ASSESSMENT_DATE", "CREATED_AT"],
        "watermark_column": "CREATED_AT",
    },
}
