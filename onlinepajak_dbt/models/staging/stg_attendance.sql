SELECT
    attendance_id,
    student_id,
    DATE(attendance_date) AS attendance_date,
    status AS attendance_status,
    TO_TIMESTAMP_NTZ(created_at / 1000000000) AS created_at
FROM {{ source('raw_data', 'RAW_ATTENDANCE') }}
