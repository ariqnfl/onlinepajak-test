SELECT
    student_id,
    student_name,
    class_id,
    grade_level,
    enrollment_status,
    TO_TIMESTAMP_NTZ(updated_at / 1000000000) as updated_at
FROM {{ source('raw_data', 'RAW_STUDENTS') }}