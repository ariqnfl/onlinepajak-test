SELECT
    student_id,
    student_name,
    class_id,
    grade_level,
    enrollment_status,
    updated_at
FROM {{ ref('stg_students') }}
WHERE enrollment_status = 'ACTIVE'
