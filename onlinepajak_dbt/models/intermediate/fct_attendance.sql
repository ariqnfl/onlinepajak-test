SELECT
    a.attendance_id,
    a.student_id,
    s.class_id,
    s.grade_level,
    a.attendance_date,
    a.attendance_status,
    a.created_at
FROM {{ ref('stg_attendance') }} a
INNER JOIN {{ ref('dim_students') }} s ON a.student_id = s.student_id
