SELECT
    class_id,
    grade_level,
    COUNT(student_id) AS total_students
FROM {{ ref('dim_students') }}
GROUP BY ALL
