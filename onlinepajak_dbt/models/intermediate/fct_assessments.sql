SELECT
    a.assessment_id,
    a.student_id,
    s.class_id,
    s.grade_level,
    a.subject,
    a.score,
    a.max_score,
    a.score_pct,
    a.assessment_date,
    a.created_at
FROM {{ ref('stg_assessments') }} a
INNER JOIN {{ ref('dim_students') }} s ON a.student_id = s.student_id
