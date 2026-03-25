SELECT
    assessment_id,
    student_id,
    subject,
    score,
    max_score,
    round(score / nullif(max_score, 0) * 100, 2) AS score_pct,
    DATE(assessment_date) AS assessment_date,
    TO_TIMESTAMP_NTZ(created_at / 1000000000) AS created_at
FROM {{ source('raw_data', 'RAW_ASSESSMENTS') }}