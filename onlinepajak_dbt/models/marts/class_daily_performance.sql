{{
    config(
        materialized = 'table'
    )
}}

WITH attendance_daily AS (
    SELECT
        class_id,
        grade_level,
        attendance_date AS date,
        COUNT(DISTINCT student_id) AS students_with_attendance,
        SUM(CASE WHEN attendance_status = 'PRESENT' THEN 1 ELSE 0 END) AS present_count,
        SUM(CASE WHEN attendance_status = 'ABSENT'  THEN 1 ELSE 0 END) AS absent_count
    FROM {{ ref('fct_attendance') }}
    GROUP BY class_id, grade_level, attendance_date
),

assessment_daily AS (
    SELECT
        class_id,
        grade_level,
        assessment_date AS date,
        COUNT(DISTINCT student_id) AS students_with_assessment,
        COUNT(assessment_id) AS assessment_count,
        ROUND(AVG(score_pct), 2) AS avg_score
    FROM {{ ref('fct_assessments') }}
    GROUP BY class_id, grade_level, assessment_date
),

all_class_dates AS (
    SELECT class_id, grade_level, date FROM attendance_daily
    UNION
    SELECT class_id, grade_level, date FROM assessment_daily
),

final AS (
    SELECT
        cd.class_id,
        cd.grade_level,
        cd.date,
        dc.total_students,

        -- Attendance metrics
        COALESCE(ad.students_with_attendance, 0) AS students_with_attendance,
        COALESCE(ad.present_count, 0) AS present_count,
        COALESCE(ad.absent_count, 0) AS absent_count,
        ROUND(COALESCE(ad.present_count, 0) / NULLIF(dc.total_students, 0), 4) AS attendance_rate,

        -- Assessment metrics
        COALESCE(asd.students_with_assessment, 0) AS students_with_assessment,
        COALESCE(asd.assessment_count, 0) AS assessment_count,
        asd.avg_score

    FROM all_class_dates cd
    LEFT JOIN {{ ref('dim_classes') }} dc  
        ON  cd.class_id = dc.class_id
        AND cd.grade_level = dc.grade_level
    LEFT JOIN attendance_daily ad  
        ON  cd.class_id = ad.class_id
        AND cd.grade_level = ad.grade_level
        AND cd.date = ad.date
    LEFT JOIN assessment_daily asd  
        ON  cd.class_id = asd.class_id
        AND cd.grade_level = asd.grade_level
        AND cd.date = asd.date
)

SELECT * FROM final
ORDER BY class_id, grade_level, date