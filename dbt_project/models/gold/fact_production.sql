SELECT
    s.module_id,
    m.module_key,
    CAST(STRFTIME(s.production_date, '%Y%m%d') AS INTEGER) AS date_key,
    d.defect_key,
    s.serial_number,
    s.shift,
    s.operator_id,
    s.produced_at,
    s.test_count,
    s.failed_test_count,
    s.first_tested_at,
    s.last_tested_at,
    s.defect_count,
    s.critical_defect_count,
    s.first_pass_yield
FROM {{ source('staging', 'fact_production') }} s
JOIN {{ ref('dim_module') }} m
  ON m.module_type = s.module_type
 AND m.production_line = s.production_line
JOIN {{ ref('dim_defect') }} d
  ON d.defect_type = s.primary_defect_type
 AND d.severity = s.primary_defect_severity
