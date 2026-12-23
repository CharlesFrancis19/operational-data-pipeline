SELECT
    ROW_NUMBER() OVER (ORDER BY defect_type, severity) AS defect_key,
    defect_type,
    severity
FROM (
    SELECT DISTINCT primary_defect_type AS defect_type,
                    primary_defect_severity AS severity
    FROM {{ source('staging', 'fact_production') }}
)
