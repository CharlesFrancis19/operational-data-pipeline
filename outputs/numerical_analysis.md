# Operational Data Pipeline - Numerical Analysis

## First-pass yield by module type (Wilson 95% CI)

| module_type             |   n |   passed |      fpy |   ci_low |   ci_high |
|:------------------------|----:|---------:|---------:|---------:|----------:|
| Actuator Controller     | 176 |      144 | 0.818182 |    0.755 |     0.868 |
| Battery Pack            | 224 |      198 | 0.883929 |    0.835 |     0.92  |
| Flight Computer         | 219 |      190 | 0.86758  |    0.816 |     0.906 |
| Power Distribution Unit | 178 |      166 | 0.932584 |    0.886 |     0.961 |
| RF Amplifier            | 243 |      204 | 0.839506 |    0.788 |     0.88  |
| Telemetry Unit          | 160 |      136 | 0.85     |    0.787 |     0.897 |

## Defect Pareto

| defect_type         |   occurrences |    share |   cumulative_share |
|:--------------------|--------------:|---------:|-------------------:|
| Firmware load       |            42 | 0.177966 |           0.177966 |
| Connector seating   |            41 | 0.173729 |           0.351695 |
| Solder joint        |            40 | 0.169492 |           0.521186 |
| Cosmetic            |            39 | 0.165254 |           0.686441 |
| Component placement |            39 | 0.165254 |           0.851695 |
| Mechanical fit      |            35 | 0.148305 |           1        |

## Process capability by test type (Cpk vs spec limits)

| test_type   |   n |    mean |   std |   cpk |
|:------------|----:|--------:|------:|------:|
| Electrical  | 861 |  48.007 | 1.457 | 0.914 |
| Functional  | 878 | 100.102 | 5.088 | 0.976 |
| Thermal     | 931 |  64.963 | 6.18  | 1.077 |
| Vibration   | 920 |  12.065 | 2.03  | 0.975 |

## Production line vs defect occurrence (chi-square)

- Chi-square statistic: **0.70** (dof 2), p-value: **0.7055**

## SPC p-chart

- Centre line (overall defect rate): **0.134**
- Weeks outside control limits: **0** of 13

Chart: `spc_p_chart.png`
