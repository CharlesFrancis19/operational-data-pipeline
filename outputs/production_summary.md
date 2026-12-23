# Operational Data Pipeline - Production Summary

- Modules produced: **1200**
- Tests executed: **3590** (123 failed)
- Defects recorded: **236**
- Overall first-pass yield: **86.5%**

## By module type

| module_type             |   modules |   fpy |   defects |
|:------------------------|----------:|------:|----------:|
| RF Amplifier            |       243 | 0.84  |        59 |
| Actuator Controller     |       176 | 0.818 |        44 |
| Flight Computer         |       219 | 0.868 |        42 |
| Battery Pack            |       224 | 0.884 |        38 |
| Telemetry Unit          |       160 | 0.85  |        33 |
| Power Distribution Unit |       178 | 0.933 |        20 |

## Defects by type and severity

| defect_type         | severity   |   modules_affected |
|:--------------------|:-----------|-------------------:|
| Firmware load       | Minor      |                 16 |
| Cosmetic            | Minor      |                 15 |
| Connector seating   | Major      |                 15 |
| Component placement | Minor      |                 14 |
| Connector seating   | Minor      |                 13 |
| Firmware load       | Major      |                 13 |
| Mechanical fit      | Major      |                 13 |
| Mechanical fit      | Minor      |                 12 |
| Solder joint        | Major      |                 10 |
| Solder joint        | Minor      |                  9 |
| Cosmetic            | Major      |                  8 |
| Component placement | Major      |                  8 |
| Cosmetic            | Critical   |                  5 |
| Component placement | Critical   |                  3 |
| Connector seating   | Critical   |                  3 |
| Firmware load       | Critical   |                  2 |
| Mechanical fit      | Critical   |                  1 |
| Solder joint        | Critical   |                  1 |

## Monthly first-pass yield

| year_month   |   modules |   fpy |
|:-------------|----------:|------:|
| 2026-09      |       394 | 0.883 |
| 2026-10      |       412 | 0.862 |
| 2026-11      |       394 | 0.85  |

Chart: `production_summary.png`
