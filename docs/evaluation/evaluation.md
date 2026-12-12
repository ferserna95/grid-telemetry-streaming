# Detection evaluation

24 simulated hours per scenario, about 8 events per hour, scored against the ground-truth labels. Generated 2026-12-11T19:06:53-05:00 by `python -m gridtelemetry.streaming.evaluate`.


## standard

| Event | Events | Detected | Recall | Alerts | False alarms | Precision | Time to detect, median | p95 |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| **all** | 221 | 221 | 100 % | 1716 | 0 | 100 % | 63 s | 107 s |
| `breaker_open` | 35 | 35 | 100 % | 177 | 0 | 100 % | 45 s | 68 s |
| `generation_trip` | 57 | 57 | 100 % | 76 | 0 | 100 % | 36 s | 59 s |
| `overload` | 56 | 56 | 100 % | 1067 | 0 | 100 % | 81 s | 110 s |
| `overvoltage` | 39 | 39 | 100 % | 197 | 0 | 100 % | 82 s | 111 s |
| `undervoltage` | 34 | 34 | 100 % | 199 | 0 | 100 % | 85 s | 106 s |

## hard

| Event | Events | Detected | Recall | Alerts | False alarms | Precision | Time to detect, median | p95 |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| **all** | 185 | 143 | 77 % | 368 | 0 | 100 % | 68 s | 110 s |
| `breaker_open` | 22 | 18 | 82 % | 31 | 0 | 100 % | 54 s | 67 s |
| `generation_trip` | 35 | 26 | 74 % | 28 | 0 | 100 % | 35 s | 58 s |
| `overload` | 52 | 44 | 85 % | 211 | 0 | 100 % | 86 s | 109 s |
| `overvoltage` | 40 | 27 | 68 % | 53 | 0 | 100 % | 83 s | 110 s |
| `undervoltage` | 36 | 28 | 78 % | 45 | 0 | 100 % | 96 s | 112 s |

## Where detection breaks (hard scenario)

Voltage and loading events, detected / events, by how long the event lasts:

| Duration | `undervoltage` | `overvoltage` | `overload` | `breaker_open` |
|---|---:|---:|---:|---:|
| < 45 s | 0/3 | 0/2 | 0/6 | 6/10 |
| 45-90 s | 1/6 | 4/11 | 3/5 | 8/8 |
| 90-180 s | 16/16 | 12/16 | 9/9 | 4/4 |
| ≥ 180 s | 11/11 | 11/11 | 32/32 | – |

Generation trips, detected / trips, by size:

| Lost generation | Detected | Lowest frequency |
|---|---:|---:|
| < 150 MW | 0/5 | 59.82-59.85 Hz |
| 150-200 MW | 1/5 | 59.75-59.82 Hz |
| 200-250 MW | 9/9 | 59.64-59.75 Hz |
| ≥ 250 MW | 17/17 | 59.45-59.69 Hz |
