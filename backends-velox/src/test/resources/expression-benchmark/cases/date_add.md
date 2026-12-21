# date_add

| case | inputs | expression | description |
| --- | --- | --- | --- |
| constant-days | `d = date()` | `date_add(d, 7)` | Dates from 2020 to 2029 plus a constant number of days; no NULLs. |
| nulls | `d = date(nullPercent = 20)` | `date_add(d, 7)` | Dates from 2020 to 2029; 20% NULLs. |
