# add

| case | inputs | expression | description |
| --- | --- | --- | --- |
| long | `a = long(); b = long()` | `a + b` | BIGINT addition of two independent columns; no NULLs. |
| long-nulls | `a = long(nullPercent = 10); b = long(nullPercent = 10)` | `a + b` | BIGINT addition; 10% NULLs in each input. |
| double | `a = double(); b = double()` | `a + b` | DOUBLE addition of two independent columns; no NULLs. |
