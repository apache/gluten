# abs

| case | inputs | expression | description |
| --- | --- | --- | --- |
| long | `n = long()` | `abs(n)` | Signed BIGINT values below 1e9 in magnitude; no NULLs. |
| int-nulls | `n = int(nullPercent = 20)` | `abs(n)` | Signed INT values below 1e6 in magnitude; 20% NULLs. |
