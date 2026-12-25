# concat

| case | inputs | expression | description |
| --- | --- | --- | --- |
| short | `a = string(length = 8); b = string(length = 8)` | `concat(a, b)` | Two 8-byte ASCII strings; no NULLs. |
| long-nulls | `a = string(length = 64, nullPercent = 10); b = string(length = 64)` | `concat(a, b)` | 64-byte ASCII strings; 10% NULLs in the first input. |
