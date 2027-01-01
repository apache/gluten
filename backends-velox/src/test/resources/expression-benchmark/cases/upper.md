# upper

| case | inputs | expression | description |
| --- | --- | --- | --- |
| ascii | `s = string(length = 16)` | `upper(s)` | 16-byte lowercase hexadecimal ASCII strings; no NULLs. |
| ascii-nulls | `s = string(length = 64, nullPercent = 20)` | `upper(s)` | 64-byte lowercase hexadecimal ASCII strings; 20% NULLs. |
