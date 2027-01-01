# rtrim

| case | inputs | expression | description |
| --- | --- | --- | --- |
| no-spaces | `s = string(length = 16)` | `rtrim(s)` | 16-byte ASCII strings without trailing spaces; no NULLs. |
| trailing-spaces | `s = string(length = 16, trailingSpaces = 4)` | `rtrim(s)` | 12 ASCII bytes followed by 4 spaces; no NULLs. |
| nulls | `s = string(length = 64, trailingSpaces = 8, nullPercent = 20)` | `rtrim(s)` | 56 ASCII bytes followed by 8 spaces; 20% NULLs. |
