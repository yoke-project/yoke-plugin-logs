# The watch

| | |
| --- | --- |
| **Feature** | this Plugin against what Yoke last published |
| **Planning item** | yoke-project/yoke-plugin-logs#1 |

## yoke-plugin-logs:the-watch.01 — built and taken by the newest release of Yoke, the Plugin runs under its Core and answers its status and a page of the journal

| Field | Value |
| --- | --- |
| **Cites** | specs/95.40 |
| **Level** | L3 |
| **Method** | check |
| **Not applicable in** | — |
| **Label** | blocking |
| **Precondition** | the newest published programs of Yoke; journalctl or not |
| **Action** | build the Plugin, take it into `try/`, run it, grant `logs.status` and `logs.entries` and ask them |
| **Expected** | the instance comes up; the status names journalctl's version and a page holds an entries list where journalctl is installed, and both are failed for want of it where none is |

## yoke-plugin-logs:the-watch.02 — with no journal, the Plugin reads a file of its application's naming and follows it

| Field | Value |
| --- | --- |
| **Cites** | specs/95.40 |
| **Level** | L3 |
| **Method** | check |
| **Not applicable in** | — |
| **Label** | blocking |
| **Precondition** | the newest published programs of Yoke; the Plugin as `.01` took it |
| **Action** | run it with `--source files --file <a file of the watch's>` holding one BusyBox line; write a second line while it runs; grant `logs.status` and `logs.entries` and ask them, the page by the lines' identifier |
| **Expected** | the status names the `files` source; the page holds both lines, the one written before the start and the one written while it ran, and keeps the priority BusyBox wrote |
