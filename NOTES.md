# Notes

Team: Alisher

**How to run my image:** `docker pull ghcr.io/YOUR-NAME/cdc-lab2:COMMIT_SHA`, then `IMAGE=ghcr.io/YOUR-NAME/cdc-lab2:COMMIT_SHA docker compose up`.
The nodes listen on localhost ports 8001, 8002 and 8003.

**One design decision and why:** chat messages, store writes, transfers and snapshot markers all go through one FIFO channel
per peer. Each message has a sequence number; the sender repeats it until the peer confirms it, and the receiver ignores
numbers it has already processed. This gives exactly-once delivery in one place, and Chandy-Lamport needs FIFO channels:
a marker must not overtake money that was sent before it.

**One bug I had, how I found it, and a link to the commit that fixed it:** to test causal delivery, I deliberately removed
the `seen` check. The Part 3 test failed in CI because node-c showed an answer without its question. Restoring the check
fixed it: 7fd952520a2976401627d4457595440460f8d1b2
