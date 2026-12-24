# How AI was used in this repository

This project was built in a pair-programming session with an AI assistant (Claude, Anthropic), working from the repository owner's goals; the commit history declares it with `Co-Authored-By` trailers.

**What the AI did:** proposed the design, wrote the decoder, the source/sink, the consumer loop, the incremental aggregate, the workload generator, the failure injection and the evaluation, ran them against a real Postgres and interpreted what they showed.

**What the owner did:** chose the project and scope (change data capture and a streaming aggregate), the constraints (zero cost, local, public repository) and reviewed the results.

**How correctness is checked, independently of who wrote the code:** the parser has tests on the awkward strings; the sink and the consumer have failure-injection tests (crash after commit, crash in the middle of a transaction, redelivery, poison transaction); the incremental aggregate is compared with a batch recompute after every transaction on random histories; the integration tests run against a real Postgres with logical decoding; and the evaluation compares the replica with the source row by row. If you are evaluating this repository, read `docs/DECISIONS.md` and ask the owner why the source is only confirmed after the sink committed, and what happens when the slot is lost.
