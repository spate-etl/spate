**The SQS feed counts each delete, fail and hand-back once** (`spate-sqs`)

When SQS answered a batch and left an entry out of its reply, the feed logged nothing and treated that delete, fail or hand-back as applied, so a close could settle as complete without an answer for every unit. The feed now logs such an entry at `DEBUG` as `SQS reported neither success nor failure for deleting a unit; it may return at its deadline`, and the close counts it among those it gave up. The unit may be read again after its visibility period.

A reply that lists more failures than the batch has entries no longer raises that count or logs a line for each extra failure.

The close's error now reads `the close gave up 1 of its deletes, fails and hand-backs unconfirmed; those units may return after their visibility period`. In previous versions it called them `unapplied` and said that the units return, which is wrong for a delete that SQS applied without saying so.
