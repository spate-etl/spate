**The SQS feed counts each delete, fail and hand-back once** (`spate-sqs`)

When SQS answered a batch and left an entry out of its reply, the feed logged nothing and treated that delete, fail or hand-back as applied, so a close could settle as complete without an answer for every unit. The feed now logs such an entry at `DEBUG` as `SQS reported neither success nor failure for deleting a unit; it may return at its deadline`, and the close counts it among those it gave up. The unit may be read again after its visibility period.

A reply that lists more failures than the batch has entries no longer raises that count or logs a line for each extra failure.

The close's errors now say that those units may return after their visibility period, where previous versions said that they return. That was wrong for a delete that SQS applied and did not answer. The text for entries given up changes from `unapplied` to `unconfirmed`, and the text for entries left at the close's bound changes from `unsent` to `unsent or unanswered`.
