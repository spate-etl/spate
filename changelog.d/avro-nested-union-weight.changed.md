**Breaking:** **A reader schema whose unions nest in one another limits how deep a datum may nest** (`spate-avro`)

With a `reader_schema`, each union below the outermost one on a datum's path doubles the weight of the record, array or map it tries against its branches, whether or not the reader schema recurses. In previous versions only a union the path had already passed through did, so a reader that makes nested records optional weighed every datum once. apache-avro's cost doubles at every one of those unions: a 16-level datum of a few dozen bytes took about 460,000 allocations to resolve, and one with two record branches per level took 1.1 seconds at 14 levels and over 25 seconds at 16.

- Under a reader that makes each nested record optional, a datum of plain records with one field each nested more than 10 deep is refused as a malformed record. A datum that holds more may nest deeper.
- A record branch with a required field the value lacks weighs one copy of the value, because apache-avro's trial of it fails at that field. So a union of record types that each have a required field of their own weighs little more than the branch the value takes.
- The doubling a datum may add is 15 times its size, or its encoded length where that is less, and at least 1,024. In previous versions it was 3 times. A recursive datum that holds more than its nesting resolves deeper: a linked list of 40-field nodes resolves up to 7 nodes, up from 5.
- The refusal reason reads `avro datum refused: resolving its nesting against the reader schema's unions exceeds the resolution limit`.
