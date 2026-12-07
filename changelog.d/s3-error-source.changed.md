**Breaking:** **S3 source errors carry the store's error as their source** (`spate-object-store`)

A `SourceError` from a failed store request, a failed object read or a feed request now holds the store's or the feed's error as its `source()`, and its `reason()` says what the source was doing, such as `listing data`. In previous versions the reason held the store's text after a colon. Logs and the pipeline's failure reason print the store's text after the reason, cut to the same 512-character bound. Code that read the store's text from `reason()` or from `Display` reads it with `spate::error::chain` instead.

For a certificate from an unknown issuer, the reason ends with the hint to add the issuing CA, and the TLS error follows in the source.
