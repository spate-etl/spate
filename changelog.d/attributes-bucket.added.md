**A payload's attributes can report the bucket its object is in** (`spate-core`, `spate`)

`Attributes::bucket` returns the bucket or container holding the object a payload was read from. A source reports it by implementing `AttributeSource::bucket`, which defaults to none like the other attribute methods. `OwnedAttributes::with_bucket` sets it on an owned copy, and copying attributes into `OwnedAttributes` keeps it. The S3 source reports one, and the other sources shipped with Spate report none.
