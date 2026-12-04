**The S3 source reports each record's bucket** (`spate-s3`)

Each record's attributes report the bucket it was read from, through `Attributes::bucket`. It is the bucket the source's `url` names, the same for every record of the source. When `store` sends virtual-hosted requests to a set endpoint, the endpoint picks the bucket the source reads, and records still report the name in `url`. A source over a `file://` URL reports no bucket.
