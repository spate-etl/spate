**The S3 source reports each record's bucket** (`spate-object-store`)

Each record's attributes report the bucket it was read from, through `Attributes::bucket`. It is the bucket the source's `url` names, so it is the same for every record of the source. When the source sends virtual-hosted requests to an endpoint that the `s3` store or the environment sets, the endpoint picks the bucket the source reads. Records still report the name in `url`. A source over a `file://` URL reports no bucket.
