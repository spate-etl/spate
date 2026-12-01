**The S3 source reports each record's object key** (`spate-s3`)

Each record's attributes report the key of the object it was read from, through `Attributes::object`. The key is the one the source read the object under: as listed, as a work unit names it, form-decoded from a storage notification, or as written for a Ceph RGW notification. For a `file://` URL it is the file's path from the filesystem root. The bucket is not reported.
