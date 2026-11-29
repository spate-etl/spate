**Breaking:** **`SplitDescriptor::with_range` is `SplitDescriptor::new_with_range`** (`spate-s3`)

The constructor that builds a descriptor over one byte range of an object keeps its arguments and behaviour. To migrate, rename each call.
