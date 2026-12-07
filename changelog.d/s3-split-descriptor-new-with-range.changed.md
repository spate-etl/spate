**Breaking:** **`SplitDescriptor::with_range` is `SplitDescriptor::new_with_range`** (`spate-object-store`)

The constructor that builds a descriptor over one byte range of an object keeps its arguments and behaviour. To migrate, rename each call.
