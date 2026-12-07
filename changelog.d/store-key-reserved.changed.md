**Breaking:** **`store` beside a component key names a store** (`spate-core`)

In `source:`, a sink section and `feed:`, a `store` key beside the component key names a `stores:` entry. A component whose kind is named `store` can no longer be the only key of one of those sections, and such a section fails at load with "names no backend". In previous versions it loaded. Rename the component kind.
