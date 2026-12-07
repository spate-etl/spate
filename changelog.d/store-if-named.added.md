**A connector can read a store only when its section names one** (`spate-core`)

`ComponentConfig::store_if_named(kind)` returns no store when the section names none, and otherwise returns the store or refuses it as `store_of` does, at `<section>.store`. It serves a component that needs a connection for some inputs only, such as a source that also reads a local path. `SectionPath` implements `Display`, which prints the path as its errors name it, such as `stores.exports.s3`.
