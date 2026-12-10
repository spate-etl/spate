**Breaking:** **The Avro format reads its schema registry from a `schema_registry` store** (`spate-avro`)

A `schema_registry` store under `stores:` holds a schema registry's connection: `url`, `username`, `password` and `tls`. An Avro section in mode `confluent` names the store with `store:` beside `avro:`, and several sections can name one store. A `confluent` section that names no store, or a store of another kind, fails with an error at `deserializer.store`. A `raw` or `single_object` section that names a store fails at the same key, since those modes read no remote system. `registry` is no longer a key of the `avro:` body, and a body that keeps it fails at load as an unknown field. Move the registry into a store:

```yaml
# before
deserializer:
  avro:
    mode: confluent
    registry:
      url: https://registry.internal:8081
      username: spate
      password: "${SR_PASSWORD}"
      tls: { root_ca: /etc/spate/registry-ca.pem }

# after
stores:
  registry:
    schema_registry:
      url: https://registry.internal:8081
      username: spate
      password: "${SR_PASSWORD}"
      tls: { root_ca: /etc/spate/registry-ca.pem }
deserializer:
  store: registry
  avro:
    mode: confluent
```

A store's errors start at `stores.<name>.schema_registry`, such as ``stores.registry.schema_registry.url: carries userinfo; set them in the store's `username` and `password` ``. The warning for a `password` sent over `http://` names the store's position, such as `stores.registry.schema_registry.password: url uses http://; the credential is sent without TLS`, and so does a registry client that cannot be built, such as `stores.registry.schema_registry.tls.root_ca`. The hint on a registry certificate the client rejects names `tls.root_ca`. A section whose own keys are refused, such as a `negative_cache_ttl` under `100ms`, reports that before any refusal of its store.

In code, `SchemaRegistryStoreConfig` replaces `RegistrySection`, and is exported from the crate root and from `spate::avro`. Its `password` is a `spate_core::config::Secret`. Build one with `SchemaRegistryStoreConfig::new(url)`, or read a `stores:` entry with `SchemaRegistryStoreConfig::from_component_config`. `AvroFormat::new(config, registry, runtime)` takes the store, `Some` in mode `confluent` and `None` in the others, and refuses a mismatch at `avro.store`. A store built in code reports its errors under `schema_registry`, such as `schema_registry.url`. `AvroFormatConfig::confluent()` takes no argument, and `AvroFormatConfig` no longer has the `registry` field. `SchemaRegistryStoreConfig::validate` checks the registry's settings, which `AvroFormatConfig::validate` no longer reads. `AvroFormat::from_component_config` reads the store its section names.
