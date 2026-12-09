**Breaking:** **The S3 source refuses a section for another component** (`spate-object-store`)

`S3Source::from_component_config` and `ObjectSourceConfig::from_component_config` read only a section that names `s3`. A section that names another component, such as `kafka:`, fails at its path with ``names `kafka`, but the component reading it takes `s3`; name it `s3:` ``. In previous versions a section for another component loaded when its body fitted the S3 source's keys.
