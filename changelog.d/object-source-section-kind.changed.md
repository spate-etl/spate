**Breaking:** **`ObjectSourceConfig::from_component_config` refuses a section for another component** (`spate-object-store`)

`ObjectSourceConfig::from_component_config` reads only a section that names `s3`. A section that names another component, such as `kafka:`, fails at its path with ``names `kafka`, but the component reading it takes `s3`; name it `s3:` ``. In previous versions a section for another component loaded when its body fitted the S3 source's keys.
