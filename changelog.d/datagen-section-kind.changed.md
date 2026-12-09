**Breaking:** **The datagen source refuses a section for another component** (`spate-datagen`)

`DatagenSource::from_component_config` and `DatagenSourceConfig::from_component_config` read only a section that names `datagen`. A section that names another component, such as `kafka:`, fails at its path with ``names `kafka`, but the component reading it takes `datagen`; name it `datagen:` ``, ahead of any `store:` refusal. In previous versions a section for another component loaded when its body fitted the datagen source's keys, and an empty body gave a datagen source with every default.
