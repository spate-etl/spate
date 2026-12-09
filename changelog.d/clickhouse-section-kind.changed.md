**Breaking:** **The ClickHouse sink refuses a section for another component** (`spate-clickhouse`)

`ClickHouseSinkBuilder::from_component_config` and `ClickHouseSinkConfig::from_component_config` read only a section that names `clickhouse`. A section that names another component, such as `kafka:`, fails at its path with ``names `kafka`, but the component reading it takes `clickhouse`; name it `clickhouse:` ``. In previous versions `spate_clickhouse::from_component_config` loaded a section for another component when its body fitted the ClickHouse sink's keys.
