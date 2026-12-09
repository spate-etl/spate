**Breaking:** **The JSON format refuses a section for another component** (`spate-json`)

`JsonFormat::from_component_config` and `JsonFormatConfig::from_component_config` read only a section that names `json`. A section that names another component, such as `csv:`, fails at its path with ``names `csv`, but the component reading it takes `json`; name it `json:` ``. In previous versions a section for another component loaded with the JSON defaults when its body was empty or held only JSON keys.
