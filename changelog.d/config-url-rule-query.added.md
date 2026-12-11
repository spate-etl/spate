**A URL rule can refuse a query** (`spate-core`)

`spate::config::UrlRule::refuse_query` makes a rule refuse a URL that carries a query, even a bare `?`, for a client that drops the query. The refusal reads `carries a query; ` followed by the hint the connector gives, and names no parameter or value.
