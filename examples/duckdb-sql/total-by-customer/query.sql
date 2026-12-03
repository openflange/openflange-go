-- SPDX-License-Identifier: Apache-2.0
-- Aggregation: one output row per customer.
-- NDJSON in on stdin, NDJSON out on stdout. DuckDB reads ALL of the input
-- before the first row comes out (dataset scope).
COPY (
  SELECT
    customer,
    count(*)    AS orders,
    sum(amount) AS total
  FROM read_json_auto('/dev/stdin', format = 'newline_delimited',
                      columns = {customer: 'VARCHAR', day: 'DATE', amount: 'DECIMAL(18,2)'})
  GROUP BY customer
  ORDER BY customer
) TO '/dev/stdout' (FORMAT json);
