# SPDX-License-Identifier: Apache-2.0
# benchmarks/batch — the tidy transformation in R (jsonlite), one record per line.
library(jsonlite)

con <- file("stdin", open = "r")
while (length(line <- readLines(con, n = 1, warn = FALSE)) > 0) {   # a record per line: scalar R
  r <- fromJSON(line)
  name <- toupper(trimws(r$name))
  total <- r$qty * r$unitCents
  tier <- if (total >= 500000) "A" else if (total >= 50000) "B" else "C"
  cat(toJSON(list(id = r$id, name = name, nameLength = nchar(name), total = total, tier = tier),
             auto_unbox = TRUE), "\n", sep = "")
}
