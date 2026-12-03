# SPDX-License-Identifier: Apache-2.0
# benchmarks/batch — the tidy transformation in R (jsonlite), one JSON array per line.
library(jsonlite)

tidy <- function(df) {                      # vectorised: one call per batch
  name <- toupper(trimws(df$name))
  total <- df$qty * df$unitCents
  data.frame(id = df$id, name = name, nameLength = nchar(name), total = total,
             tier = ifelse(total >= 500000, "A", ifelse(total >= 50000, "B", "C")),
             stringsAsFactors = FALSE)
}

con <- file("stdin", open = "r")
while (length(line <- readLines(con, n = 1, warn = FALSE)) > 0) {   # an array per line -> data frame
  cat(toJSON(tidy(fromJSON(line))), "\n", sep = "")
  flush(stdout())
}
