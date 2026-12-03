# SPDX-License-Identifier: Apache-2.0
# benchmarks/batch — the tidy transformation in R (jsonlite), one NDJSON file per batch.
library(jsonlite)

tidy <- function(df) {                      # vectorised: one call per batch
  name <- toupper(trimws(df$name))
  total <- df$qty * df$unitCents
  data.frame(id = df$id, name = name, nameLength = nchar(name), total = total,
             tier = ifelse(total >= 500000, "A", ifelse(total >= 50000, "B", "C")),
             stringsAsFactors = FALSE)
}

con <- file("stdin", open = "r")
while (length(line <- readLines(con, n = 1, warn = FALSE)) > 0) {   # a path per batch
  req <- fromJSON(line)
  df <- stream_in(file(req$input), verbose = FALSE, pagesize = 10000)
  stream_out(tidy(df), file(req$output), verbose = FALSE, pagesize = 10000)
  cat('{"ok":true}\n')
  flush(stdout())
}
