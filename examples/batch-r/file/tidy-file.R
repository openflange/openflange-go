# SPDX-License-Identifier: Apache-2.0
# tidy-file.R — batch mode, delivery `file`. For every batch the runner writes
# one line to stdin:
#     {"input": "<path>", "output": "<path>", "items": <n>}
# The input file is plain NDJSON (one record per line). The script writes its
# output as NDJSON to the `output` path and then prints {"ok":true}.
library(jsonlite)

tidy <- function(df) {
  df$name <- toupper(trimws(df$name))
  df$nameLength <- nchar(df$name)
  df$grade <- as.character(cut(df$score, c(-Inf, 75, 90, Inf), labels = c("C", "B", "A"), right = FALSE))
  df
}

con <- file("stdin", open = "r")
while (length(line <- readLines(con, n = 1, warn = FALSE)) > 0) {
  req <- fromJSON(line)
  df <- stream_in(file(req$input), verbose = FALSE)            # NDJSON file -> data frame
  stream_out(tidy(df), file(req$output), verbose = FALSE, digits = NA)
  cat('{"ok":true}\n')                                          # the batch is done
  flush(stdout())
}
