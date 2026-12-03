# SPDX-License-Identifier: Apache-2.0
# tidy.R — batch mode, delivery `lines`: one JSON array of records per line in,
# one JSON array per line out. Each batch becomes a data frame; trimws, toupper,
# nchar and cut run once per batch (vectorised), not once per record.
#
#   printf '%s\n' '[{"name":" ada ","score":95},{"name":"bob","score":70}]' | Rscript --vanilla tidy.R
#   [{"name":"ADA","score":95,"nameLength":3,"grade":"A"},{"name":"BOB","score":70,"nameLength":3,"grade":"C"}]
library(jsonlite)

tidy <- function(df) {
  df$name <- toupper(trimws(df$name))
  df$nameLength <- nchar(df$name)
  df$grade <- as.character(cut(df$score, c(-Inf, 75, 90, Inf), labels = c("C", "B", "A"), right = FALSE))
  df
}

con <- file("stdin", open = "r")
while (length(line <- readLines(con, n = 1, warn = FALSE)) > 0) {
  df <- fromJSON(line)                       # a batch: array of records -> data frame
  cat(toJSON(tidy(df), digits = NA), "\n", sep = "")   # one answer line per batch
  flush(stdout())
}
