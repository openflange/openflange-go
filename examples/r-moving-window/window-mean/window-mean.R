# SPDX-License-Identifier: Apache-2.0
# window-mean.R — mean of the `value` member of each window frame.
# Bounded streaming: reads ONE frame (one NDJSON line), answers, forgets it.
# Memory is bounded by the window size, not by the length of the stream.
#
# A frame is: {"window": {"index", "start", "end", ...}, "items": [...]}
library(jsonlite)

con <- file("stdin", open = "r")
while (length(line <- readLines(con, n = 1, warn = FALSE)) == 1) {
  frame <- fromJSON(line, simplifyVector = FALSE)
  values <- vapply(frame$items, function(item) {
    v <- if (is.list(item)) item[["value"]] else NULL
    if (!(is.numeric(v) && length(v) == 1 && is.finite(v))) {
      stop("window ", frame$window$index, ": `value` is missing or not a number")
    }
    as.numeric(v)
  }, numeric(1))

  out <- list(
    index = frame$window$index,
    start = frame$window$start,
    end   = frame$window$end,
    count = length(values),
    mean  = mean(values)
  )
  cat(toJSON(out, auto_unbox = TRUE, digits = NA), "\n", sep = "")
  flush(stdout())   # one answer per window, as soon as it is known
}
close(con)
