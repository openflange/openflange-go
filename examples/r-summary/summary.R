# SPDX-License-Identifier: Apache-2.0
# summary.R — count, mean, median and standard deviation of the `value`
# member of NDJSON records. Dataset scope: reads ALL of stdin, then answers.
# An ordinary Unix filter; nothing here is OpenFlange-specific.
#
#   printf '%s\n' '{"value":10}' '{"value":20}' '{"value":30}' | Rscript --vanilla summary.R
#   {"count":3,"mean":20,"median":20,"sd":10}
library(jsonlite)

# What to do with a record whose `value` is missing, null or not a number:
#   fail (default) — stop with a message naming the record; nothing is hidden
#   skip           — leave it out and report how many in `skipped`
on_invalid <- Sys.getenv("OPENFLANGE_PARAM_ON_INVALID", "fail")
if (!on_invalid %in% c("fail", "skip")) {
  stop("onInvalid must be 'fail' or 'skip', got '", on_invalid, "'")
}

con <- file("stdin", open = "r")
lines <- readLines(con, warn = FALSE)
close(con)

x <- numeric(0)
skipped <- 0L
for (i in seq_along(lines)) {
  v <- fromJSON(lines[[i]], simplifyVector = FALSE)   # malformed JSON stops here
  v <- if (is.list(v)) v[["value"]] else NULL
  if (is.numeric(v) && length(v) == 1 && is.finite(v)) {
    x <- c(x, v)
  } else if (on_invalid == "skip") {
    skipped <- skipped + 1L
  } else {
    stop("record ", i, ": `value` is missing or not a number ",
         "(set onInvalid=skip to leave such records out)")
  }
}

# Empty input is a valid dataset: count 0 and null statistics, never NaN.
# One value has no standard deviation: sd is null.
n <- length(x)
result <- list(
  count  = n,
  mean   = if (n > 0) mean(x) else NA,
  median = if (n > 0) median(x) else NA,
  sd     = if (n > 1) sd(x) else NA
)
if (on_invalid == "skip") result$skipped <- skipped

cat(toJSON(result, auto_unbox = TRUE, na = "null", digits = NA), "\n", sep = "")
