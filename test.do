version 17.0
clear all
set more off

* Load the demo dataset shipped with Stata.
sysuse auto, clear

* Basic health checks to prove the session works.
describe
summarize

* Run a simple regression and show coefficients.
regress price mpg weight

* Produce a quick scatter plot saved to the workspace root.
twoway scatter price mpg, title("Price vs MPG") saving("price_mpg.gph", replace)

display "Test run completed at " c(current_time)
