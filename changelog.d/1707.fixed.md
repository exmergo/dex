**Monitor reports stay visible when nothing needs writing.** `transform plan`
and `transform declare` keep `data.monitors` when the vendor gate was read and
no plan is stored. `transform declare` also reports stale and withheld monitors
on skipped models alongside monitors on proposed models.
