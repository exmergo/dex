**A failed prerequisite's `macro_dispatch` repair is now offered when the package
macro is called through one of your own macros.** `data.prerequisites[].options`
reported it as unsupported, saying the node calls no package macro that goes
through `adapter.dispatch`.
