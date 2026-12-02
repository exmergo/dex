**The Elementary monitor gate no longer misreads `target.name in ('x')`.**
Jinja reads a parenthesised single item with no trailing comma as a string, so
`in` and `not in` there test for a substring, not for one of a set of names.
The gate read it as a one-name set, so `{{ target.name not in ('nonprod') }}`
counted the package as enabled on `prod`, where dbt disables it, and monitors
were written that never ran. Such an expression is now read as `unknown` with
`expression_unread`, like any expression dex cannot read. Add a trailing comma,
`('nonprod',)`, or write a list, `['nonprod']`, to have it evaluated.
