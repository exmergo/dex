**A freshness SLA cannot vouch for rows before its deadline.** `transform build`
lists an early Elementary `data_freshness_sla` pass under
`assurance.unchecked_tests` with reason `before_deadline`. `maintain coverage`
reports that status separately in the last run, even when read after the deadline.
