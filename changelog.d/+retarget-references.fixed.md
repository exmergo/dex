Declaring a column again with another `references` now moves the
`relationships` test Dex rendered for the old parent: its `to:`, `field:` and
claim are rewritten in the same plan, and the rest of the test is kept. A
`relationships` test Dex cannot prove it rendered (no claim, or the claim of
another fact) stays as written, and the plan warns that the column's test checks
a different parent than its declaration names.
