**Schedule derivation scales to long model chains and large schema files.**
Trigger derivation now walks dependencies iteratively in reverse topological
order and reports dependency cycles in plan warnings, avoiding Python recursion
limits on deep chains. Model declarations during schedule planning and drafting
are indexed once per project snapshot so large schema files are not re-parsed
for every model lookup.
